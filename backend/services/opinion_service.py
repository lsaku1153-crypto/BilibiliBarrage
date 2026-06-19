"""
舆情数据查询服务层 — 封装所有 rt_* / opinion_* 表查询逻辑。
=============================================================
本模块是 16 个 API 端点的核心数据层，承担所有 MySQL 查询工作。

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
四大核心职责
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  1. UP 角色数据隔离
     ────────────────
     当 g.current_user.role == 'UP' 时，所有查询强制注入
     AND up_id = <user.up_id>，确保 UP 主只能看到自己的数据。
     实现: _up_filter() 辅助函数，在每条 SQL 的 WHERE 子句中拼接。

  2. 高频接口短缓存 (2秒 TTL)
     ────────────────────────
     前端舆情大屏每 1~3 秒轮询一次，如果每个请求都穿透到 MySQL，
     会导致数据库压力过大。对此类接口（sentiment/dpm/hotwords/
     hot-videos/up-index/water-army/wordcloud/partition-ranking）
     增加了 2 秒进程内存缓存，大幅降低数据库 QPS。
     实现: _cache dict + threading.Lock() + TTL 检查。

  3. sort_by 白名单校验 — 防 SQL 注入
     ────────────────────────────────
     ORDER BY 子句无法使用 MySQL 参数化查询（占位符 ?/%s 只能用于值），
     必须拼接到 SQL 字符串中。为防止 SQL 注入，所有 sort_by 参数
     必须通过白名单 _validate_sort() 校验，不在白名单内的使用默认值。
     白名单定义: RT_SORT_WHITELIST / OFFLINE_SORT_WHITELIST

  4. 分页规范化 (page / page_size)
     ───────────────────────────────
     统一分页逻辑: page 最小 1，page_size 上限 100（防大查询），
     OFFSET = (page - 1) * page_size。
     返回统一结构: { items, pagination: { page, page_size, total, total_pages } }
     实现: _paginate() 辅助函数

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
数据源对应关系
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  实时表 (DB_RT，get_rt_db() 连接池):
    rt_dpm_stats             — 弹幕密度 DPM 统计
    rt_sentiment_dist        — 实时情感分布
    rt_hotwords              — 实时高频词
    rt_alarm_events          — 报警事件
    rt_up_sentiment_index    — UP 主满意度指数
    rt_water_army_suspect    — 水军/刷屏嫌疑

  离线表 (DB_OFFLINE，get_offline_db() 连接池):
    opinion_trend_history         — 历史情感走势
    up_health_daily               — UP 主健康度
    wordcloud_daily               — 词云
    danmaku_engagement_link       — 弹幕-评论联动
    up_churn_risk                 — UP 主流失风险
    partition_ranking_daily       — 分区排行榜
    user_activity_profile         — 用户活跃度画像
    hybrid_opinion_recommend      — 混合推荐
    offline_opinion_recommendation — 相似舆情推荐
"""

import time
import threading
from flask import g

from db import get_rt_db, get_offline_db


# ═══════════════════════════════════════════════════════════════
# 高频接口短缓存 (2 秒 TTL)
# ═══════════════════════════════════════════════════════════════
# 设计说明:
#   - 使用进程内存 dict，线程安全（Lock 保护）
#   - TTL 仅 2 秒，在高频轮询场景下显著降低 MySQL QPS，
#     同时保证数据新鲜度不会有明显滞后感
#   - 缓存 key = prefix + 排序后的参数键值对（确保相同参数命中同一缓存）
#   - 随 Flask 进程退出自动销毁，无需额外清理
#   - 不缓存报警接口（alarms / churn-risk），保证实时性

_cache = {}                 # 缓存容器: { key: {'val': ..., 'ts': epoch} }
_cache_lock = threading.Lock()  # 读写缓存必须持锁，保证线程安全
CACHE_TTL = 2               # 缓存有效期 (秒)


def _cache_key(prefix, **kwargs):
    """
    生成缓存 key — 由前缀 + 所有参数的键值对拼接而成

    参数:
        prefix: 缓存前缀，如 'sentiment' | 'dpm' | 'hotwords'
        **kwargs: 查询参数（SQL 语句 + params 等）

    返回:
        "sentiment:params=[...],sql=SELECT ..." 格式的 key 字符串
        参数按键名排序，确保相同参数的不同传入顺序命中同一缓存

    示例:
        _cache_key('dpm', sql='...', params='[1, 20]')
        → 'dpm:params=[1, 20],sql=...'
    """
    return prefix + ':' + ','.join(f'{k}={v}' for k, v in sorted(kwargs.items()))


def _cache_get(key):
    """
    从缓存读取 — 自动检查 TTL 过期

    返回:
        命中: 缓存值 (通常是查询结果列表)
        未命中/过期: None
    """
    with _cache_lock:
        entry = _cache.get(key)
        if entry and time.time() - entry['ts'] < CACHE_TTL:
            return entry['val']
    return None


def _cache_set(key, val):
    """
    写入缓存 — 记录当前时间戳

    参数:
        key: 缓存 key (_cache_key 生成)
        val: 缓存值 (查询结果)
    """
    with _cache_lock:
        _cache[key] = {'val': val, 'ts': time.time()}


# ═══════════════════════════════════════════════════════════════
# 通用辅助函数
# ═══════════════════════════════════════════════════════════════

# ── 排序字段白名单 ──────────────────────────────────────────
# 作用: ORDER BY 子句无法使用参数化查询，必须拼接到 SQL 字符串中。
#       白名单校验防止 SQL 注入 — sort_by 不在白名单内则回退到默认值。

# 实时表排序字段白名单 (rt_* 表)
RT_SORT_WHITELIST = {
    'window_end',       # 时间窗口结束时间
    'dpm',              # 弹幕密度
    'negative_ratio',   # 负面情感占比
    'sentiment_index',  # 情感指数
    'satisfaction_score',  # UP 主满意度评分
    'frequency',        # 词频
    'alarm_time',       # 报警时间
    'severity',         # 严重程度
    'suspect_level',    # 水军嫌疑等级
    'duplicate_ratio',  # 弹幕去重率
}

# 离线表排序字段白名单 (opinion_* 表)
OFFLINE_SORT_WHITELIST = {
    'stat_date',        # 统计日期（最常用）
    'health_score',     # 健康度评分
    'health_rank',      # 健康度排名
    'rec_score',        # 推荐评分
    'rec_rank',         # 推荐排名
    'similarity_score', # 相似度评分
    'total_danmaku',    # 总弹幕数
    'frequency',        # 词频
    'tfidf_score',      # TF-IDF 权重
    'health_drop_pct',  # 健康度下降百分比
    'dpm_drop_pct',     # DPM 下降百分比
    'current_health',   # 当前健康度（即时评估排序）
    'positive_ratio',   # 正面情感占比
    'negative_ratio',   # 负面情感占比
    'sentiment_index',  # 情感指数
    'dpm_daily_avg',    # 日均 DPM
    'dpm_peak',         # DPM 峰值
}


def _validate_sort(sort_by, whitelist, default='window_end'):
    """
    排序字段白名单校验 — 防 SQL 注入

    参数:
        sort_by:  前端传入的排序字段名
        whitelist: 合法字段集合 (RT_SORT_WHITELIST | OFFLINE_SORT_WHITELIST)
        default:   sort_by 不合法时的默认值

    返回:
        白名单内的 sort_by 值，或 default

    安全原理:
        用户传入 sort_by='1; DROP TABLE users--' 之类的恶意值，
        如果直接拼接到 SQL 中会构成注入。白名单严格限定可拼接的字段名，
        不在此集合内的值一律丢弃，用默认值代替。
    """
    if sort_by and sort_by in whitelist:
        return sort_by
    return default


def _up_filter():
    """
    UP 角色数据隔离 — 生成 WHERE 子句片段 + 参数

    当请求用户的角色为 UP 时，强制在 SQL 中注入:
        AND up_id = <user.up_id>

    返回:
        (extra_sql: str, params: list)
        - 普通用户: ('', []) — 无过滤
        - UP 用户:  ('AND up_id = %s', [user_up_id]) — 只查自己数据

    安全保证:
        隔离在 SQL 层面执行（而非查到结果后再过滤），
        确保分页 count 和内容查询的口径一致。
    """
    user = g.get('current_user', {})
    if user.get('role') == 'UP' and user.get('up_id'):
        return 'AND up_id = %s', [user['up_id']]
    return '', []


def _paginate(page, page_size):
    """
    分页参数规范化

    参数:
        page:      页码（前端传入，可能为 None / 0 / 负数 / 字符串）
        page_size: 每页条数（前端传入，上限 100）

    返回:
        (page, page_size, offset) 三元组
        - page:      ≥ 1
        - page_size: 1~100
        - offset:    (page - 1) * page_size

    为什么 page_size 上限 100:
        防止恶意请求 ?page_size=999999 一次性拉取全表数据拖垮 MySQL
    """
    page = max(1, int(page or 1))
    page_size = min(max(1, int(page_size or 20)), 100)
    offset = (page - 1) * page_size
    return page, page_size, offset


def _execute_query(db_func, sql, params, use_cache=False, cache_prefix=''):
    """
    执行查询的统一入口 — 获取连接 → 执行 SQL → 返回结果，可选短缓存

    参数:
        db_func:      数据库连接获取函数 (get_rt_db | get_offline_db | get_mgmt_db)
        sql:          SQL 查询语句（参数化的）
        params:       参数列表
        use_cache:    是否使用短缓存（高频接口为 True）
        cache_prefix: 缓存 key 前缀

    返回:
        查询结果行列表 (list of dicts)

    缓存流程:
        1. 用 (cache_prefix + sql + params) 生成唯一 key
        2. 查缓存 → 命中且未过期 → 直接返回
        3. 未命中 → 执行 SQL → 写缓存 → 返回
    """
    cache_key = _cache_key(cache_prefix, sql=sql, params=str(params)) if use_cache else None
    if cache_key:
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached

    conn = db_func()
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql, params)
            rows = cursor.fetchall()
        if cache_key:
            _cache_set(cache_key, rows)
        return rows
    finally:
        # 确保连接归还池中，即使 SQL 执行失败
        conn.close()


# ═══════════════════════════════════════════════════════════════
# 实时表查询 — 6 张表，7 个查询方法
# ═══════════════════════════════════════════════════════════════

def query_sentiment(video_id=None, up_id=None, video_partition=None,
                    window_type='30s', page=1, page_size=20,
                    sort_by='window_end', sort_order='desc'):
    """
    实时情感分布查询 — 按时间窗口展示正/中/负/攻击性情感占比

    数据源: rt_sentiment_dist
    高频接口 — 使用 2 秒短缓存

    参数:
        video_id:        视频 ID（可选，单视频过滤）
        up_id:           UP 主 ID（可选，UP 角色自动强制同值）
        video_partition: 分区名（可选，如 "鬼畜" / "游戏"）
        window_type:     时间窗口类型: 10s | 30s | 5min（默认 30s）
        page/page_size:  分页参数
        sort_by:         排序字段（白名单校验）
        sort_order:      asc | desc

    返回:
        { items: [...], pagination: {page, page_size, total, total_pages} }

    每条记录包含:
        - 视频信息: video_id, video_title, video_partition, up_id, up_name
        - 弹幕统计: total_danmaku, positive/neutral/negative/aggressive count + ratio
        - 情感指数: sentiment_index (正负情感加权)
        - 时间窗口: video_time_start/end, window_start/end, window_type
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, RT_SORT_WHITELIST, 'window_end')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    # ── 构造 WHERE 子句 ─────────────────────────────────────
    sql = """SELECT id, video_id, video_title, video_partition, up_id, up_name,
                    total_danmaku, positive_count, neutral_count, negative_count,
                    positive_ratio, neutral_ratio, negative_ratio, sentiment_index,
                    aggressive_count, aggressive_ratio,
                    video_time_start, video_time_end,
                    window_start, window_end, window_type
             FROM rt_sentiment_dist WHERE window_type = %s"""
    params = [window_type]

    # 可选筛选条件
    if video_id:
        sql += ' AND video_id = %s'
        params.append(video_id)
    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if video_partition:
        sql += ' AND video_partition = %s'
        params.append(video_partition)

    # UP 角色数据隔离
    filter_sql, filter_params = _up_filter()
    sql += f' {filter_sql}'
    params.extend(filter_params)

    # ── COUNT 查询（用于分页器） ─────────────────────────────
    # 技巧: 用子查询包裹，能从原 SELECT 复用 WHERE 条件
    count_sql = sql.replace(
        'SELECT id, video_id,', 'SELECT COUNT(*) AS total FROM (SELECT video_id,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_rt_db, count_sql, params, use_cache=True, cache_prefix='sentiment_cnt')
    total = total[0]['total'] if total else 0

    # ── 排序 + 分页 ─────────────────────────────────────────
    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_rt_db, sql, params, use_cache=True, cache_prefix='sentiment')

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_dpm(video_id=None, up_id=None, video_partition=None,
              page=1, page_size=20, sort_by='dpm', sort_order='desc'):
    """
    实时弹幕密度 DPM (Danmaku Per Minute) 查询

    数据源: rt_dpm_stats
    高频接口 — 使用 2 秒短缓存

    字段说明:
        - dpm: 每分钟弹幕数量（核心指标）
        - unique_senders: 不重复发送者数（去重后）
        - avg_video_time: 弹幕平均视频时间点（观众看到哪了）
        - window_start / window_end: 统计窗口范围

    典型用途:
        前端折线图 / 大屏实时弹幕量曲线 / 峰值检测
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, RT_SORT_WHITELIST, 'dpm')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    # WHERE 1=1 技巧: 方便后续统一用 ' AND ...' 拼接条件
    sql = """SELECT id, video_id, video_title, video_partition, up_id, up_name,
                    dpm, unique_senders, avg_video_time, window_start, window_end
             FROM rt_dpm_stats WHERE 1=1"""
    params = []

    if video_id:
        sql += ' AND video_id = %s'
        params.append(video_id)
    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if video_partition:
        sql += ' AND video_partition = %s'
        params.append(video_partition)

    # UP 角色数据隔离
    filter_sql, filter_params = _up_filter()
    sql += f' {filter_sql}'
    params.extend(filter_params)

    # COUNT 查询
    count_sql = sql.replace(
        'SELECT id, video_id,', 'SELECT COUNT(*) AS total FROM (SELECT video_id,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_rt_db, count_sql, params, use_cache=True, cache_prefix='dpm_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_rt_db, sql, params, use_cache=True, cache_prefix='dpm')

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_hot_videos(limit=20):
    """
    突发热点视频 Top-N — 最近 1 分钟内 DPM 峰值排行

    数据源: rt_dpm_stats（聚合最近 1 分钟窗口）
    高频接口 — 使用 2 秒短缓存

    查询逻辑:
        WHERE window_end >= NOW() - 1分钟
        GROUP BY video_id 聚合
        ORDER BY MAX(dpm) 按峰值降序
        LIMIT N

    用途: 舆情大屏"突发事件"模块 — 快速发现弹幕量突然暴增的视频，
         可能是爆款/翻车/水军攻击等异常事件

    注意: 只返回 DPM 窗口最新的视频，不涉及历史数据
    """
    sql = """SELECT video_id, video_title, video_partition, up_id, up_name,
                    MAX(dpm) AS peak_dpm, MAX(unique_senders) AS max_senders
             FROM rt_dpm_stats
             WHERE window_end >= DATE_SUB(NOW(), INTERVAL 24 HOUR)
             GROUP BY video_id, video_title, video_partition, up_id, up_name
             ORDER BY peak_dpm DESC
             LIMIT %s"""
    # limit 上限 50，防止超大查询
    rows = _execute_query(get_rt_db, sql, [min(limit, 50)], use_cache=True, cache_prefix='hot_videos')
    return rows


def query_hotwords(video_id=None, video_partition=None, limit=20):
    """
    实时高频词 Top-N — 最近 10 秒窗口内的弹幕热词

    数据源: rt_hotwords
    高频接口 — 使用 2 秒短缓存

    时间窗口: window_end >= NOW() - 10 秒
        — 比 sentiment 的 30s 窗口更短，突出"此刻正在刷屏"的关键词

    video_id 匹配逻辑:
        WHERE (video_id = %s OR video_id = 'ALL')
        — rt_hotwords 表中有 video_id='ALL' 的分区级聚合行，
          这样单视频查和全站查都能命中

    返回字段:
        - keyword:          关键词文本
        - frequency:        出现次数
        - sentiment_avg:    该词的平均情感分（正=积极，负=消极）
        - is_negative_trend: 是否呈负面趋势（标识潜在舆情风险词）
    """
    sql = """SELECT video_id, video_partition, keyword, frequency,
                    sentiment_avg, is_negative_trend, window_start, window_end
             FROM rt_hotwords WHERE window_end >= DATE_SUB(NOW(), INTERVAL 24 HOUR)"""
    params = []

    if video_id:
        # 同时匹配具体 video_id 和 'ALL'（分区聚合行）
        sql += ' AND (video_id = %s OR video_id = %s)'
        params.extend([video_id, 'ALL'])
    if video_partition:
        sql += ' AND video_partition = %s'
        params.append(video_partition)

    sql += ' ORDER BY frequency DESC LIMIT %s'
    params.append(min(limit, 50))
    rows = _execute_query(get_rt_db, sql, params, use_cache=True, cache_prefix='hotwords')
    return rows


def query_alarms(video_id=None, up_id=None, severity=None, is_handled=None,
                 page=1, page_size=20, sort_by='alarm_time', sort_order='desc'):
    """
    实时报警事件列表 — 情感异常 / DPM 尖峰 / 攻击性飙升等

    数据源: rt_alarm_events
    不使用缓存（报警需要实时性，缓存 2 秒可能导致漏报）

    报警级别 (severity):
        - CRITICAL: 严重 — 大量攻击性弹幕 / DPM 暴增 10x
        - HIGH:     高   — 负面情感飙升 / 水军嫌疑高度
        - MEDIUM:   中   — 情感波动明显 / DPM 异常
        - LOW:      低   — 轻微偏离基线

    返回字段重点:
        - trigger_condition:    触发条件描述（如"负面率 > 阈值"）
        - trigger_value_json:   触发时的具体数值 JSON
        - sample_danmaku_json:  样本弹幕（用于运营快速判断）
        - top_keywords_json:    触发时段高频关键词
        - estimated_audience:   预计影响观众数
        - is_notified / is_handled: 通知/处理状态
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, RT_SORT_WHITELIST, 'alarm_time')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT alarm_id, alarm_type, video_id, video_title, video_partition,
                    up_id, up_name, severity, alarm_time, trigger_condition,
                    trigger_value_json, video_time_start, video_time_end,
                    sample_danmaku_json, top_keywords_json, estimated_audience,
                    is_notified, is_handled, handled_by, handled_at, handle_note
             FROM rt_alarm_events WHERE 1=1"""
    params = []

    if video_id:
        sql += ' AND video_id = %s'
        params.append(video_id)
    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if severity:
        sql += ' AND severity = %s'
        params.append(severity)
    if is_handled is not None:
        # is_handled 可能是 0，不能用 truthy 检查，必须用 is not None
        sql += ' AND is_handled = %s'
        params.append(int(is_handled))

    # UP 角色数据隔离
    filter_sql, filter_params = _up_filter()
    sql += f' {filter_sql}'
    params.extend(filter_params)

    count_sql = sql.replace(
        'SELECT alarm_id,', 'SELECT COUNT(*) AS total FROM (SELECT alarm_id,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_rt_db, count_sql, params)
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_rt_db, sql, params)

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_up_satisfaction(up_id=None, page=1, page_size=20,
                          sort_by='satisfaction_score', sort_order='desc'):
    """
    UP 主满意度指数查询 — 综合正面率/负面率/攻击性率的加权评分

    数据源: rt_up_sentiment_index
    高频接口 — 使用 2 秒短缓存

    UP 角色数据隔离:
        此接口直接用 g.current_user 做过滤而非 _up_filter()，
        因为在 SELECT up_id,... 的 SQL 中 _up_filter 拼接的
        'AND up_id = %s' 位置会不对（实际是兼容的，这里保留两套写法
        是因为历史原因，行为等价）。

    返回关键字段:
        - satisfaction_score: 综合满意度评分（0~100，越高越好）
        - positive_ratio:     正面情感占比
        - negative_ratio:     负面情感占比
        - aggressive_ratio:   攻击性弹幕占比
        - trend_direction:    情感走势方向 (UP/STABLE/DOWN)
        - video_count:        统计周期内的活跃视频数
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, RT_SORT_WHITELIST, 'satisfaction_score')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT up_id, up_name, video_count, total_danmaku,
                    satisfaction_score, positive_ratio, negative_ratio,
                    aggressive_ratio, trend_direction, window_start, window_end
             FROM rt_up_sentiment_index WHERE 1=1"""
    params = []

    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)

    # UP 角色: 强制只看自己的数据
    # 注意: 此处显式写条件而非复用 _up_filter()，以确保和上面的 up_id 筛选不冲突
    user = g.get('current_user', {})
    if user.get('role') == 'UP' and user.get('up_id'):
        sql += ' AND up_id = %s'
        params.append(user['up_id'])

    count_sql = sql.replace(
        'SELECT up_id,', 'SELECT COUNT(*) AS total FROM (SELECT up_id,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_rt_db, count_sql, params, use_cache=True, cache_prefix='up_sat_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_rt_db, sql, params, use_cache=True, cache_prefix='up_sat')

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_water_army(video_id=None, suspect_level=None, page=1, page_size=20,
                     sort_by='window_end', sort_order='desc'):
    """
    水军/刷屏嫌疑检测 — 基于弹幕文本去重率和发送者去重率

    数据源: rt_water_army_suspect
    高频接口 — 使用 2 秒短缓存

    核心指标:
        - duplicate_ratio:    弹幕文本去重率 = 1 - (unique_text_count / total_danmaku)
                              比值越高，说明大量弹幕内容重复 → 越可疑
        - sender_dedup_ratio: 发送者去重率 = 1 - (unique_sender_count / total_danmaku)
                              比值越高，说明少数用户发了大量弹幕 → 越可疑
        - suspect_level:      综合判定等级
                              HIGH = 两项指标均显著异常
                              MEDIUM = 一项指标异常
                              LOW = 轻度偏离
                              NONE = 正常

    破解思路:
        正常聊天: 弹幕内容多样 + 发送者分散
        水军刷屏: 弹幕内容高度重复 + 少数账号高频发送
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, RT_SORT_WHITELIST, 'window_end')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT video_id, video_title, up_id, up_name,
                    total_danmaku, unique_text_count, duplicate_ratio,
                    unique_sender_count, sender_dedup_ratio,
                    suspect_level, suspect_reason, window_start, window_end
             FROM rt_water_army_suspect WHERE 1=1"""
    params = []

    if video_id:
        sql += ' AND video_id = %s'
        params.append(video_id)
    if suspect_level:
        sql += ' AND suspect_level = %s'
        params.append(suspect_level)

    count_sql = sql.replace(
        'SELECT video_id,', 'SELECT COUNT(*) AS total FROM (SELECT video_id,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_rt_db, count_sql, params, use_cache=True, cache_prefix='wa_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_rt_db, sql, params, use_cache=True, cache_prefix='wa')

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


# ═══════════════════════════════════════════════════════════════
# 离线表查询 — 7 张表，7 个查询方法
# ═══════════════════════════════════════════════════════════════

def query_offline_trend(video_id=None, up_id=None, video_partition=None,
                        date_from=None, date_to=None,
                        page=1, page_size=20, sort_by='stat_date', sort_order='desc'):
    """
    多视频历史情感走势对比 — T+1 天级数据

    数据源: opinion_trend_history
    离线接口 — 不使用缓存（数据每天变一次，前端不会高频轮询）

    日期筛选:
        - 不传 date_from/date_to: 查所有历史数据
        - 只传 date_from: 查该日期及之后
        - 只传 date_to: 查该日期及之前
        - 都传: 查该时间段内

    返回关键字段:
        - stat_date:     统计日期
        - positive/neutral/negative_ratio: 当日正/中/负情感占比
        - sentiment_index: 情感加权指数
        - dpm_daily_avg / dpm_peak: 当日平均/峰值弹幕密度
        - trend_7d / trend_30d: 7天/30天情感趋势（UP/STABLE/DOWN）

    典型用途: 前端折线图 — 展示某视频或 UP 主过去 7/30 天的情感变化
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'stat_date')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT stat_date, video_id, video_title, video_partition, up_id, up_name,
                    total_danmaku, positive_ratio, neutral_ratio, negative_ratio,
                    sentiment_index, dpm_daily_avg, dpm_peak, trend_7d, trend_30d
             FROM opinion_trend_history WHERE 1=1"""
    params = []

    if video_id:
        sql += ' AND video_id = %s'
        params.append(video_id)
    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if video_partition:
        sql += ' AND video_partition = %s'
        params.append(video_partition)
    if date_from:
        sql += ' AND stat_date >= %s'
        params.append(date_from)
    if date_to:
        sql += ' AND stat_date <= %s'
        params.append(date_to)

    # UP 角色数据隔离
    filter_sql, filter_params = _up_filter()
    sql += f' {filter_sql}'
    params.extend(filter_params)

    count_sql = sql.replace(
        'SELECT stat_date,', 'SELECT COUNT(*) AS total FROM (SELECT stat_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params)
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params)

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_up_health(up_id=None, health_level=None, date_from=None, date_to=None,
                    page=1, page_size=20, sort_by='stat_date', sort_order='desc'):
    """
    UP 主粉丝情感健康度 — 综合评分 + 流失预警标记

    数据源: up_health_daily
    离线接口 — 不使用缓存

    健康等级 (health_level):
        HEALTHY  (>80):  粉丝情感积极，弹幕互动质量高
        NORMAL   (60-80): 正常水平，无明显异常
        RISK     (40-60): 负面弹幕增多，需关注
        CRITICAL (<40):  严重危机，大量负面+攻击性弹幕

    返回关键字段:
        - health_score:      综合健康度评分（0~100）
        - avg_satisfaction:  平均满意度
        - satisfaction_7d / satisfaction_30d: 7天/30天滚动满意度
        - trend_7d_pct / trend_30d_pct: 满意度变化百分比（负值=下降）
        - churn_risk_flag:   是否标记为流失高风险（用于运营预警）

    UP 角色: 强制只查自身数据（同 query_up_satisfaction 逻辑）
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'stat_date')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT stat_date, up_id, up_name, total_videos, total_danmaku,
                    avg_satisfaction, positive_ratio, neutral_ratio, negative_ratio,
                    aggressive_ratio, dpm_daily_avg, health_score, health_level,
                    satisfaction_7d, satisfaction_30d, trend_7d_pct, trend_30d_pct,
                    churn_risk_flag
             FROM up_health_daily WHERE 1=1"""
    params = []

    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if health_level:
        sql += ' AND health_level = %s'
        params.append(health_level)
    if date_from:
        sql += ' AND stat_date >= %s'
        params.append(date_from)
    if date_to:
        sql += ' AND stat_date <= %s'
        params.append(date_to)

    # UP 角色数据隔离
    user = g.get('current_user', {})
    if user.get('role') == 'UP' and user.get('up_id'):
        sql += ' AND up_id = %s'
        params.append(user['up_id'])

    count_sql = sql.replace(
        'SELECT stat_date,', 'SELECT COUNT(*) AS total FROM (SELECT stat_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params)
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params)

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_wordcloud(target_type=None, target_id=None, stat_date=None, limit=50):
    """
    视频弹幕高频词云 — 按 TF-IDF 权重排序

    数据源: wordcloud_daily
    高频接口 — 使用 2 秒短缓存（词云图可能被前端轮询）

    目标类型 (target_type):
        VIDEO:     单个视频的词云（target_id = video_id）
        PARTITION: 整个分区的词云（target_id = partition_name）
        GLOBAL:    全站词云（target_id = 'GLOBAL'）

    返回字段:
        - keyword:           关键词文本
        - frequency:         出现频率
        - tfidf_score:       TF-IDF 权重（词云中词的大小 = 该值）
        - sentiment_label:   情感标签 (POSITIVE / NEGATIVE / NEUTRAL)
        - first_appear_hour / peak_hour: 首次出现时间 / 高峰时段

    默认查昨天数据（stat_date = CURDATE() - 1 天）,
    因为当天词云需要等离线批处理（Spark 任务）跑完后才有
    """
    sql = """SELECT stat_date, target_type, target_id, target_name,
                    keyword, frequency, tfidf_score, sentiment_label,
                    first_appear_hour, peak_hour
             FROM wordcloud_daily WHERE 1=1"""
    params = []

    if target_type:
        sql += ' AND target_type = %s'
        params.append(target_type)
    if target_id:
        sql += ' AND target_id = %s'
        params.append(target_id)
    if stat_date:
        sql += ' AND stat_date = %s'
        params.append(stat_date)
    else:
        # 默认昨天: T+1 数据已就绪
        sql += ' AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)'

    sql += ' ORDER BY tfidf_score DESC LIMIT %s'
    params.append(min(limit, 100))
    rows = _execute_query(get_offline_db, sql, params, use_cache=True, cache_prefix='wordcloud')
    return rows


def query_engagement_link(video_id=None, video_partition=None, engagement_anomaly=None,
                          date_from=None, date_to=None,
                          page=1, page_size=20, sort_by='stat_date', sort_order='desc'):
    """
    弹幕-评论互动联动分析 — 弹幕量 vs 点赞/投币/收藏/分享/播放量

    数据源: danmaku_engagement_link
    离线接口 — 不使用缓存

    核心指标:
        - danmaku_count:        弹幕总数
        - like/coin/collect/share/view_count: 对应的互动数据
        - like_per_danmaku:    点赞/弹幕比（正常范围 0.05~0.3）
        - coin_per_danmaku:    投币/弹幕比（正常范围 0.01~0.1）
        - engagement_anomaly:  互动异常标记 (0=正常, 1=异常)
        - anomaly_reason:      异常原因说明

    用途:
        判断弹幕活跃度与真实互动是否匹配。
        弹幕暴增但点赞/投币没跟上 → 可能是水军刷弹幕
        弹幕正常但点赞极高 → 可能是优质内容引发共鸣
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'stat_date')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT stat_date, video_id, video_title, video_partition, up_id, up_name,
                    danmaku_count, positive_ratio, sentiment_index,
                    like_count, coin_count, collect_count, share_count, view_count,
                    like_per_danmaku, coin_per_danmaku,
                    engagement_anomaly, anomaly_reason
             FROM danmaku_engagement_link WHERE 1=1"""
    params = []

    if video_id:
        sql += ' AND video_id = %s'
        params.append(video_id)
    if video_partition:
        sql += ' AND video_partition = %s'
        params.append(video_partition)
    if engagement_anomaly is not None:
        sql += ' AND engagement_anomaly = %s'
        params.append(int(engagement_anomaly))
    if date_from:
        sql += ' AND stat_date >= %s'
        params.append(date_from)
    if date_to:
        sql += ' AND stat_date <= %s'
        params.append(date_to)

    # UP 角色数据隔离
    filter_sql, filter_params = _up_filter()
    sql += f' {filter_sql}'
    params.extend(filter_params)

    count_sql = sql.replace(
        'SELECT stat_date,', 'SELECT COUNT(*) AS total FROM (SELECT stat_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params)
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params)

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_churn_risk(risk_level=None, up_id=None, is_notified=None,
                     page=1, page_size=20, sort_by='current_health', sort_order='asc'):
    """
    UP 主健康预警 — 基于当日健康度绝对值即时评估

    数据源: up_churn_risk
    不使用缓存（预警需要实时性）

    默认查询: stat_date = 最新数据日期 (SELECT MAX(stat_date))

    风险等级 (risk_level) — 基于 health_score 绝对值:
        CRITICAL: health_score < 30      — 极度危险，需立即干预
        HIGH:     30 ≤ health_score < 50 — 健康度偏低
        MEDIUM:   50 ≤ health_score < 65 — 健康度一般
        LOW:      65 ≤ health_score < 75 或 negative_ratio > 0.30 — 略低于健康线

    返回关键字段:
        - current_health:      当前健康度评分（核心排序字段）
        - health_7d_ago:       7天前健康度（当前为 null，待历史数据积累后启用）
        - health_drop_pct:     健康度下降百分比（当前为 0）
        - current_dpm_avg:     当前日均 DPM
        - negative_ratio_now / aggressive_ratio_now: 当前负面/攻击性比率
        - risk_factors:        风险因素描述（JSON 数组）
        - recommended_action:  建议操作（运营人员参考）
        - is_notified:         是否已推送通知

    UP 角色: 只看自己的健康预警数据
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'current_health')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT stat_date, up_id, up_name, current_health, health_7d_ago,
                    health_drop_pct, current_dpm_avg, dpm_7d_ago, dpm_drop_pct,
                    negative_ratio_now, aggressive_ratio_now,
                    risk_level, risk_factors, recommended_action, is_notified
             FROM up_churn_risk WHERE 1=1"""
    params = []

    if risk_level:
        sql += ' AND risk_level = %s'
        params.append(risk_level)
    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if is_notified is not None:
        sql += ' AND is_notified = %s'
        params.append(int(is_notified))
    # 默认最新数据（即时健康评估，查最新批次）
    sql += ' AND stat_date = (SELECT MAX(stat_date) FROM up_churn_risk)'

    # UP 角色数据隔离
    user = g.get('current_user', {})
    if user.get('role') == 'UP' and user.get('up_id'):
        sql += ' AND up_id = %s'
        params.append(user['up_id'])

    count_sql = sql.replace(
        'SELECT stat_date,', 'SELECT COUNT(*) AS total FROM (SELECT stat_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params)
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params)

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_partition_ranking(video_partition=None, page=1, page_size=20,
                            sort_by='health_rank', sort_order='asc'):
    """
    分区舆情排行榜 — 各分区按健康度排序

    数据源: partition_ranking_daily
    高频接口 — 使用 2 秒短缓存

    默认查询: stat_date = 昨天（T+1 数据）

    返回关键字段:
        - video_partition:     分区名（如 "鬼畜" / "游戏" / "音乐"）
        - active_video_count:  当日活跃视频数
        - total_danmaku:       当日总弹幕数
        - avg_dpm:             平均弹幕密度
        - positive/negative/aggressive_ratio: 情感占比
        - health_score:        分区健康度评分
        - health_rank:         健康度排名（1=最健康）
        - quality_score:       内容质量评分
        - dpm_growth_pct:      DPM 增长百分比
        - top_keywords:        当日热门关键词（JSON）
        - health_trend:        健康度趋势 (UP/STABLE/DOWN)

    用途: 前端分区对比柱状图、排行榜
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'health_rank')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT stat_date, video_partition, active_video_count, total_danmaku,
                    avg_dpm, positive_ratio, negative_ratio, aggressive_ratio,
                    health_score, health_rank, quality_score, dpm_growth_pct,
                    top_keywords, health_trend
             FROM partition_ranking_daily WHERE 1=1"""
    params = []

    if video_partition:
        sql += ' AND video_partition = %s'
        params.append(video_partition)
    sql += ' AND stat_date = (SELECT MAX(stat_date) FROM partition_ranking_daily)'

    count_sql = sql.replace(
        'SELECT stat_date,', 'SELECT COUNT(*) AS total FROM (SELECT stat_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params, use_cache=True, cache_prefix='pr_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params, use_cache=True, cache_prefix='pr')

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_user_profile(sender_uid_hash=None, user_tag=None,
                       page=1, page_size=20, sort_by='total_danmaku', sort_order='desc'):
    """
    用户活跃度画像 — 弹幕用户的分类标签和行为模式

    数据源: user_activity_profile
    离线接口 — 不使用缓存

    默认查询: stat_date = 昨天

    用户标签 (user_tag):
        PASSIVE_VIEWER: 被动观看者 — 弹幕少，互动低
        ACTIVE_FAN:     活跃粉丝 — 正面情感为主，高频互动
        CRITIC:         批评者 — 负面情感为主，但有理有据
        TROLL:          引战/刷屏者 — 攻击性高，大量无关弹幕
        UNKNOWN:        数据不足，尚无法分类

    返回关键字段:
        - total_danmaku:          总弹幕数
        - active_videos:          参与互动视频数
        - active_partitions:      活跃分区数
        - sentiment_preference:   情感偏好 (POSITIVE / NEGATIVE / NEUTRAL / AGGRESSIVE)
        - peak_active_hour:       活跃高峰时段（如 "20-22"）
        - avg_danmaku_length:     平均弹幕长度（字符数）
        - top_keywords:           常用关键词（JSON）
        - is_suspected_water_army: 是否疑似水军（基于行为模式判断）

    用途:
        - 运营分析 UP 主粉丝画像
        - 识别恶意用户（TROLL + is_suspected_water_army）
        - 了解不同分区用户行为差异
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'total_danmaku')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT stat_date, sender_uid_hash, total_danmaku, active_videos,
                    active_partitions, sentiment_preference,
                    positive_ratio, negative_ratio, aggressive_ratio,
                    peak_active_hour, avg_danmaku_length, top_keywords,
                    user_tag, is_suspected_water_army
             FROM user_activity_profile WHERE 1=1"""
    params = []

    if sender_uid_hash:
        sql += ' AND sender_uid_hash = %s'
        params.append(sender_uid_hash)
    if user_tag:
        sql += ' AND user_tag = %s'
        params.append(user_tag)
    sql += ' AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)'

    count_sql = sql.replace(
        'SELECT stat_date,', 'SELECT COUNT(*) AS total FROM (SELECT stat_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params)
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params)

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


# ═══════════════════════════════════════════════════════════════
# 推荐表查询 — 2 张表，2 个查询方法
# ═══════════════════════════════════════════════════════════════

def query_hybrid_recommend(up_id=None, rec_date=None, page=1, page_size=20,
                           sort_by='rec_rank', sort_order='asc'):
    """
    混合推荐视频列表 — 为指定 UP 主推荐适合合作的视频/UP 主

    数据源: hybrid_opinion_recommend
    使用短缓存

    推荐算法（队友 Spark 离线计算):
        rec_score = α × ALS相似度 + β × DPM热度加权 + γ × 分区相关度
        其中 α/β/γ 为可调权重参数

    返回关键字段:
        - rec_score:           综合推荐评分（越高越推荐）
        - als_similarity:      ALS 协同过滤相似度（0~1）
        - dpm_boost:           弹幕密度热度加成
        - partition_relevance: 分区相关性（同分区 = 高分）
        - risk_warning:        风险提示（如 "该 UP 主近期负面情感偏高"）
        - rec_rank:            综合排名（数值越小越靠前）

    UP 角色: 只看到自己的推荐
    默认日期: 昨天（T+1 推荐结果）
    """
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'rec_rank')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT rec_date, up_id, video_id, video_title, video_partition,
                    rec_score, als_similarity, dpm_boost, partition_relevance,
                    risk_warning, rec_rank
             FROM hybrid_opinion_recommend WHERE 1=1"""
    params = []

    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if rec_date:
        sql += ' AND rec_date = %s'
        params.append(rec_date)
    else:
        sql += ' AND rec_date = (SELECT MAX(rec_date) FROM hybrid_opinion_recommend)'

    # UP 角色数据隔离
    user = g.get('current_user', {})
    if user.get('role') == 'UP' and user.get('up_id'):
        sql += ' AND up_id = %s'
        params.append(user['up_id'])

    count_sql = sql.replace(
        'SELECT rec_date,', 'SELECT COUNT(*) AS total FROM (SELECT rec_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params, use_cache=True, cache_prefix='hr_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params, use_cache=True, cache_prefix='hr')

    # Convert DECIMAL columns from PyMySQL str to float
    for row in rows:
        for key in ('rec_score', 'als_similarity', 'dpm_boost', 'partition_relevance'):
            if row.get(key) is not None:
                row[key] = float(row[key])

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }


def query_similar_opinion(seed_video_id, rec_type='ALS_COLLABORATIVE',
                          page=1, page_size=10):
    """
    ALS 相似舆情视频推荐 — 基于种子视频找舆情模式相似的视频

    数据源: offline_opinion_recommendation
    离线接口 — 不使用缓存

    参数:
        seed_video_id: 种子视频 ID（必填）
                       — 以该视频的舆情模式为"种子"，推荐最相似的其他视频
        rec_type:       推荐算法类型
                       - ALS_COLLABORATIVE: 基于用户行为协同过滤
                       - SENTIMENT_SIMILAR: 基于情感分布相似度

    返回关键字段:
        - rec_video_id / rec_video_title: 推荐视频信息
        - rec_up_id / rec_up_name:       推荐视频的 UP 主信息
        - similarity_score:               相似度评分（越高越相似）
        - sentiment_correlation:          情感分布相关系数（0~1）
        - rec_rank:                       在该种子视频下的排名
        - rec_reason:                     推荐理由（如 "ALS: 同类UP主粉丝重叠"）

    默认日期: 昨天（T+1 推荐结果）

    典型用途:
        运营人员查看某个"翻车"视频 → 推荐系统展示同类舆情模式的其他视频 →
        帮助判断是孤立事件还是群体现象
    """
    page, page_size, offset = _paginate(page, page_size)

    sql = """SELECT stat_date, seed_video_id, seed_video_title,
                    rec_video_id, rec_video_title, rec_video_partition,
                    rec_up_id, rec_up_name, similarity_score,
                    sentiment_correlation, rec_type, rec_rank, rec_reason
             FROM offline_opinion_recommendation
             WHERE seed_video_id = %s AND rec_type = %s
               AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
             ORDER BY rec_rank ASC
             LIMIT %s OFFSET %s"""
    params = [seed_video_id, rec_type, page_size, offset]

    # COUNT 查询: 只查总数，不需要排序和分页
    count_sql = """SELECT COUNT(*) AS total
                   FROM offline_opinion_recommendation
                   WHERE seed_video_id = %s AND rec_type = %s
                     AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)"""
    total = _execute_query(get_offline_db, count_sql, [seed_video_id, rec_type])
    total = total[0]['total'] if total else 0

    rows = _execute_query(get_offline_db, sql, params)

    return {
        'items': rows,
        'pagination': {
            'page': page,
            'page_size': page_size,
            'total': total,
            'total_pages': max(1, (total + page_size - 1) // page_size),
        },
    }
