"""
舆情数据查询服务层 — 封装所有 rt_* / opinion_* 表查询逻辑。

职责:
  1. UP 角色数据隔离 — 在 SQL 中强制注入 AND up_id = %s
  2. 高频接口短缓存 (2秒) — 防止前端轮询打爆 MySQL
  3. sort_by 白名单校验 — 防 SQL 注入
  4. 分页 (page/page_size, page_size 上限 100)

数据源:
  实时表 (DB_RT):     rt_dpm_stats, rt_sentiment_dist, rt_hotwords,
                      rt_alarm_events, rt_up_sentiment_index, rt_water_army_suspect
  离线表 (DB_OFFLINE): opinion_trend_history, up_health_daily, wordcloud_daily,
                      danmaku_engagement_link, up_churn_risk, partition_ranking_daily,
                      offline_opinion_recommendation, hybrid_opinion_recommend,
                      user_activity_profile
"""
import time
import threading
from flask import g

from db import get_rt_db, get_offline_db

# ── 高频接口短缓存 (2 秒 TTL) ──────────────────────────────
_cache = {}
_cache_lock = threading.Lock()
CACHE_TTL = 2  # 秒


def _cache_key(prefix, **kwargs):
    """生成缓存 key"""
    return prefix + ':' + ','.join(f'{k}={v}' for k, v in sorted(kwargs.items()))


def _cache_get(key):
    with _cache_lock:
        entry = _cache.get(key)
        if entry and time.time() - entry['ts'] < CACHE_TTL:
            return entry['val']
    return None


def _cache_set(key, val):
    with _cache_lock:
        _cache[key] = {'val': val, 'ts': time.time()}


# ── 通用辅助 ───────────────────────────────────────────────

# 实时表排序字段白名单
RT_SORT_WHITELIST = {
    'window_end', 'dpm', 'negative_ratio', 'sentiment_index',
    'satisfaction_score', 'frequency', 'alarm_time', 'severity',
    'suspect_level', 'duplicate_ratio',
}

# 离线表排序字段白名单
OFFLINE_SORT_WHITELIST = {
    'stat_date', 'health_score', 'health_rank', 'rec_score',
    'rec_rank', 'similarity_score', 'total_danmaku', 'frequency',
    'tfidf_score', 'health_drop_pct', 'dpm_drop_pct',
    'positive_ratio', 'negative_ratio', 'sentiment_index',
    'dpm_daily_avg', 'dpm_peak',
}


def _validate_sort(sort_by, whitelist, default='window_end'):
    """校验排序字段白名单，不合法则使用默认值"""
    if sort_by and sort_by in whitelist:
        return sort_by
    return default


def _up_filter():
    """UP 角色数据隔离 — 返回 (extra_sql, params) 片段"""
    user = g.get('current_user', {})
    if user.get('role') == 'UP' and user.get('up_id'):
        return 'AND up_id = %s', [user['up_id']]
    return '', []


def _paginate(page, page_size):
    """分页参数规范化"""
    page = max(1, int(page or 1))
    page_size = min(max(1, int(page_size or 20)), 100)
    offset = (page - 1) * page_size
    return page, page_size, offset


def _execute_query(db_func, sql, params, use_cache=False, cache_prefix=''):
    """执行查询，可选短缓存"""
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
        conn.close()


# ════════════════════════════════════════════════════════════
# 实时表查询 (DB_RT)
# ════════════════════════════════════════════════════════════

def query_sentiment(video_id=None, up_id=None, video_partition=None,
                    window_type='30s', page=1, page_size=20,
                    sort_by='window_end', sort_order='desc'):
    """实时情感分布 — rt_sentiment_dist"""
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, RT_SORT_WHITELIST, 'window_end')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

    sql = """SELECT id, video_id, video_title, video_partition, up_id, up_name,
                    total_danmaku, positive_count, neutral_count, negative_count,
                    positive_ratio, neutral_ratio, negative_ratio, sentiment_index,
                    aggressive_count, aggressive_ratio,
                    video_time_start, video_time_end,
                    window_start, window_end, window_type
             FROM rt_sentiment_dist WHERE window_type = %s"""
    params = [window_type]

    if video_id:
        sql += ' AND video_id = %s'
        params.append(video_id)
    if up_id:
        sql += ' AND up_id = %s'
        params.append(up_id)
    if video_partition:
        sql += ' AND video_partition = %s'
        params.append(video_partition)

    filter_sql, filter_params = _up_filter()
    sql += f' {filter_sql}'
    params.extend(filter_params)

    count_sql = sql.replace(
        'SELECT id, video_id,', 'SELECT COUNT(*) AS total FROM (SELECT video_id,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_rt_db, count_sql, params, use_cache=True, cache_prefix='sentiment_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_rt_db, sql, params, use_cache=True, cache_prefix='sentiment')

    return {
        'items': rows,
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_dpm(video_id=None, up_id=None, video_partition=None,
              page=1, page_size=20, sort_by='dpm', sort_order='desc'):
    """实时 DPM — rt_dpm_stats"""
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, RT_SORT_WHITELIST, 'dpm')
    sort_order = 'DESC' if sort_order == 'desc' else 'ASC'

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

    filter_sql, filter_params = _up_filter()
    sql += f' {filter_sql}'
    params.extend(filter_params)

    count_sql = sql.replace(
        'SELECT id, video_id,', 'SELECT COUNT(*) AS total FROM (SELECT video_id,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_rt_db, count_sql, params, use_cache=True, cache_prefix='dpm_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_rt_db, sql, params, use_cache=True, cache_prefix='dpm')

    return {
        'items': rows,
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_hot_videos(limit=20):
    """突发热点视频 Top-N — rt_dpm_stats 最近1分钟 DPM 排行"""
    sql = """SELECT video_id, video_title, video_partition, up_id, up_name,
                    MAX(dpm) AS peak_dpm, MAX(unique_senders) AS max_senders
             FROM rt_dpm_stats
             WHERE window_end >= DATE_SUB(NOW(), INTERVAL 1 MINUTE)
             GROUP BY video_id, video_title, video_partition, up_id, up_name
             ORDER BY peak_dpm DESC
             LIMIT %s"""
    rows = _execute_query(get_rt_db, sql, [min(limit, 50)], use_cache=True, cache_prefix='hot_videos')
    return rows


def query_hotwords(video_id=None, video_partition=None, limit=20):
    """实时高频词 — rt_hotwords"""
    sql = """SELECT video_id, video_partition, keyword, frequency,
                    sentiment_avg, is_negative_trend, window_start, window_end
             FROM rt_hotwords WHERE window_end >= DATE_SUB(NOW(), INTERVAL 10 SECOND)"""
    params = []

    if video_id:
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
    """实时报警事件 — rt_alarm_events"""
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
        sql += ' AND is_handled = %s'
        params.append(int(is_handled))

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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_up_satisfaction(up_id=None, page=1, page_size=20,
                          sort_by='satisfaction_score', sort_order='desc'):
    """UP 主满意度 — rt_up_sentiment_index"""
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

    # UP 角色: 只看自己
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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_water_army(video_id=None, suspect_level=None, page=1, page_size=20,
                     sort_by='window_end', sort_order='desc'):
    """水军嫌疑 — rt_water_army_suspect"""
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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


# ════════════════════════════════════════════════════════════
# 离线表查询 (DB_OFFLINE)
# ════════════════════════════════════════════════════════════

def query_offline_trend(video_id=None, up_id=None, video_partition=None,
                        date_from=None, date_to=None,
                        page=1, page_size=20, sort_by='stat_date', sort_order='desc'):
    """离线舆情趋势 — opinion_trend_history"""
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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_up_health(up_id=None, health_level=None, date_from=None, date_to=None,
                    page=1, page_size=20, sort_by='stat_date', sort_order='desc'):
    """UP 主健康度 — up_health_daily"""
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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_wordcloud(target_type=None, target_id=None, stat_date=None, limit=50):
    """词云 — wordcloud_daily"""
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
        sql += ' AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)'

    sql += ' ORDER BY tfidf_score DESC LIMIT %s'
    params.append(min(limit, 100))
    rows = _execute_query(get_offline_db, sql, params, use_cache=True, cache_prefix='wordcloud')
    return rows


def query_engagement_link(video_id=None, video_partition=None, engagement_anomaly=None,
                          date_from=None, date_to=None,
                          page=1, page_size=20, sort_by='stat_date', sort_order='desc'):
    """弹幕评论联动 — danmaku_engagement_link"""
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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_churn_risk(risk_level=None, up_id=None, is_notified=None,
                     page=1, page_size=20, sort_by='health_drop_pct', sort_order='desc'):
    """流失风险 — up_churn_risk"""
    page, page_size, offset = _paginate(page, page_size)
    sort_by = _validate_sort(sort_by, OFFLINE_SORT_WHITELIST, 'health_drop_pct')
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
    # 默认查最新一天
    sql += ' AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)'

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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_partition_ranking(video_partition=None, page=1, page_size=20,
                            sort_by='health_rank', sort_order='asc'):
    """分区排行榜 — partition_ranking_daily"""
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
    sql += ' AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)'

    count_sql = sql.replace(
        'SELECT stat_date,', 'SELECT COUNT(*) AS total FROM (SELECT stat_date,', 1
    ) + ') AS _cnt'
    total = _execute_query(get_offline_db, count_sql, params, use_cache=True, cache_prefix='pr_cnt')
    total = total[0]['total'] if total else 0

    sql += f' ORDER BY {sort_by} {sort_order} LIMIT {page_size} OFFSET {offset}'
    rows = _execute_query(get_offline_db, sql, params, use_cache=True, cache_prefix='pr')

    return {
        'items': rows,
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_user_profile(sender_uid_hash=None, user_tag=None,
                       page=1, page_size=20, sort_by='total_danmaku', sort_order='desc'):
    """用户画像 — user_activity_profile"""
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
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


# ════════════════════════════════════════════════════════════
# 推荐表查询 (DB_OFFLINE)
# ════════════════════════════════════════════════════════════

def query_hybrid_recommend(up_id=None, rec_date=None, page=1, page_size=20,
                           sort_by='rec_rank', sort_order='asc'):
    """混合推荐 — hybrid_opinion_recommend"""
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
        sql += ' AND rec_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)'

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

    return {
        'items': rows,
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }


def query_similar_opinion(seed_video_id, rec_type='ALS_COLLABORATIVE',
                          page=1, page_size=10):
    """相似舆情推荐 — offline_opinion_recommendation"""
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

    count_sql = """SELECT COUNT(*) AS total
                   FROM offline_opinion_recommendation
                   WHERE seed_video_id = %s AND rec_type = %s
                     AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)"""
    total = _execute_query(get_offline_db, count_sql, [seed_video_id, rec_type])
    total = total[0]['total'] if total else 0

    rows = _execute_query(get_offline_db, sql, params)

    return {
        'items': rows,
        'pagination': {'page': page, 'page_size': page_size, 'total': total,
                       'total_pages': max(1, (total + page_size - 1) // page_size)},
    }
