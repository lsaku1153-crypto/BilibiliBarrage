"""
离线分析数据查询蓝图
=====================
所有端点需要 JWT 认证（@require_auth），从 opinion_service 获取数据。

端点一览:
  GET /trend              — 多视频历史情感走势对比（opinion_trend_history）
  GET /up-health           — UP 主粉丝情感健康度（up_health_daily）
  GET /wordcloud           — 弹幕高频词云（wordcloud_daily）
  GET /engagement-link     — 弹幕-评论联动关联分析（danmaku_engagement_link）
  GET /churn-risk          — UP 主流失风险预警（up_churn_risk）
  GET /partition-ranking   — 分区舆情排行榜（partition_ranking_daily）
  GET /user-profile        — 用户活跃度画像（user_activity_profile）

与实时接口的区别:
  - 数据粒度: 按天（stat_date）而非秒/分钟
  - 数据来源: 队友 Spark 离线批处理任务写入
  - 默认查昨天数据（stat_date = CURDATE() - 1 天）
  - 支持 date_from / date_to 日期范围筛选
"""

from datetime import datetime, timezone

from flask import Blueprint, jsonify, request

from decorators import require_auth
from services.opinion_service import (
    query_offline_trend, query_up_health, query_wordcloud,
    query_engagement_link, query_churn_risk,
    query_partition_ranking, query_user_profile,
)

# ── 创建蓝图 ───────────────────────────────────────────────────
offline_bp = Blueprint('offline', __name__)


def _ok(data, message='success'):
    """
    统一成功响应构造器

    格式与实时接口一致，保证前端统一处理:
      { "code": 200, "message": "success", "data": {...}, "timestamp": "..." }
    """
    return jsonify({
        'code': 200,
        'message': message,
        'data': data,
        'timestamp': datetime.now(timezone.utc).isoformat(),
    })


@offline_bp.route('/trend', methods=['GET'])
@require_auth
def trend_history():
    """
    多视频历史情感走势对比 — T+1 天级数据

    Query 参数:
      ?video_id=        视频 ID
      ?up_id=           UP 主 ID
      ?video_partition= 分区名
      ?date_from=       起始日期 YYYY-MM-DD
      ?date_to=         截止日期 YYYY-MM-DD
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: opinion_trend_history
    返回: 每日正/中/负情感占比 + 情感指数 + DPM 日均/峰值 + 7天/30天趋势

    典型用途: 前端折线图 — 展示某个视频或 UP 主的长期情感变化
    """
    data = query_offline_trend(
        video_id=request.args.get('video_id'),
        up_id=request.args.get('up_id', type=int),
        video_partition=request.args.get('video_partition'),
        date_from=request.args.get('date_from'),
        date_to=request.args.get('date_to'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'stat_date'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@offline_bp.route('/up-health', methods=['GET'])
@require_auth
def up_health():
    """
    UP 主粉丝情感健康度 — 综合评分 + 流失预警标记

    Query 参数:
      ?up_id=         UP 主 ID
      ?health_level=  健康等级: HEALTHY / NORMAL / RISK / CRITICAL
      ?date_from=     起始日期 YYYY-MM-DD
      ?date_to=       截止日期 YYYY-MM-DD
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: up_health_daily
    UP 角色自动过滤为自身数据

    返回核心字段:
      - health_score: 综合健康度评分（0~100）
      - health_level: HEALTHY(>80) / NORMAL(60-80) / RISK(40-60) / CRITICAL(<40)
      - satisfaction_7d/30d: 7天/30天平均满意度
      - trend_7d_pct/30d_pct: 情感趋势变化百分比
      - churn_risk_flag: 是否标记为流失高风险
    """
    data = query_up_health(
        up_id=request.args.get('up_id', type=int),
        health_level=request.args.get('health_level'),
        date_from=request.args.get('date_from'),
        date_to=request.args.get('date_to'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'stat_date'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@offline_bp.route('/wordcloud', methods=['GET'])
@require_auth
def wordcloud():
    """
    视频弹幕高频词云 — 按 TF-IDF 权重排序

    Query 参数:
      ?target_type=  目标类型: VIDEO / PARTITION / GLOBAL
      ?target_id=    目标标识: video_id 或 partition_name
      ?stat_date=    日期 YYYY-MM-DD（默认昨天）
      ?limit=        返回条数（默认 50，上限 100）

    数据源: wordcloud_daily
    高频接口 — 有 2 秒短缓存

    返回: keyword / frequency / tfidf_score / sentiment_label
    前端用于生成词云图，词的大小对应 tfidf_score
    """
    rows = query_wordcloud(
        target_type=request.args.get('target_type'),
        target_id=request.args.get('target_id'),
        stat_date=request.args.get('stat_date'),
        limit=request.args.get('limit', 50, type=int),
    )
    return _ok({'words': rows})


@offline_bp.route('/engagement-link', methods=['GET'])
@require_auth
def engagement_link():
    """
    弹幕-评论互动联动分析 — 弹幕量 vs 点赞/投币/收藏/分享/播放量

    Query 参数:
      ?video_id=            视频 ID
      ?video_partition=     分区名
      ?engagement_anomaly=  异常标记: 0=正常 / 1=异常
      ?date_from= / ?date_to=
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: danmaku_engagement_link

    核心指标:
      - like/coin/collect/share/view 互动数据
      - like_per_danmaku / coin_per_danmaku: 弹幕-评论转化率
      - engagement_anomaly: 互动量异常标记（弹幕暴增但点赞未跟上 → 可能是水军）

    用途: 运营分析 — 判断弹幕活跃度与真实互动是否匹配
    """
    data = query_engagement_link(
        video_id=request.args.get('video_id'),
        video_partition=request.args.get('video_partition'),
        engagement_anomaly=request.args.get('engagement_anomaly', type=int),
        date_from=request.args.get('date_from'),
        date_to=request.args.get('date_to'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'stat_date'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@offline_bp.route('/churn-risk', methods=['GET'])
@require_auth
def churn_risk():
    """
    流失高危 UP 主预警 — 健康度 7 天内断崖式下降的 UP 主

    Query 参数:
      ?risk_level=  风险等级: CRITICAL / HIGH / MEDIUM / LOW
      ?up_id=       UP 主 ID
      ?is_notified= 是否已通知: 0=未通知 / 1=已通知
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: up_churn_risk（默认查昨天）
    UP 角色自动过滤为自身数据

    返回: 当前健康度 / 7天前健康度 / 下降幅度 / 风险因素 / 建议操作
    运营人员据此联系 UP 主了解情况，提前干预防止流失
    """
    data = query_churn_risk(
        risk_level=request.args.get('risk_level'),
        up_id=request.args.get('up_id', type=int),
        is_notified=request.args.get('is_notified', type=int),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'health_drop_pct'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@offline_bp.route('/partition-ranking', methods=['GET'])
@require_auth
def partition_ranking():
    """
    分区舆情排行榜 — 各分区按健康度排序

    Query 参数:
      ?video_partition= 分区名（可选，筛选单个分区）
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: partition_ranking_daily（默认查昨天）
    高频接口 — 有 2 秒短缓存

    返回: 活跃视频数 / 总弹幕 / 平均 DPM / 情感占比 / 健康评分 / 排名 / 热门关键词
    前端用于分区对比柱状图、排行榜
    """
    data = query_partition_ranking(
        video_partition=request.args.get('video_partition'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'health_rank'),
        sort_order=request.args.get('sort_order', 'asc'),
    )
    return _ok(data)


@offline_bp.route('/user-profile', methods=['GET'])
@require_auth
def user_profile():
    """
    用户活跃度画像 — 弹幕用户的分类标签和行为模式

    Query 参数:
      ?sender_uid_hash= 用户 UID 哈希值
      ?user_tag=        用户标签: PASSIVE_VIEWER / ACTIVE_FAN / CRITIC / TROLL / UNKNOWN
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: user_activity_profile（默认查昨天）

    返回: 总弹幕数 / 活跃视频数 / 活跃分区数 / 情感偏好 /
          活跃高峰时段 / 平均弹幕长度 / 热门关键词 / 用户标签 / 是否疑似水军

    用户标签含义:
      - PASSIVE_VIEWER: 被动观看者（低互动）
      - ACTIVE_FAN: 活跃粉丝（正面情感为主）
      - CRITIC: 批评者（负面情感为主）
      - TROLL: 引战/刷屏者（攻击性高）
      - UNKNOWN: 数据不足，尚无法分类
    """
    data = query_user_profile(
        sender_uid_hash=request.args.get('sender_uid_hash'),
        user_tag=request.args.get('user_tag'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'total_danmaku'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)
