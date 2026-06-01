"""
离线分析数据查询蓝图

端点:
  GET /trend              — 历史情感走势 (opinion_trend_history)
  GET /up-health           — UP主健康度 (up_health_daily)
  GET /wordcloud           — 词云 (wordcloud_daily)
  GET /engagement-link     — 弹幕评论联动 (danmaku_engagement_link)
  GET /churn-risk          — 流失风险预警 (up_churn_risk)
  GET /partition-ranking   — 分区排行榜 (partition_ranking_daily)
  GET /user-profile        — 用户画像 (user_activity_profile)
"""
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request

from decorators import require_auth
from services.opinion_service import (
    query_offline_trend, query_up_health, query_wordcloud,
    query_engagement_link, query_churn_risk,
    query_partition_ranking, query_user_profile,
)

offline_bp = Blueprint('offline', __name__)


def _ok(data, message='success'):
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
    多视频历史情感走势对比
    ?video_id=       视频ID
    ?up_id=          UP主ID
    ?video_partition= 分区
    ?date_from=      起始日期 (YYYY-MM-DD)
    ?date_to=        截止日期 (YYYY-MM-DD)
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
    UP主粉丝情感健康度
    ?up_id=         UP主ID
    ?health_level=  HEALTHY/NORMAL/RISK/CRITICAL
    ?date_from=     起始日期
    ?date_to=       截止日期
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
    视频弹幕高频词云
    ?target_type=  VIDEO/PARTITION/GLOBAL
    ?target_id=    video_id 或 partition_name
    ?stat_date=    日期 (YYYY-MM-DD, 默认昨天)
    ?limit=        返回条数 (默认50)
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
    弹幕评论联动关联性分析
    ?video_id=             视频ID
    ?video_partition=      分区
    ?engagement_anomaly=   异常标记 (0/1)
    ?date_from= / ?date_to=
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
    流失高危UP主预警
    ?risk_level=  CRITICAL/HIGH/MEDIUM/LOW/NONE
    ?up_id=       UP主ID
    ?is_notified= 0/1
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
    分区舆情排行榜
    ?video_partition= 分区名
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
    用户活跃度画像
    ?sender_uid_hash= 用户UID哈希
    ?user_tag=        PASSIVE_VIEWER/ACTIVE_FAN/CRITIC/TROLL/UNKNOWN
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
