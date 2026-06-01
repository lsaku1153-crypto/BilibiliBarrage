"""
实时情感数据查询蓝图

端点:
  GET /sentiment       — 实时情感分布 (rt_sentiment_dist)
  GET /dpm             — 弹幕密度 (rt_dpm_stats)
  GET /hotwords        — 高频词 (rt_hotwords)
  GET /alarms          — 报警事件 (rt_alarm_events)
  GET /up-index        — UP主满意度 (rt_up_sentiment_index)
  GET /hot-videos      — 突发热点视频 Top-N
  GET /water-army      — 水军嫌疑 (rt_water_army_suspect)
"""
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request, g

from decorators import require_auth
from services.opinion_service import (
    query_sentiment, query_dpm, query_hotwords, query_alarms,
    query_up_satisfaction, query_hot_videos, query_water_army,
)

realtime_bp = Blueprint('realtime', __name__)


def _ok(data, message='success'):
    return jsonify({
        'code': 200,
        'message': message,
        'data': data,
        'timestamp': datetime.now(timezone.utc).isoformat(),
    })


@realtime_bp.route('/sentiment', methods=['GET'])
@require_auth
def sentiment_dist():
    """
    实时情感分布
    ?video_id=    视频ID
    ?up_id=       UP主ID
    ?video_partition= 分区
    ?window_type= 窗口类型 (10s/30s/5min, 默认30s)
    """
    data = query_sentiment(
        video_id=request.args.get('video_id'),
        up_id=request.args.get('up_id', type=int),
        video_partition=request.args.get('video_partition'),
        window_type=request.args.get('window_type', '30s'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@realtime_bp.route('/dpm', methods=['GET'])
@require_auth
def dpm():
    """
    实时弹幕密度 (DPM)
    ?video_id=    视频ID
    ?up_id=       UP主ID
    ?video_partition= 分区
    """
    data = query_dpm(
        video_id=request.args.get('video_id'),
        up_id=request.args.get('up_id', type=int),
        video_partition=request.args.get('video_partition'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'dpm'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@realtime_bp.route('/hotwords', methods=['GET'])
@require_auth
def hotwords():
    """
    实时高频词 Top-N
    ?video_id=    视频ID
    ?video_partition= 分区
    ?limit=       返回条数 (默认20)
    """
    rows = query_hotwords(
        video_id=request.args.get('video_id'),
        video_partition=request.args.get('video_partition'),
        limit=request.args.get('limit', 20, type=int),
    )
    return _ok({'words': rows})


@realtime_bp.route('/alarms', methods=['GET'])
@require_auth
def alarms():
    """
    报警事件列表
    ?video_id=    视频ID
    ?up_id=       UP主ID
    ?severity=    CRITICAL/HIGH/MEDIUM/LOW
    ?is_handled=  0/1/2
    """
    data = query_alarms(
        video_id=request.args.get('video_id'),
        up_id=request.args.get('up_id', type=int),
        severity=request.args.get('severity'),
        is_handled=request.args.get('is_handled', type=int),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'alarm_time'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@realtime_bp.route('/up-index', methods=['GET'])
@require_auth
def up_index():
    """
    UP主满意度指数
    ?up_id=       UP主ID
    """
    data = query_up_satisfaction(
        up_id=request.args.get('up_id', type=int),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'satisfaction_score'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)


@realtime_bp.route('/hot-videos', methods=['GET'])
@require_auth
def hot_videos():
    """
    突发热点视频 Top-N (最近1分钟 DPM 排行)
    ?limit= 返回条数 (默认20)
    """
    rows = query_hot_videos(
        limit=request.args.get('limit', 20, type=int),
    )
    return _ok({'videos': rows})


@realtime_bp.route('/water-army', methods=['GET'])
@require_auth
def water_army():
    """
    水军/刷屏嫌疑检测
    ?video_id=      视频ID
    ?suspect_level= HIGH/MEDIUM/LOW/NONE
    """
    data = query_water_army(
        video_id=request.args.get('video_id'),
        suspect_level=request.args.get('suspect_level'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'window_end'),
        sort_order=request.args.get('sort_order', 'desc'),
    )
    return _ok(data)
