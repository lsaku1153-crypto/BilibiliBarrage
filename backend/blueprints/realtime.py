"""
实时情感数据查询蓝图
=====================
所有端点需要 JWT 认证（@require_auth），从 opinion_service 获取数据。

端点一览:
  GET /sentiment       — 实时情感分布（rt_sentiment_dist）
  GET /dpm             — 弹幕密度 DPM（rt_dpm_stats）
  GET /hotwords        — 实时高频词 Top-N（rt_hotwords）
  GET /alarms          — 报警事件列表（rt_alarm_events）
  GET /up-index        — UP 主满意度指数（rt_up_sentiment_index）
  GET /hot-videos      — 突发热点视频 Top-N（最近 1 分钟 DPM 排行）
  GET /water-army      — 水军/刷屏嫌疑检测（rt_water_army_suspect）

通用机制:
  - 统一响应格式: {code, message, data, timestamp}
  - UP 角色数据隔离: Service 层自动注入 WHERE up_id 过滤
  - 高频接口短缓存: sentiment / dpm / hotwords / hot-videos 有 2 秒内存缓存
  - 分页: page/page_size，上限 100
  - 排序: sort_by 白名单校验，防 SQL 注入
"""

from datetime import datetime, timezone

from flask import Blueprint, jsonify, request, g

from decorators import require_auth
from services.opinion_service import (
    query_sentiment, query_dpm, query_hotwords, query_alarms,
    query_up_satisfaction, query_hot_videos, query_water_army,
)

# ── 创建蓝图 ───────────────────────────────────────────────────
realtime_bp = Blueprint('realtime', __name__)


def _ok(data, message='success'):
    """
    统一成功响应构造器

    所有实时接口返回格式:
      {
        "code": 200,
        "message": "success",
        "data": { "items": [...], "pagination": {...} },
        "timestamp": "2026-06-03T12:00:00+00:00"
      }

    timestamp 使用 UTC 时间 ISO 8601 格式，便于前端时区转换
    """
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
    实时情感分布 — 按时间窗口展示弹幕正/中/负/攻击性情感占比

    Query 参数:
      ?video_id=        视频 ID（可选，筛选单个视频）
      ?up_id=           UP 主 ID（可选，筛选 UP 主的所有视频）
      ?video_partition= 分区名（可选，如 "鬼畜" / "游戏"）
      ?window_type=     窗口类型: 10s / 30s / 5min（默认 30s）
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: rt_sentiment_dist
    高频接口 — 有 2 秒短缓存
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
    实时弹幕密度 DPM（Danmaku Per Minute）— 每分钟弹幕数量

    Query 参数:
      ?video_id=        视频 ID
      ?up_id=           UP 主 ID
      ?video_partition= 分区名
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: rt_dpm_stats
    高频接口 — 有 2 秒短缓存

    典型用途: 大屏实时弹幕量曲线图 / 峰值检测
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
    实时高频词 Top-N — 最近 10 秒窗口内的弹幕热词

    Query 参数:
      ?video_id=        视频 ID
      ?video_partition= 分区名
      ?limit=           返回条数（默认 20，上限 50）

    数据源: rt_hotwords（过滤 window_end >= NOW() - 10s）
    高频接口 — 有 2 秒短缓存

    返回内涵盖: 关键词 / 词频 / 情感均值 / 是否负面趋势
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
    报警事件列表 — 情感异常 / DPM 尖峰 / 攻击性飙升 等

    Query 参数:
      ?video_id=    视频 ID
      ?up_id=       UP 主 ID
      ?severity=    报警级别: CRITICAL / HIGH / MEDIUM / LOW
      ?is_handled=  处理状态: 0=未处理 / 1=已处理
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: rt_alarm_events
    无短缓存（报警需要实时性）

    返回内涵盖: 报警类型 / 触发条件 / 样本弹幕 / 关键词 / 预计受众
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
    UP 主满意度指数 — 综合正面率/负面率/攻击性率的加权评分

    Query 参数:
      ?up_id=   UP 主 ID
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: rt_up_sentiment_index
    高频接口 — 有 2 秒短缓存

    UP 角色自动过滤: 只能看到自己的数据
    返回字段: satisfaction_score / positive_ratio / negative_ratio / trend_direction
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
    突发热点视频 Top-N — 最近 1 分钟内 DPM 峰值排行

    Query 参数:
      ?limit= 返回条数（默认 20，上限 50）

    数据源: rt_dpm_stats（聚合最近 1 分钟窗口）
    高频接口 — 有 2 秒短缓存

    用途: 舆情大屏"突发事件"模块 — 快速发现弹幕量突然暴增的视频
    """
    rows = query_hot_videos(
        limit=request.args.get('limit', 20, type=int),
    )
    return _ok({'videos': rows})


@realtime_bp.route('/water-army', methods=['GET'])
@require_auth
def water_army():
    """
    水军/刷屏嫌疑检测 — 基于文本去重率和发送者去重率

    Query 参数:
      ?video_id=       视频 ID
      ?suspect_level=  嫌疑等级: HIGH / MEDIUM / LOW
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: rt_water_army_suspect
    高频接口 — 有 2 秒短缓存

    核心指标:
      - duplicate_ratio: 弹幕文本去重率（越高越可疑）
      - sender_dedup_ratio: 发送者去重率（越少唯一发送者越可疑）
      - suspect_level: 综合判定等级（HIGH/MEDIUM/LOW/NONE）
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
