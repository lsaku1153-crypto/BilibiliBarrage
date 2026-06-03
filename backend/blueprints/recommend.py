"""
推荐引擎接口蓝图
=================
端点:
  GET /videos           — 混合推荐（hybrid_opinion_recommend）
  GET /similar-opinion  — ALS 相似舆情推荐（offline_opinion_recommendation）

推荐策略:
  1. 混合推荐: 融合 ALS 协同过滤 + DPM 热度加权 + 分区相关性
     → 为每个 UP 主推荐适合合作的视频/UP 主
  2. 相似舆情推荐: 基于 ALS 或情感相似度，找与种子视频舆情模式相似的其他视频
     → 帮助运营发现"同类型舆情"的视频
"""

from datetime import datetime, timezone

from flask import Blueprint, jsonify, request

from decorators import require_auth
from services.opinion_service import query_hybrid_recommend, query_similar_opinion

# ── 创建蓝图 ───────────────────────────────────────────────────
recommend_bp = Blueprint('recommend', __name__)


def _ok(data, message='success'):
    """
    统一成功响应构造器

    格式与其他蓝图一致:
      { "code": 200, "message": "success", "data": {...}, "timestamp": "..." }
    """
    return jsonify({
        'code': 200,
        'message': message,
        'data': data,
        'timestamp': datetime.now(timezone.utc).isoformat(),
    })


@recommend_bp.route('/videos', methods=['GET'])
@require_auth
def recommend_videos():
    """
    混合推荐视频列表 — 为指定 UP 主推荐合作视频

    Query 参数:
      ?up_id=    UP 主 ID
      ?rec_date= 推荐日期 YYYY-MM-DD（默认昨天）
      ?page= / ?page_size= / ?sort_by= / ?sort_order=

    数据源: hybrid_opinion_recommend

    返回: 推荐视频列表，按 rec_score 降序
      每条包含: 视频信息 + rec_score（综合推荐分）+
                als_similarity（ALS 协同相似度）+
                dpm_boost（弹幕密度热度加成）+
                partition_relevance（分区相关性）+
                risk_warning（风险提示）

    推荐算法（队友Spark离线计算）:
      rec_score = α × ALS相似度 + β × DPM热度 + γ × 分区相关度
      最终按 rec_rank 排序
    """
    data = query_hybrid_recommend(
        up_id=request.args.get('up_id', type=int),
        rec_date=request.args.get('rec_date'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 20, type=int),
        sort_by=request.args.get('sort_by', 'rec_rank'),
        sort_order=request.args.get('sort_order', 'asc'),
    )
    return _ok({'recommendations': data['items'], 'pagination': data['pagination']})


@recommend_bp.route('/similar-opinion', methods=['GET'])
@require_auth
def similar_opinion():
    """
    ALS 相似舆情视频推荐 — 基于种子视频找舆情模式相似的视频

    Query 参数:
      ?seed_video_id=  源视频 ID（必填）
                        — 以该视频的舆情模式为种子，找到相似的其他视频
      ?rec_type=       推荐算法类型（默认 ALS_COLLABORATIVE）
                        — ALS_COLLABORATIVE: 基于用户行为协同过滤
                        — SENTIMENT_SIMILAR: 基于情感分布相似度
      ?page= / ?page_size=

    数据源: offline_opinion_recommendation

    返回: 按 similarity_score 降序排列的推荐视频
      每条包含: rec_video_id / rec_video_title / similarity_score /
                sentiment_correlation / rec_reason

    错误: 400 — 缺少必填参数 seed_video_id
    """
    seed_video_id = request.args.get('seed_video_id')
    if not seed_video_id:
        return jsonify({
            'code': 400,
            'message': '缺少必填参数: seed_video_id',
            'data': None,
            'timestamp': datetime.now(timezone.utc).isoformat(),
        }), 400

    data = query_similar_opinion(
        seed_video_id=seed_video_id,
        rec_type=request.args.get('rec_type', 'ALS_COLLABORATIVE'),
        page=request.args.get('page', 1, type=int),
        page_size=request.args.get('page_size', 10, type=int),
    )
    return _ok({'recommendations': data['items'], 'pagination': data['pagination']})
