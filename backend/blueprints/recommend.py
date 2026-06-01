"""
推荐引擎接口蓝图

端点:
  GET /videos           — 混合推荐 (hybrid_opinion_recommend)
  GET /similar-opinion  — 相似舆情推荐 (offline_opinion_recommendation)
"""
from datetime import datetime, timezone

from flask import Blueprint, jsonify, request

from decorators import require_auth
from services.opinion_service import query_hybrid_recommend, query_similar_opinion

recommend_bp = Blueprint('recommend', __name__)


def _ok(data, message='success'):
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
    混合推荐视频列表
    ?up_id=    UP主ID
    ?rec_date= 推荐日期 (YYYY-MM-DD, 默认昨天)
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
    ALS相似舆情视频推荐
    ?seed_video_id=  源视频ID (必填)
    ?rec_type=       推荐类型 ALS_COLLABORATIVE/SENTIMENT_SIMILAR (默认ALS)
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
