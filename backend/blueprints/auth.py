from flask import Blueprint, request, jsonify

from services.auth_service import authenticate, generate_tokens, refresh_access_token
from decorators import require_auth

auth_bp = Blueprint('auth', __name__)


@auth_bp.route('/login', methods=['POST'])
def login():
    data = request.get_json(silent=True) or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')

    if not username or not password:
        return jsonify({'code': 400, 'message': '用户名和密码不能为空'}), 400

    user = authenticate(username, password)
    if not user:
        return jsonify({'code': 401, 'message': '用户名或密码错误'}), 401

    access_token, refresh_token = generate_tokens(user)
    return jsonify({
        'code': 200,
        'data': {
            'access_token': access_token,
            'refresh_token': refresh_token,
            'user': user,
        },
    })


@auth_bp.route('/refresh', methods=['POST'])
def refresh():
    data = request.get_json(silent=True) or {}
    token = data.get('refresh_token', '')
    if not token:
        return jsonify({'code': 400, 'message': '缺少刷新令牌'}), 400

    new_access, error = refresh_access_token(token)
    if error:
        return jsonify({'code': 401, 'message': error}), 401

    return jsonify({
        'code': 200,
        'data': {'access_token': new_access},
    })


@auth_bp.route('/me', methods=['GET'])
@require_auth
def me():
    from flask import g
    from services.auth_service import get_user_info

    user = get_user_info(g.current_user['user_id'])
    if not user:
        return jsonify({'code': 404, 'message': '用户不存在'}), 404

    return jsonify({'code': 200, 'data': user})
