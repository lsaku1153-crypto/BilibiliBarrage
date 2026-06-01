import functools
from datetime import datetime, timezone

import jwt
from flask import request, g, jsonify

from config import Config


def require_auth(f):
    @functools.wraps(f)
    def wrapper(*args, **kwargs):
        auth_header = request.headers.get('Authorization', '')
        if not auth_header.startswith('Bearer '):
            return jsonify({'code': 401, 'message': '缺少认证令牌'}), 401

        token = auth_header[7:]
        try:
            payload = jwt.decode(
                token,
                Config.JWT_SECRET_KEY,
                algorithms=['HS256'],
            )
            exp = datetime.fromtimestamp(payload['exp'], tz=timezone.utc)
            if datetime.now(timezone.utc) > exp:
                return jsonify({'code': 401, 'message': '令牌已过期'}), 401

            g.current_user = {
                'user_id': payload['user_id'],
                'username': payload['username'],
                'role': payload['role'],
                'up_id': payload.get('up_id'),
            }
        except jwt.InvalidTokenError:
            return jsonify({'code': 401, 'message': '无效的令牌'}), 401

        return f(*args, **kwargs)

    return wrapper


def require_permission(permission):
    def decorator(f):
        @functools.wraps(f)
        def wrapper(*args, **kwargs):
            if g.current_user['role'] == 'ADMIN':
                return f(*args, **kwargs)

            from db import get_mgmt_db
            conn = get_mgmt_db()
            try:
                with conn.cursor() as cursor:
                    cursor.execute(
                        """SELECT 1 FROM user_roles ur
                           JOIN role_permissions rp ON ur.role_id = rp.role_id
                           JOIN permissions p ON rp.permission_id = p.id
                           WHERE ur.user_id = %s AND p.code = %s""",
                        (g.current_user['user_id'], permission),
                    )
                    if cursor.fetchone():
                        return f(*args, **kwargs)
            finally:
                conn.close()

            return jsonify({'code': 403, 'message': '权限不足'}), 403

        return wrapper

    return decorator
