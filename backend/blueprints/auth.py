"""
认证蓝图 — 用户登录 / Token 刷新 / 获取当前用户
===============================================
端点:
  POST /api/v1/auth/login    — 用户名密码登录，返回 Access + Refresh Token
  POST /api/v1/auth/refresh  — 用 Refresh Token 换取新 Access Token
  GET  /api/v1/auth/me       — 获取当前登录用户信息 (需 JWT)

认证流程:
  1. 客户端 POST /login → 获得 access_token（2h） + refresh_token（7d）
  2. 后续请求在 Authorization 头携带: Bearer <access_token>
  3. Access Token 过期后，POST /refresh 用 Refresh Token 续签
  4. Refresh Token 也过期后，需重新登录

密码安全:
  - 传输层: 生产环境 Talisman 强制 HTTPS
  - 存储层: bcrypt 哈希（带盐，见 auth_service.hash_password）
  - 验证: 明文密码仅在内存中短暂存在，不落盘不记录日志
"""

from flask import Blueprint, request, jsonify

from services.auth_service import authenticate, generate_tokens, refresh_access_token
from decorators import require_auth

# ── 创建蓝图 ───────────────────────────────────────────────────
auth_bp = Blueprint('auth', __name__)


@auth_bp.route('/login', methods=['POST'])
def login():
    """
    用户登录 — 用户名 + 密码 → JWT Token

    请求体 (JSON):
      { "username": "admin", "password": "admin123" }

    成功响应:
      {
        "code": 200,
        "data": {
          "access_token": "eyJ...",     // 2 小时有效
          "refresh_token": "eyJ...",    // 7 天有效
          "user": { "user_id": 1, "username": "admin", "role": "ADMIN", "up_id": null }
        }
      }

    错误:
      400 — 用户名或密码为空
      401 — 用户名或密码错误（密码 bcrypt 验证失败 或 用户已禁用）
    """
    # silent=True 避免请求体为空时抛出异常
    data = request.get_json(silent=True) or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')

    # 参数校验
    if not username or not password:
        return jsonify({'code': 400, 'message': '用户名和密码不能为空'}), 400

    # 调用认证服务（bcrypt 比对 + 用户状态检查）
    user = authenticate(username, password)
    if not user:
        return jsonify({'code': 401, 'message': '用户名或密码错误'}), 401

    # 生成 Token 对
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
    """
    刷新 Access Token — 用 Refresh Token 换取新的 Access Token

    请求体 (JSON):
      { "refresh_token": "eyJ..." }

    成功响应:
      { "code": 200, "data": { "access_token": "eyJ..." } }

    错误:
      400 — 缺少 refresh_token
      401 — Refresh Token 无效 / 已过期 / 用户已禁用

    注意: 这里是单次刷新（不轮换 Refresh Token），
          如需更高安全性可改为 Refresh Token Rotation 模式
    """
    data = request.get_json(silent=True) or {}
    token = data.get('refresh_token', '')
    if not token:
        return jsonify({'code': 400, 'message': '缺少刷新令牌'}), 400

    # 调用服务层验证 Refresh Token 并生成新 Access Token
    new_access, error = refresh_access_token(token)
    if error:
        return jsonify({'code': 401, 'message': error}), 401

    return jsonify({
        'code': 200,
        'data': {'access_token': new_access},
    })


@auth_bp.route('/me', methods=['GET'])
@require_auth          # JWT 认证 → g.current_user
def me():
    """
    获取当前登录用户信息 — 需携带有效 JWT

    成功响应:
      {
        "code": 200,
        "data": {
          "id": 1, "username": "admin", "up_id": null,
          "created_at": "...", "is_active": 1, "role": "ADMIN"
        }
      }

    错误:
      401 — Token 无效或过期
      404 — 用户已被删除（Token 有效但数据库记录不存在）
    """
    from flask import g
    from services.auth_service import get_user_info

    # 从管理库查询用户最新信息（而非仅依赖 Token 中的快照）
    user = get_user_info(g.current_user['user_id'])
    if not user:
        return jsonify({'code': 404, 'message': '用户不存在'}), 404

    return jsonify({'code': 200, 'data': user})
