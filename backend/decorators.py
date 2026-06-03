"""
认证与鉴权装饰器模块
=====================
提供两个核心装饰器，用于保护 Flask 路由端点：

  @require_auth             — JWT 认证（验证 Bearer Token 有效性）
  @require_permission(code) — RBAC 权限鉴权（检查用户是否有指定权限）

典型用法:
  @admin_bp.route('/users', methods=['GET'])
  @require_auth                          # 先验证 JWT
  @require_permission('user:read')       # 再检查权限
  def list_users():
      ...

认证流程:
  1. 从 Authorization 头提取 Bearer Token
  2. 使用 HS256 算法 + JWT_SECRET_KEY 解码
  3. 校验过期时间
  4. 将用户信息注入 flask.g.current_user
  5. 鉴权时: ADMIN 角色自动拥有所有权限，其他角色查库验证

安全要点:
  - Token 签名使用 HS256（HMAC-SHA256），密钥不泄露则无法伪造
  - Access Token 有效期 2 小时，过期需用 Refresh Token 续签
  - 参数化查询防 SQL 注入（权限检查时）
"""

import functools
from datetime import datetime, timezone

import jwt
from flask import request, g, jsonify

from config import Config


def require_auth(f):
    """
    JWT 认证装饰器 — 验证请求是否携带有效的 Bearer Token

    验证步骤:
      1. 提取 Authorization: Bearer <token>
      2. 解码 JWT（HS256）
      3. 检查过期时间
      4. 将解码后的用户信息存入 flask.g.current_user

    成功时 g.current_user 结构:
      {
          'user_id': int,      # 用户 ID
          'username': str,     # 用户名
          'role': str,         # 角色名 (ADMIN / AUDITOR / UP / OPERATOR)
          'up_id': int | None, # UP 主 ID（UP 角色专属，用于数据隔离）
      }

    失败返回:
      401 - 缺少认证令牌
      401 - 令牌已过期
      401 - 无效的令牌
    """
    @functools.wraps(f)     # 保留原函数的 __name__ / __doc__ 等元信息
    def wrapper(*args, **kwargs):
        # ── 1. 提取 Bearer Token ───────────────────────────
        auth_header = request.headers.get('Authorization', '')
        if not auth_header.startswith('Bearer '):
            return jsonify({'code': 401, 'message': '缺少认证令牌'}), 401

        # 跳过 "Bearer " 前缀（7 个字符），取 Token 本体
        token = auth_header[7:]

        # ── 2. 解码 JWT ────────────────────────────────────
        try:
            payload = jwt.decode(
                token,
                Config.JWT_SECRET_KEY,          # 签名密钥
                algorithms=['HS256'],           # 仅接受 HS256 算法
            )

            # ── 3. 检查过期时间 ───────────────────────────
            exp = datetime.fromtimestamp(payload['exp'], tz=timezone.utc)
            if datetime.now(timezone.utc) > exp:
                return jsonify({'code': 401, 'message': '令牌已过期'}), 401

            # ── 4. 注入当前用户到请求上下文 ─────────────────
            # flask.g 是请求级别的全局对象，生命周期 = 一次 HTTP 请求
            # 后续视图函数和 Service 层通过 g.current_user 获取用户身份
            g.current_user = {
                'user_id': payload['user_id'],
                'username': payload['username'],
                'role': payload['role'],
                'up_id': payload.get('up_id'),      # UP 角色才有的字段
            }

        except jwt.InvalidTokenError:
            # 捕获所有 JWT 相关异常: 签名错误 / 格式错误 / 已过期 等
            return jsonify({'code': 401, 'message': '无效的令牌'}), 401

        # ── 5. 认证通过，执行原视图函数 ────────────────────
        return f(*args, **kwargs)

    return wrapper


def require_permission(permission):
    """
    RBAC 权限鉴权装饰器 — 检查当前用户是否拥有指定权限

    参数:
        permission: 权限代码（如 'user:read', 'user:create', 'audit:read'）

    鉴权逻辑:
      1. ADMIN 角色 → 直接放行（超级管理员，无需查库）
      2. 其他角色 → 查 bilibili_mgmt 数据库验证权限链:
         users → user_roles → role_permissions → permissions
         三表 JOIN，条件匹配 user_id + permission_code

    注意:
      - 必须在 @require_auth 之后使用（依赖 g.current_user）
      - 权限码在 init_mgmt_db.sql 中预置了 6 个:
        user:read / user:create / user:update / user:delete / role:read / audit:read

    失败返回:
      403 - 权限不足
    """
    def decorator(f):
        @functools.wraps(f)
        def wrapper(*args, **kwargs):
            # ── 1. ADMIN 超级管理员直接放行 ──────────────────
            if g.current_user['role'] == 'ADMIN':
                return f(*args, **kwargs)

            # ── 2. 查询权限（三表 JOIN） ────────────────────
            # 注意: 这里延迟导入避免循环依赖（db.py 可能导入本模块）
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
                    # 只要查到了记录，说明用户拥有该权限
                    if cursor.fetchone():
                        return f(*args, **kwargs)
            finally:
                # 无论是否异常，确保连接归还连接池
                conn.close()

            # ── 3. 权限不足 ─────────────────────────────────
            return jsonify({'code': 403, 'message': '权限不足'}), 403

        return wrapper

    return decorator
