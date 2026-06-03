"""
管理后台蓝图 — 用户管理 / 角色查询 / 审计日志
=============================================
端点 (全部需要 JWT + RBAC 权限):
  GET    /users              — 用户列表（分页）               [user:read]
  POST   /users              — 创建用户                       [user:create]
  PUT    /users/<id>/status  — 启用/禁用用户                 [user:update]
  DELETE /users/<id>         — 删除用户（含角色关联）         [user:delete]
  GET    /roles              — 角色列表（含权限汇总）         [role:read]
  GET    /audit-logs         — 审计日志（分页）               [audit:read]

权限层级:
  ADMIN    — 全部权限（decorator 中直接放行，不查库）
  AUDITOR  — user:read + role:read + audit:read（全局查看）
  OPERATOR — user:read（旗下 UP 主）
  UP       — 无管理权限（仅访问自身数据接口）

安全约束:
  - 不能删除自己
  - 角色名白名单校验（防越权创建 ADMIN 账号）
  - 分页 page_size 上限 100（防大查询拖垮数据库）
"""

from flask import Blueprint, request, jsonify, g

from decorators import require_auth, require_permission
from services.auth_service import create_user
from db import get_mgmt_db

# ── 创建蓝图 ───────────────────────────────────────────────────
admin_bp = Blueprint('admin', __name__)


@admin_bp.route('/users', methods=['GET'])
@require_auth
@require_permission('user:read')
def list_users():
    """
    用户列表 — 分页查询，关联角色名

    Query 参数:
      ?page=1        页码（默认 1）
      ?page_size=20  每页条数（默认 20，上限 100）

    返回:
      {
        "code": 200,
        "data": {
          "items": [{id, username, up_id, is_active, created_at, role}, ...],
          "total": 5, "page": 1, "page_size": 20
        }
      }

    SQL 逻辑:
      users JOIN user_roles JOIN roles 三表联查
      按创建时间倒序，让最新用户排在最前
    """
    page = request.args.get('page', 1, type=int)
    page_size = min(request.args.get('page_size', 20, type=int), 100)

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            # ── 先查总数（用于前端分页器） ─────────────────
            cursor.execute('SELECT COUNT(*) AS total FROM users')
            total = cursor.fetchone()['total']

            # ── 查用户列表 + 角色 ──────────────────────────
            # 每条用户记录关联一条角色（目前是单角色设计）
            cursor.execute(
                """SELECT u.id, u.username, u.up_id, u.is_active, u.created_at,
                          r.name AS role
                   FROM users u
                   JOIN user_roles ur ON u.id = ur.user_id
                   JOIN roles r ON ur.role_id = r.id
                   ORDER BY u.id DESC
                   LIMIT %s OFFSET %s""",
                (page_size, (page - 1) * page_size),
            )
            users = cursor.fetchall()
    finally:
        # 确保连接归还池中，即便发生异常
        conn.close()

    return jsonify({
        'code': 200,
        'data': {
            'items': users,
            'total': total,
            'page': page,
            'page_size': page_size,
        },
    })


@admin_bp.route('/users', methods=['POST'])
@require_auth
@require_permission('user:create')
def add_user():
    """
    创建新用户 — 指定用户名、密码、角色、可选 UP ID

    请求体 (JSON):
      {
        "username": "new_up",
        "password": "pass123",
        "role": "UP",         // ADMIN | AUDITOR | UP | OPERATOR
        "up_id": 100          // 可选，UP 角色建议绑定
      }

    成功: 201 — { "code": 201, "message": "创建成功", "data": { "user_id": 3 } }

    错误:
      400 — 参数缺失 / 角色无效
      409 — 用户名已存在

    安全: 角色名白名单校验，防止通过 API 创建未授权 ADMIN
    """
    data = request.get_json(silent=True) or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    role = data.get('role', 'UP')
    up_id = data.get('up_id')

    # 参数校验
    if not username or not password:
        return jsonify({'code': 400, 'message': '用户名和密码不能为空'}), 400

    # 角色白名单（防止注入非法角色）
    allowed_roles = {'ADMIN', 'AUDITOR', 'UP', 'OPERATOR'}
    if role not in allowed_roles:
        return jsonify({'code': 400, 'message': f'无效角色, 允许: {allowed_roles}'}), 400

    # 调用服务层创建用户（含 bcrypt 哈希 + 角色绑定 + 事务）
    user_id, error = create_user(username, password, role, up_id)
    if error:
        return jsonify({'code': 409, 'message': error}), 409

    return jsonify({'code': 201, 'message': '创建成功', 'data': {'user_id': user_id}}), 201


@admin_bp.route('/users/<int:user_id>/status', methods=['PUT'])
@require_auth
@require_permission('user:update')
def toggle_user_status(user_id):
    """
    启用/禁用用户 — 软开关，不删除数据

    请求体 (JSON):
      { "is_active": false }    // false=禁用, true=启用

    成功: { "code": 200, "message": "状态更新成功" }
    失败: 404 — 用户不存在

    注意: 禁用的用户无法登录（authenticate 中过滤 is_active=1）
    """
    data = request.get_json(silent=True) or {}
    is_active = data.get('is_active', True)

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                'UPDATE users SET is_active = %s WHERE id = %s',
                # MySQL BOOLEAN 用 0/1 存储
                (1 if is_active else 0, user_id),
            )
            if cursor.rowcount == 0:
                return jsonify({'code': 404, 'message': '用户不存在'}), 404
            conn.commit()
    finally:
        conn.close()

    return jsonify({'code': 200, 'message': '状态更新成功'})


@admin_bp.route('/users/<int:user_id>', methods=['DELETE'])
@require_auth
@require_permission('user:delete')
def delete_user(user_id):
    """
    删除用户 — 级联删除角色关联

    安全限制:
      1. 不能删除自己（防止误操作锁死）
      2. 先删 user_roles 再删 users，保持外键完整性

    成功: { "code": 200, "message": "删除成功" }
    失败: 400 — 不能删除自己
          404 — 用户不存在
    """
    # 防止自删除
    if user_id == g.current_user['user_id']:
        return jsonify({'code': 400, 'message': '不能删除自己'}), 400

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            # 先删角色关联（外键约束要求）
            cursor.execute('DELETE FROM user_roles WHERE user_id = %s', (user_id,))
            # 再删用户本体
            cursor.execute('DELETE FROM users WHERE id = %s', (user_id,))
            if cursor.rowcount == 0:
                # 用户不存在 → 回滚前面 DELETE user_roles 的操作
                conn.rollback()
                return jsonify({'code': 404, 'message': '用户不存在'}), 404
            conn.commit()
    finally:
        conn.close()

    return jsonify({'code': 200, 'message': '删除成功'})


@admin_bp.route('/roles', methods=['GET'])
@require_auth
@require_permission('role:read')
def list_roles():
    """
    角色列表 — 含每个角色的权限汇总

    返回:
      {
        "code": 200,
        "data": [
          {
            "id": 1, "name": "ADMIN",
            "description": "全局管理",
            "permissions": "user:read,user:create,..."   // GROUP_CONCAT 聚合
          }, ...
        ]
      }

    SQL 逻辑:
      roles LEFT JOIN role_permissions LEFT JOIN permissions
      GROUP_CONCAT(p.code) 将多个权限码拼接为逗号分隔字符串
    """
    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """SELECT r.id, r.name, r.description,
                          GROUP_CONCAT(p.code) AS permissions
                   FROM roles r
                   LEFT JOIN role_permissions rp ON r.id = rp.role_id
                   LEFT JOIN permissions p ON rp.permission_id = p.id
                   GROUP BY r.id, r.name, r.description"""
            )
            roles = cursor.fetchall()
    finally:
        conn.close()

    return jsonify({'code': 200, 'data': roles})


@admin_bp.route('/audit-logs', methods=['GET'])
@require_auth
@require_permission('audit:read')
def list_audit_logs():
    """
    审计日志列表 — 分页查询

    Query 参数:
      ?page=1        页码
      ?page_size=20  每页条数（上限 100）

    返回:
      {
        "code": 200,
        "data": {
          "items": [{id, user_id, action, target, detail, ip_address, created_at}, ...],
          "total": 42, "page": 1, "page_size": 20
        }
      }

    日志字段说明:
      - action:  操作类型 (LOGIN / CREATE_USER / DELETE_USER / ...)
      - target:  操作目标 (users / roles / ...)
      - detail:  操作详情 JSON
      - ip_address: 操作来源 IP
    """
    page = request.args.get('page', 1, type=int)
    page_size = min(request.args.get('page_size', 20, type=int), 100)

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            # 总数
            cursor.execute('SELECT COUNT(*) AS total FROM audit_logs')
            total = cursor.fetchone()['total']

            # 分页查
            cursor.execute(
                """SELECT id, user_id, action, target, detail, ip_address, created_at
                   FROM audit_logs
                   ORDER BY id DESC
                   LIMIT %s OFFSET %s""",
                (page_size, (page - 1) * page_size),
            )
            logs = cursor.fetchall()
    finally:
        conn.close()

    return jsonify({
        'code': 200,
        'data': {
            'items': logs,
            'total': total,
            'page': page,
            'page_size': page_size,
        },
    })
