from flask import Blueprint, request, jsonify, g

from decorators import require_auth, require_permission
from services.auth_service import create_user
from db import get_mgmt_db

admin_bp = Blueprint('admin', __name__)


@admin_bp.route('/users', methods=['GET'])
@require_auth
@require_permission('user:read')
def list_users():
    page = request.args.get('page', 1, type=int)
    page_size = min(request.args.get('page_size', 20, type=int), 100)

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute('SELECT COUNT(*) AS total FROM users')
            total = cursor.fetchone()['total']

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
    data = request.get_json(silent=True) or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    role = data.get('role', 'UP')
    up_id = data.get('up_id')

    if not username or not password:
        return jsonify({'code': 400, 'message': '用户名和密码不能为空'}), 400

    allowed_roles = {'ADMIN', 'AUDITOR', 'UP', 'OPERATOR'}
    if role not in allowed_roles:
        return jsonify({'code': 400, 'message': f'无效角色, 允许: {allowed_roles}'}), 400

    user_id, error = create_user(username, password, role, up_id)
    if error:
        return jsonify({'code': 409, 'message': error}), 409

    return jsonify({'code': 201, 'message': '创建成功', 'data': {'user_id': user_id}}), 201


@admin_bp.route('/users/<int:user_id>/status', methods=['PUT'])
@require_auth
@require_permission('user:update')
def toggle_user_status(user_id):
    data = request.get_json(silent=True) or {}
    is_active = data.get('is_active', True)

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                'UPDATE users SET is_active = %s WHERE id = %s',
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
    if user_id == g.current_user['user_id']:
        return jsonify({'code': 400, 'message': '不能删除自己'}), 400

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute('DELETE FROM user_roles WHERE user_id = %s', (user_id,))
            cursor.execute('DELETE FROM users WHERE id = %s', (user_id,))
            if cursor.rowcount == 0:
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
    page = request.args.get('page', 1, type=int)
    page_size = min(request.args.get('page_size', 20, type=int), 100)

    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute('SELECT COUNT(*) AS total FROM audit_logs')
            total = cursor.fetchone()['total']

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
