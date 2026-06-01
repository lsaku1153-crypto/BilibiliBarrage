from datetime import datetime, timezone, timedelta

import bcrypt
import jwt

from config import Config
from db import get_mgmt_db


def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt()).decode('utf-8')


def verify_password(password: str, hashed: str) -> bool:
    return bcrypt.checkpw(password.encode('utf-8'), hashed.encode('utf-8'))


def authenticate(username: str, password: str):
    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """SELECT u.id, u.username, u.password_hash, u.up_id, r.name AS role
                   FROM users u
                   JOIN user_roles ur ON u.id = ur.user_id
                   JOIN roles r ON ur.role_id = r.id
                   WHERE u.username = %s AND u.is_active = 1""",
                (username,),
            )
            user = cursor.fetchone()
    finally:
        conn.close()

    if not user or not verify_password(password, user['password_hash']):
        return None

    return {
        'user_id': user['id'],
        'username': user['username'],
        'role': user['role'],
        'up_id': user.get('up_id'),
    }


def generate_tokens(user: dict):
    now = datetime.now(timezone.utc)
    access_payload = {
        **user,
        'type': 'access',
        'iat': now,
        'exp': now + Config.JWT_ACCESS_TOKEN_EXPIRES,
    }
    refresh_payload = {
        'user_id': user['user_id'],
        'type': 'refresh',
        'iat': now,
        'exp': now + Config.JWT_REFRESH_TOKEN_EXPIRES,
    }
    access_token = jwt.encode(access_payload, Config.JWT_SECRET_KEY, algorithm='HS256')
    refresh_token = jwt.encode(refresh_payload, Config.JWT_SECRET_KEY, algorithm='HS256')
    return access_token, refresh_token


def refresh_access_token(refresh_token: str):
    try:
        payload = jwt.decode(refresh_token, Config.JWT_SECRET_KEY, algorithms=['HS256'])
        if payload.get('type') != 'refresh':
            return None, '无效的刷新令牌'

        exp = datetime.fromtimestamp(payload['exp'], tz=timezone.utc)
        if datetime.now(timezone.utc) > exp:
            return None, '刷新令牌已过期'

        conn = get_mgmt_db()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """SELECT u.id, u.username, u.up_id, r.name AS role
                       FROM users u
                       JOIN user_roles ur ON u.id = ur.user_id
                       JOIN roles r ON ur.role_id = r.id
                       WHERE u.id = %s AND u.is_active = 1""",
                    (payload['user_id'],),
                )
                user = cursor.fetchone()
        finally:
            conn.close()

        if not user:
            return None, '用户不存在或已禁用'

        new_access, _ = generate_tokens({
            'user_id': user['id'],
            'username': user['username'],
            'role': user['role'],
            'up_id': user.get('up_id'),
        })
        return new_access, None
    except jwt.InvalidTokenError:
        return None, '无效的刷新令牌'


def create_user(username: str, password: str, role: str, up_id: int | None = None):
    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                'SELECT id FROM users WHERE username = %s', (username,)
            )
            if cursor.fetchone():
                return None, '用户名已存在'

            password_hash = hash_password(password)
            cursor.execute(
                """INSERT INTO users (username, password_hash, up_id)
                   VALUES (%s, %s, %s)""",
                (username, password_hash, up_id),
            )
            user_id = cursor.lastrowid

            cursor.execute(
                'SELECT id FROM roles WHERE name = %s', (role,)
            )
            role_row = cursor.fetchone()
            if not role_row:
                conn.rollback()
                return None, f'角色不存在: {role}'

            cursor.execute(
                'INSERT INTO user_roles (user_id, role_id) VALUES (%s, %s)',
                (user_id, role_row['id']),
            )
            conn.commit()
            return user_id, None
    except Exception as e:
        conn.rollback()
        raise e
    finally:
        conn.close()


def get_user_info(user_id: int):
    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """SELECT u.id, u.username, u.up_id, u.created_at, u.is_active,
                          r.name AS role
                   FROM users u
                   JOIN user_roles ur ON u.id = ur.user_id
                   JOIN roles r ON ur.role_id = r.id
                   WHERE u.id = %s""",
                (user_id,),
            )
            return cursor.fetchone()
    finally:
        conn.close()
