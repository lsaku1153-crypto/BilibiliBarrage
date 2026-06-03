"""
认证服务层 — 密码哈希 / 用户验证 / JWT 生成与刷新 / 用户管理
===========================================================
本模块封装所有认证相关业务逻辑，供 auth 蓝图和 admin 蓝图调用。

核心功能:
  hash_password()      — bcrypt 哈希密码（注册 / 修改密码时调用）
  verify_password()    — bcrypt 验证密码（登录时调用）
  authenticate()       — 完整认证流程: 查库 → 验密 → 返回用户信息
  generate_tokens()    — 生成 Access + Refresh Token 对
  refresh_access_token() — 用 Refresh Token 换取新 Access Token
  create_user()        — 创建用户（含密码哈希 + 角色绑定 + 事务）
  get_user_info()      — 获取用户详细信息（用于 /me 端点）

安全设计:
  - 密码使用 bcrypt 哈希存储，每次哈希包含随机盐
  - JWT 使用 HS256 签名，密钥不泄露则无法伪造
  - Access Token 包含用户完整身份（避免每次请求查库）
  - Refresh Token 仅含 user_id，刷新时重新查库确保用户仍有效
  - CREATE USER 使用事务保证用户 + 角色原子性
"""

from datetime import datetime, timezone, timedelta

import bcrypt
import jwt

from config import Config
from db import get_mgmt_db


# ═══════════════════════════════════════════════════════════════
# 密码哈希
# ═══════════════════════════════════════════════════════════════

def hash_password(password: str) -> str:
    """
    bcrypt 哈希密码 — 自动生成随机盐

    参数:
        password: 明文密码

    返回:
        bcrypt 哈希字符串 ($2b$...格式，60字符)

    注意:
        bcrypt.gensalt() 默认 rounds=12（2^12 次迭代）
        每次调用生成不同的盐值，因此相同密码的两次 hash 结果不同
    """
    return bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt()).decode('utf-8')


def verify_password(password: str, hashed: str) -> bool:
    """
    bcrypt 验证密码 — 比对明文与哈希值

    参数:
        password: 用户输入的明文密码
        hashed:   数据库中存储的 bcrypt 哈希

    返回:
        True — 密码匹配
        False — 密码不匹配

    bcrypt 自动从哈希中提取盐值，无需单独传入
    """
    return bcrypt.checkpw(password.encode('utf-8'), hashed.encode('utf-8'))


# ═══════════════════════════════════════════════════════════════
# 用户认证
# ═══════════════════════════════════════════════════════════════

def authenticate(username: str, password: str):
    """
    用户认证 — 验证用户名密码并返回用户身份信息

    参数:
        username: 用户名
        password: 明文密码

    返回:
        成功: dict — {user_id, username, role, up_id}
        失败: None — 用户名不存在 / 密码错误 / 用户已禁用

    查询逻辑:
        users JOIN user_roles JOIN roles 三表联查
        过滤 is_active=1（禁用的用户无法登录）
        返回用户基本信息 + 角色名
    """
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

    # ── 用户不存在 或 密码不匹配 ────────────────────────────
    # 统一返回 None 而不区分原因，防止用户名枚举攻击
    if not user or not verify_password(password, user['password_hash']):
        return None

    # ── 返回用户身份信息（不含密码哈希） ────────────────────
    return {
        'user_id': user['id'],
        'username': user['username'],
        'role': user['role'],
        'up_id': user.get('up_id'),      # UP 角色才有值，其他角色为 None
    }


# ═══════════════════════════════════════════════════════════════
# JWT Token 管理
# ═══════════════════════════════════════════════════════════════

def generate_tokens(user: dict):
    """
    生成 Access Token + Refresh Token 对

    参数:
        user: authenticate() 返回的用户信息 dict

    返回:
        (access_token: str, refresh_token: str)

    Token 结构:
      Access Token (2h):
        { user_id, username, role, up_id, type:'access', iat, exp }
        — 包含完整用户信息，后端无需每次查库，前端可用于角色判断

      Refresh Token (7d):
        { user_id, type:'refresh', iat, exp }
        — 仅含 user_id，刷新时需重新查库验证用户仍有效

    签名: HS256 + JWT_SECRET_KEY
    """
    now = datetime.now(timezone.utc)

    # Access Token: 包含完整用户身份
    access_payload = {
        **user,                             # 展开 user_id/username/role/up_id
        'type': 'access',                  # 令牌类型标记
        'iat': now,                        # 签发时间 (Issued At)
        'exp': now + Config.JWT_ACCESS_TOKEN_EXPIRES,  # 过期时间: +2h
    }

    # Refresh Token: 仅含 user_id，更安全
    refresh_payload = {
        'user_id': user['user_id'],
        'type': 'refresh',                 # 令牌类型标记（防止混用）
        'iat': now,
        'exp': now + Config.JWT_REFRESH_TOKEN_EXPIRES,  # 过期时间: +7d
    }

    access_token = jwt.encode(access_payload, Config.JWT_SECRET_KEY, algorithm='HS256')
    refresh_token = jwt.encode(refresh_payload, Config.JWT_SECRET_KEY, algorithm='HS256')
    return access_token, refresh_token


def refresh_access_token(refresh_token: str):
    """
    用 Refresh Token 换取新的 Access Token

    参数:
        refresh_token: 客户端传入的 Refresh Token 字符串

    返回:
        成功: (new_access_token: str, None)
        失败: (None, error_message: str)

    验证步骤:
      1. 解码 JWT，检查签名
      2. 验证 type == 'refresh'（防止拿 Access Token 冒充 Refresh Token）
      3. 检查过期时间
      4. 重新查库确认用户仍存在且未被禁用
      5. 生成新的 Access Token（Refresh Token 本身不轮换）

    失败原因:
      - 令牌类型不是 refresh
      - 令牌已过期
      - 用户已被删除或禁用
    """
    try:
        # ── 1. 解码 JWT ────────────────────────────────────
        payload = jwt.decode(refresh_token, Config.JWT_SECRET_KEY, algorithms=['HS256'])

        # ── 2. 验证令牌类型 ─────────────────────────────────
        if payload.get('type') != 'refresh':
            return None, '无效的刷新令牌'

        # ── 3. 检查过期时间 ─────────────────────────────────
        exp = datetime.fromtimestamp(payload['exp'], tz=timezone.utc)
        if datetime.now(timezone.utc) > exp:
            return None, '刷新令牌已过期'

        # ── 4. 查库确认用户状态 ─────────────────────────────
        # 重要: 这里重新查库，确保用户未被禁用/删除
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

        # ── 5. 生成新 Access Token ──────────────────────────
        new_access, _ = generate_tokens({
            'user_id': user['id'],
            'username': user['username'],
            'role': user['role'],
            'up_id': user.get('up_id'),
        })
        return new_access, None

    except jwt.InvalidTokenError:
        # 捕获: 签名错误 / 格式错误 / 算法不匹配 等
        return None, '无效的刷新令牌'


# ═══════════════════════════════════════════════════════════════
# 用户管理
# ═══════════════════════════════════════════════════════════════

def create_user(username: str, password: str, role: str, up_id: int | None = None):
    """
    创建新用户 — 含密码哈希 + 角色绑定，使用事务保证原子性

    参数:
        username: 用户名（唯一）
        password: 明文密码（将用 bcrypt 哈希后存储）
        role:     角色名 (ADMIN / AUDITOR / UP / OPERATOR)
        up_id:    UP 主 ID（UP 角色建议绑定，其他角色可选）

    返回:
        成功: (user_id: int, None)
        失败: (None, error_message: str)

    事务步骤:
      1. 检查用户名是否已存在 → 冲突则回滚
      2. INSERT INTO users（密码 bcrypt 哈希）
      3. 查 roles 表获取 role_id → 角色不存在则回滚
      4. INSERT INTO user_roles（绑定用户-角色关系）
      5. COMMIT

    如果任一步骤失败，回滚所有已执行的 SQL
    """
    conn = get_mgmt_db()
    try:
        with conn.cursor() as cursor:
            # ── 1. 检查用户名唯一性 ──────────────────────────
            cursor.execute(
                'SELECT id FROM users WHERE username = %s', (username,)
            )
            if cursor.fetchone():
                return None, '用户名已存在'

            # ── 2. 插入用户（密码 bcrypt 哈希存储） ──────────
            password_hash = hash_password(password)
            cursor.execute(
                """INSERT INTO users (username, password_hash, up_id)
                   VALUES (%s, %s, %s)""",
                (username, password_hash, up_id),
            )
            user_id = cursor.lastrowid      # 获取自增 ID

            # ── 3. 查询角色 ID ──────────────────────────────
            cursor.execute(
                'SELECT id FROM roles WHERE name = %s', (role,)
            )
            role_row = cursor.fetchone()
            if not role_row:
                # 角色不存在 → 回滚整个事务
                conn.rollback()
                return None, f'角色不存在: {role}'

            # ── 4. 绑定用户-角色关系 ─────────────────────────
            cursor.execute(
                'INSERT INTO user_roles (user_id, role_id) VALUES (%s, %s)',
                (user_id, role_row['id']),
            )

            # ── 5. 提交事务 ─────────────────────────────────
            conn.commit()
            return user_id, None

    except Exception as e:
        # 未预期异常 → 回滚并向上抛出
        conn.rollback()
        raise e
    finally:
        conn.close()


def get_user_info(user_id: int):
    """
    获取用户详细信息 — 用于 /me 端点

    参数:
        user_id: 用户 ID

    返回:
        成功: dict — {id, username, up_id, created_at, is_active, role}
        失败: None — 用户不存在

    查询逻辑: users JOIN user_roles JOIN roles，通过 user_id 精确匹配
    """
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
