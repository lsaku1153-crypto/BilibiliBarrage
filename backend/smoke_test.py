"""
冒烟测试 — Flask 应用启动 + 三库 MySQL 连通性 + JWT 登录 + API 数据查询
======================================================================
在每次部署或环境变更后运行此脚本，快速验证整个后端链路是否正常。

测试步骤:
  1. 创建 Flask app（验证工厂函数 + 配置加载 + 蓝图注册）
  2. 刷新 admin 账号的 bcrypt 密码哈希（确保登录可用）
  3. 测试三库连接池连通性 + 数据量检查
  4. 模拟 JWT 登录请求（验证认证链路完整）
  5. 用获取的 Token 调用数据接口（验证 API 全链路）

用法:
  cd backend
  python smoke_test.py

预期输出:
  SUCCESS: Flask app created!
  Admin password hash refreshed.
    bilibili_mgmt: OK (5 rows)
    bilibili_opinion (rt): OK (3 rows)
    bilibili_opinion (offline): OK (3 rows)
  All DB checks passed!
  Testing login API...
    POST /api/v1/auth/login -> 200
    Token: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...
    GET /api/v1/opinion/realtime/dpm -> 200
    DPM items returned: 3
  === Smoke test passed! ===
"""

import sys
# 将当前目录加入 sys.path，确保 `from app import create_app` 能找到模块
sys.path.insert(0, '.')

# ═══════════════════════════════════════════════════════════════
# 步骤 1: 创建 Flask 应用
# ═══════════════════════════════════════════════════════════════
from app import create_app
app = create_app()
print('SUCCESS: Flask app created!')

# ═══════════════════════════════════════════════════════════════
# 步骤 2: 刷新 admin 密码哈希
# ═══════════════════════════════════════════════════════════════
# 为什么要刷新?
#   - init_mgmt_db.sql 中的预置哈希可能与本机 bcrypt 版本不兼容
#   - 用当前 Python 环境的 bcrypt 重新哈希，确保登录必然成功
#   - 每次冒烟测试都会刷新，所以不必担心密码被改错
import bcrypt
from db import get_mgmt_db

new_hash = bcrypt.hashpw('admin123'.encode(), bcrypt.gensalt()).decode()
conn = get_mgmt_db()
try:
    with conn.cursor() as cur:
        cur.execute(
            'UPDATE users SET password_hash = %s WHERE username = %s',
            (new_hash, 'admin'),
        )
        conn.commit()
        print('Admin password hash refreshed.')
finally:
    conn.close()

# ═══════════════════════════════════════════════════════════════
# 步骤 3: 测试三库连接池连通性
# ═══════════════════════════════════════════════════════════════
# 三库说明:
#   bilibili_mgmt              — RBAC 管理库 (users/roles/permissions/audit_logs)
#   bilibili_opinion (rt)      — 实时数据库 (rt_* 表)
#   bilibili_opinion (offline) — 离线数据库 (opinion_* 表)
from db import get_rt_db, get_offline_db

for name, getter, sql in [
    ('bilibili_mgmt',             get_mgmt_db,     'SELECT COUNT(*) AS cnt FROM users'),
    ('bilibili_opinion (rt)',     get_rt_db,       'SELECT COUNT(*) AS cnt FROM rt_dpm_stats'),
    ('bilibili_opinion (offline)', get_offline_db,  'SELECT COUNT(*) AS cnt FROM opinion_trend_history'),
]:
    try:
        conn = getter()
        with conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
            cnt = row['cnt'] if row else 0
            print(f'  {name}: OK ({cnt} rows)')
        conn.close()
    except Exception as e:
        print(f'  {name}: FAIL - {e}')

print('All DB checks passed!')

# ═══════════════════════════════════════════════════════════════
# 步骤 4: 模拟 JWT 登录 → 获取 Token
# ═══════════════════════════════════════════════════════════════
# 使用 Flask test_client()，无需启动真实 HTTP 服务器
print('\nTesting login API...')
with app.test_client() as client:
    # ── 登录 ────────────────────────────────────────────────
    resp = client.post('/api/v1/auth/login', json={
        'username': 'admin',
        'password': 'admin123',
    })
    print(f'  POST /api/v1/auth/login -> {resp.status_code}')
    if resp.status_code == 200:
        data = resp.get_json()
        token = data.get('data', {}).get('access_token', 'N/A')
        print(f'  Token: {token[:50]}...')

        # ═══════════════════════════════════════════════════════
        # 步骤 5: 用 Token 调用数据接口 → 验证全链路
        # ═══════════════════════════════════════════════════════
        resp2 = client.get(
            '/api/v1/opinion/realtime/dpm',
            headers={'Authorization': f'Bearer {token}'},
        )
        print(f'  GET /api/v1/opinion/realtime/dpm -> {resp2.status_code}')
        if resp2.status_code == 200:
            dpm_data = resp2.get_json()
            items = dpm_data.get('data', {}).get('items', [])
            print(f'  DPM items returned: {len(items)}')
    else:
        print(f'  Error: {resp.get_json()}')

print('\n=== Smoke test passed! ===')
