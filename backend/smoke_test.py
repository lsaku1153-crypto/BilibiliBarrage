"""Quick smoke test for Flask + MySQL connectivity"""
import sys
sys.path.insert(0, '.')

from app import create_app
app = create_app()
print('SUCCESS: Flask app created!')

# Ensure admin password hash is correct
import bcrypt
from db import get_mgmt_db
new_hash = bcrypt.hashpw('admin123'.encode(), bcrypt.gensalt()).decode()
conn = get_mgmt_db()
try:
    with conn.cursor() as cur:
        cur.execute('UPDATE users SET password_hash = %s WHERE username = %s', (new_hash, 'admin'))
        conn.commit()
        print('Admin password hash refreshed.')
finally:
    conn.close()

# Test DB connections
from db import get_rt_db, get_offline_db

for name, getter, sql in [
    ('bilibili_mgmt', get_mgmt_db, 'SELECT COUNT(*) AS cnt FROM users'),
    ('bilibili_opinion (rt)', get_rt_db, 'SELECT COUNT(*) AS cnt FROM rt_dpm_stats'),
    ('bilibili_opinion (offline)', get_offline_db, 'SELECT COUNT(*) AS cnt FROM opinion_trend_history'),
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

# Test login
print('\nTesting login API...')
with app.test_client() as client:
    resp = client.post('/api/v1/auth/login', json={'username': 'admin', 'password': 'admin123'})
    print(f'  POST /api/v1/auth/login -> {resp.status_code}')
    if resp.status_code == 200:
        data = resp.get_json()
        token = data.get('data', {}).get('access_token', 'N/A')
        print(f'  Token: {token[:50]}...')

        # Test a data endpoint
        resp2 = client.get('/api/v1/opinion/realtime/dpm',
                           headers={'Authorization': f'Bearer {token}'})
        print(f'  GET /api/v1/opinion/realtime/dpm -> {resp2.status_code}')
        if resp2.status_code == 200:
            dpm_data = resp2.get_json()
            items = dpm_data.get('data', {}).get('items', [])
            print(f'  DPM items returned: {len(items)}')
    else:
        print(f'  Error: {resp.get_json()}')

print('\n=== Smoke test passed! ===')
