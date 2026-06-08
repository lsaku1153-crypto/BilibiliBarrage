#!/usr/bin/env python3
"""
清理实时数据采集模块的 MySQL 表数据

原理: 对 bilibili_opinion 数据库的表执行 TRUNCATE, 清空数据但保留表结构。

用法:
  python cleanup_mysql.py [--host 192.168.88.134] [--port 3306] [--user root] [--password 123456]
                          [--database bilibili_opinion] [--scope realtime|offline|all] [--dry-run]
"""

import argparse
import sys

try:
    import pymysql
except ImportError:
    print("[ERROR] pymysql not installed. Run: pip install pymysql")
    sys.exit(1)

# 6张实时表 (模块4.1写入 → Spark Streaming消费)
RT_TABLES = [
    "rt_dpm_stats",
    "rt_sentiment_dist",
    "rt_hotwords",
    "rt_alarm_events",
    "rt_up_sentiment_index",
    "rt_water_army_suspect",
]

# 9张离线表 (模块4.2写入 → Spark离线分析)
OFFLINE_TABLES = [
    "opinion_trend_history",
    "up_health_daily",
    "wordcloud_daily",
    "danmaku_engagement_link",
    "up_churn_risk",
    "partition_ranking_daily",
    "offline_opinion_recommendation",
    "hybrid_opinion_recommend",
    "user_activity_profile",
]

# 管理库表 (模块4.3独占 — 谨慎清理, 会删除用户/角色/权限/审计日志)
MGMT_TABLES = [
    "audit_logs",
    "user_roles",
    "role_permissions",
    "users",
    "roles",
    "permissions",
]


def get_connection(host: str, port: int, user: str, password: str, database: str):
    return pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        charset="utf8mb4",
    )


def get_table_list(scope: str) -> list[str]:
    if scope == "realtime":
        return RT_TABLES
    elif scope == "offline":
        return OFFLINE_TABLES
    elif scope == "mgmt":
        return MGMT_TABLES
    else:  # all
        return RT_TABLES + OFFLINE_TABLES


def get_row_count(cursor, table: str) -> int:
    cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
    return cursor.fetchone()[0]


def cleanup(host: str, port: int, user: str, password: str,
            database: str, scope: str, dry_run: bool, use_delete: bool):
    print(f"[INFO] MySQL: {host}:{port}/{database}")
    print(f"[INFO] Scope: {scope}")
    print(f"[INFO] Mode: {'DRY RUN' if dry_run else 'LIVE'}")
    print(f"[INFO] Method: {'DELETE FROM' if use_delete else 'TRUNCATE TABLE'}")
    print()

    conn = get_connection(host, port, user, password, database)
    cursor = conn.cursor()
    tables = get_table_list(scope)

    # Step 1: 检查当前行数
    print("[STEP 1] Current row counts:")
    total_before = 0
    for t in tables:
        count = get_row_count(cursor, t)
        total_before += count
        print(f"  {t:40s}  {count:>8d} rows")
    print(f"  {'─' * 50}")
    print(f"  {'TOTAL':40s}  {total_before:>8d} rows")
    print()

    if total_before == 0:
        print("No data to clean. Exiting.")
        cursor.close()
        conn.close()
        return

    # Step 2: 清空
    if use_delete:
        print(f"[STEP 2] DELETE FROM {len(tables)} tables...")
        sql_template = "DELETE FROM `{}`"
        reset_sql = "ALTER TABLE `{}` AUTO_INCREMENT = 1"
    else:
        print(f"[STEP 2] TRUNCATE {len(tables)} tables...")
        sql_template = "TRUNCATE TABLE `{}`"

    for t in tables:
        sql = sql_template.format(t)
        print(f"  {sql}")
        if not dry_run:
            try:
                cursor.execute(sql)
                if use_delete:
                    cursor.execute(reset_sql.format(t))
            except pymysql.err.IntegrityError as e:
                print(f"    [WARN] FK constraint: {e}")
                print(f"    [INFO] Attempting DELETE instead...")
                cursor.execute(f"DELETE FROM `{t}`")
                cursor.execute(f"ALTER TABLE `{t}` AUTO_INCREMENT = 1")
            except Exception as e:
                print(f"    [ERROR] {e}")

    if not dry_run:
        conn.commit()
        print("[STEP 2] Done.")
    else:
        print("[STEP 2] DRY RUN — skipped")

    # Step 3: 验证
    print()
    print("[STEP 3] Row counts after cleanup:")
    total_after = 0
    for t in tables:
        count = get_row_count(cursor, t)
        total_after += count
        status = "OK" if count == 0 else "NON-ZERO"
        print(f"  {t:40s}  {count:>8d} rows  [{status}]")
    print(f"  {'─' * 50}")
    print(f"  {'TOTAL':40s}  {total_after:>8d} rows")
    print()

    if total_after == 0:
        print("Cleanup complete — all tables empty.")
    else:
        print(f"Cleanup done but {total_after} rows remain (check FK constraints).")

    cursor.close()
    conn.close()


def main():
    parser = argparse.ArgumentParser(description="清理 bilibili_opinion 数据库表数据")
    parser.add_argument("--host", default="127.0.0.1",
                        help="MySQL 地址 (默认: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=3306,
                        help="MySQL 端口 (默认: 3306)")
    parser.add_argument("--user", default="root",
                        help="MySQL 用户 (默认: root)")
    parser.add_argument("--password", default="123456",
                        help="MySQL 密码")
    parser.add_argument("--database", default="bilibili_opinion",
                        help="目标数据库 (默认: bilibili_opinion)")
    parser.add_argument("--scope", choices=["realtime", "offline", "all", "mgmt"],
                        default="all",
                        help="清理范围: realtime=6张实时表, offline=9张离线表, "
                             "all=全部15张, mgmt=管理库表(谨慎)")
    parser.add_argument("--dry-run", action="store_true",
                        help="只打印操作, 不实际执行")
    parser.add_argument("--use-delete", action="store_true",
                        help="使用 DELETE 而非 TRUNCATE (保留 AUTO_INCREMENT, 更慢)")
    args = parser.parse_args()

    if args.scope == "mgmt":
        args.database = "bilibili_mgmt"
        print("[WARN] mgmt scope targets 'bilibili_mgmt' — RBAC users/roles/permissions/audit_logs")
        print("[WARN] This will delete ALL admin accounts and permissions.")
        resp = input("Type 'YES' to confirm: ")
        if resp != "YES":
            print("Aborted.")
            return

    cleanup(args.host, args.port, args.user, args.password,
            args.database, args.scope, args.dry_run, args.use_delete)


if __name__ == "__main__":
    main()
