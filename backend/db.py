"""
数据库连接池模块 — 基于 DBUtils + PyMySQL
===========================================
本模块管理三个 MySQL 数据库的连接池，使用 DBUtils.PooledDB 实现连接复用。

三个数据库:
  1. bilibili_mgmt   — 管理库：用户/角色/权限/审计日志（模块4.3独占，读写）
  2. bilibili_opinion — 实时+离线数据（队友模块写入，模块4.3只读）

设计要点:
  - 每个库一个独立的 PooledDB 连接池（单例模式，惰性初始化）
  - 使用 PyMySQL DictCursor，查询结果以字典返回（便于 JSON 序列化）
  - 连接用完必须关闭归还池中（调用方负责 conn.close()）

使用:
  from db import get_mgmt_db, get_rt_db, get_offline_db
  conn = get_rt_db()
  try:
      with conn.cursor() as cur:
          cur.execute('SELECT ...')
  finally:
      conn.close()
"""

from dbutils.pooled_db import PooledDB    # DBUtils 连接池
import pymysql                            # MySQL 驱动（纯 Python 实现）

from config import Config


def _build_pool(db_name):
    """
    构建单个数据库的连接池

    参数:
        db_name: 数据库名称（如 'bilibili_mgmt'）

    返回:
        PooledDB 实例，配置了最小/最大连接数和 MySQL 连接参数

    连接池工作原理:
      - mincached: 空闲时保持的最小连接数，避免冷启动延迟
      - maxcached: 空闲连接上限，超出后关闭多余连接
      - maxconnections: 硬上限，超过后阻塞等待或报错
      - cursorclass=DictCursor: 查询结果返回 list[dict]，而非 tuple
    """
    cfg = Config()
    return PooledDB(
        creator=pymysql,                    # 连接创建工厂
        mincached=cfg.POOL_MIN_CACHED,      # 最小空闲连接: 2
        maxcached=cfg.POOL_MAX_CACHED,      # 最大空闲连接: 10
        maxconnections=cfg.POOL_MAX_CONNECTIONS,  # 最大总连接: 20
        host=cfg.DB_HOST,                   # MySQL 主机地址
        port=cfg.DB_PORT,                   # MySQL 端口
        user=cfg.DB_USER,                   # 数据库用户名
        password=cfg.DB_PASSWORD,           # 数据库密码
        database=db_name,                   # 目标数据库
        charset=cfg.DB_CHARSET,             # 字符集: utf8mb4
        cursorclass=pymysql.cursors.DictCursor,  # 返回字典格式结果
    )


# ── 连接池单例（模块级变量，惰性初始化） ──────────────────────
# 使用 None 标记未初始化状态，首次调用 get_*_db() 时创建
# global 声明确保跨模块共享同一个池实例

_mgmt_pool = None       # 管理库连接池 (bilibili_mgmt)
_rt_pool = None          # 实时库连接池 (bilibili_opinion → rt_* 表)
_offline_pool = None     # 离线库连接池 (bilibili_opinion → opinion_* 表)


def get_mgmt_db():
    """
    获取管理库连接（bilibili_mgmt）

    用途: 用户认证 / RBAC 鉴权 / 审计日志写入
    调用方: auth_service.py, decorators.py, admin 蓝图
    """
    global _mgmt_pool
    if _mgmt_pool is None:
        _mgmt_pool = _build_pool(Config().DB_MGMT)
    return _mgmt_pool.connection()


def get_rt_db():
    """
    获取实时数据库连接（bilibili_opinion 的 rt_* 表）

    用途: 查询实时情感分布、DPM、热词、报警、UP指数、水军嫌疑
    对应表: rt_dpm_stats, rt_sentiment_dist, rt_hotwords,
            rt_alarm_events, rt_up_sentiment_index, rt_water_army_suspect
    调用方: opinion_service.py → 所有 query_* 实时方法
    """
    global _rt_pool
    if _rt_pool is None:
        _rt_pool = _build_pool(Config().DB_RT)
    return _rt_pool.connection()


def get_offline_db():
    """
    获取离线数据库连接（bilibili_opinion 的 opinion_* 表）

    用途: 查询离线趋势、健康度、词云、弹幕评论联动、流失风险、分区排行、用户画像、推荐
    对应表: opinion_trend_history, up_health_daily, wordcloud_daily,
            danmaku_engagement_link, up_churn_risk, partition_ranking_daily,
            offline_opinion_recommendation, hybrid_opinion_recommend, user_activity_profile
    调用方: opinion_service.py → 所有 query_* 离线/推荐方法
    """
    global _offline_pool
    if _offline_pool is None:
        _offline_pool = _build_pool(Config().DB_OFFLINE)
    return _offline_pool.connection()
