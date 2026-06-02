from dbutils.pooled_db import PooledDB
import pymysql

from config import Config


def _build_pool(db_name):
    cfg = Config()
    return PooledDB(
        creator=pymysql,
        mincached=cfg.POOL_MIN_CACHED,
        maxcached=cfg.POOL_MAX_CACHED,
        maxconnections=cfg.POOL_MAX_CONNECTIONS,
        host=cfg.DB_HOST,
        port=cfg.DB_PORT,
        user=cfg.DB_USER,
        password=cfg.DB_PASSWORD,
        database=db_name,
        charset=cfg.DB_CHARSET,
        cursorclass=pymysql.cursors.DictCursor,
    )


_mgmt_pool = None
_rt_pool = None
_offline_pool = None


def get_mgmt_db():
    global _mgmt_pool
    if _mgmt_pool is None:
        _mgmt_pool = _build_pool(Config().DB_MGMT)
    return _mgmt_pool.connection()


def get_rt_db():
    global _rt_pool
    if _rt_pool is None:
        _rt_pool = _build_pool(Config().DB_RT)
    return _rt_pool.connection()


def get_offline_db():
    global _offline_pool
    if _offline_pool is None:
        _offline_pool = _build_pool(Config().DB_OFFLINE)
    return _offline_pool.connection()
