import os
from datetime import timedelta


class Config:
    SECRET_KEY = os.getenv('SECRET_KEY', 'change-me-in-production')
    JWT_SECRET_KEY = os.getenv('JWT_SECRET_KEY', 'jwt-secret-change-me')
    JWT_ACCESS_TOKEN_EXPIRES = timedelta(hours=2)
    JWT_REFRESH_TOKEN_EXPIRES = timedelta(days=7)

    CORS_ORIGINS = os.getenv('CORS_ORIGINS', 'http://localhost:5173').split(',')

    CSP = {
        'default-src': ["'self'"],
        'script-src': ["'self'", "'unsafe-inline'"],
        'style-src': ["'self'", "'unsafe-inline'"],
    }

    # MySQL (主库 — 写操作)
    DB_HOST = os.getenv('DB_HOST', 'localhost')
    DB_PORT = int(os.getenv('DB_PORT', '3306'))
    DB_USER = os.getenv('DB_USER', 'root')
    DB_PASSWORD = os.getenv('DB_PASSWORD', 'asd1596929920')
    DB_CHARSET = 'utf8mb4'

    # 三个数据库（默认指向同一实例, 可通过环境变量拆分）
    DB_RT = os.getenv('DB_RT', 'bilibili_opinion')
    DB_OFFLINE = os.getenv('DB_OFFLINE', 'bilibili_opinion')
    DB_MGMT = os.getenv('DB_MGMT', 'bilibili_mgmt')

    # 连接池配置
    POOL_MIN_CACHED = 2
    POOL_MAX_CACHED = 10
    POOL_MAX_CONNECTIONS = 20

    # 限流
    RATELIMIT_STORAGE_URL = 'memory://'
    RATELIMIT_DEFAULT = '200 per minute'

    # 高频接口短缓存（秒）
    CACHE_TTL_SHORT = 2


class DevelopmentConfig(Config):
    DEBUG = True


class ProductionConfig(Config):
    DEBUG = False


config_map = {
    'development': DevelopmentConfig,
    'production': ProductionConfig,
}
