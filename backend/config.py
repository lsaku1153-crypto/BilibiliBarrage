"""
应用配置模块 — 集中管理所有配置常量
====================================
配置来源优先级: 环境变量 > 类属性默认值

配置分类:
  - 安全: SECRET_KEY / JWT 密钥 / JWT 过期时间
  - 跨域: CORS 允许来源
  - 数据库: MySQL 三库连接参数 + 连接池配置
  - 限流: API 速率限制策略
  - 缓存: 高频接口短缓存 TTL

使用:
  from config import config_map
  app.config.from_object(config_map['development'])
"""

import os
from datetime import timedelta


class Config:
    """
    基础配置类（所有环境共享）
    -------------------------
    子类: DevelopmentConfig / ProductionConfig
    通过 config_map 字典按名称索引
    """

    # ════════════════════════════════════════════════════════
    # 安全密钥
    # ════════════════════════════════════════════════════════

    # Flask 通用密钥（Session 签名 / CSRF Token）
    # 生产环境务必通过环境变量覆盖默认值
    SECRET_KEY = os.getenv('SECRET_KEY', 'change-me-in-production')

    # JWT 签名密钥（Access Token + Refresh Token 共用）
    JWT_SECRET_KEY = os.getenv('JWT_SECRET_KEY', 'jwt-secret-change-me')

    # Access Token 有效期: 2 小时
    # 过期后需用 Refresh Token 换取新 Token
    JWT_ACCESS_TOKEN_EXPIRES = timedelta(hours=2)

    # Refresh Token 有效期: 7 天
    # 过期后需重新登录
    JWT_REFRESH_TOKEN_EXPIRES = timedelta(days=7)

    # ════════════════════════════════════════════════════════
    # CORS 跨域配置
    # ════════════════════════════════════════════════════════

    # 允许的域名列表（逗号分隔），环境变量可追加多个域名
    # 默认仅允许 Vue 前端开发服务器
    CORS_ORIGINS = os.getenv('CORS_ORIGINS', 'http://localhost:4173,http://localhost:5173,http://localhost:3000,http://127.0.0.1:4173,http://127.0.0.1:5173,http://127.0.0.1:3000').split(',')

    # ════════════════════════════════════════════════════════
    # CSP 内容安全策略
    # ════════════════════════════════════════════════════════

    # 限制浏览器可加载的资源来源，防范 XSS 攻击
    # 'unsafe-inline' 允许内联脚本/样式（Vue SPA 需要）
    CSP = {
        'default-src': ["'self'"],
        'script-src': ["'self'", "'unsafe-inline'"],
        'style-src': ["'self'", "'unsafe-inline'"],
    }

    # ════════════════════════════════════════════════════════
    # MySQL 数据库连接
    # ════════════════════════════════════════════════════════

    # 数据库服务器地址和端口
    DB_HOST = os.getenv('DB_HOST', 'localhost')
    DB_PORT = int(os.getenv('DB_PORT', '3306'))
    DB_USER = os.getenv('DB_USER', 'root')
    DB_PASSWORD = os.getenv('DB_PASSWORD', '123456')

    # 字符集统一为 utf8mb4（支持 emoji 等 4 字节 Unicode）
    DB_CHARSET = 'utf8mb4'

    # ── 三个数据库名称（默认指向同一 MySQL 实例，可通过环境变量拆分） ──

    # 实时计算数据库（rt_* 表：DPM、情感、热词、报警、UP指数、水军）
    DB_RT = os.getenv('DB_RT', 'bilibili_opinion')

    # 离线分析数据库（opinion_* 表：趋势、健康度、词云、联动、流失、排行、画像、推荐）
    DB_OFFLINE = os.getenv('DB_OFFLINE', 'bilibili_opinion')

    # 管理数据库（users / roles / permissions / audit_logs，模块4.3独占）
    DB_MGMT = os.getenv('DB_MGMT', 'bilibili_mgmt')

    # ════════════════════════════════════════════════════════
    # DBUtils 连接池配置
    # ════════════════════════════════════════════════════════

    # 连接池最小空闲连接数（启动时预创建）
    POOL_MIN_CACHED = 2

    # 连接池最大空闲连接数（超出部分会被回收）
    POOL_MAX_CACHED = 10

    # 连接池最大连接总数（含使用中和空闲的）
    POOL_MAX_CONNECTIONS = 20

    # ════════════════════════════════════════════════════════
    # API 限流配置
    # ════════════════════════════════════════════════════════

    # Flask-Limiter 存储后端
    # 'memory://' 表示内存存储（进程重启后计数清零）
    # 注意: 项目约束禁止使用 Redis，因此不使用 'redis://' 后端
    RATELIMIT_STORAGE_URL = 'memory://'

    # 默认限流: 每 IP 每分钟最多 200 次请求
    # 可通过装饰器对特定端点覆盖此限制
    RATELIMIT_DEFAULT = '200 per minute'

    # ════════════════════════════════════════════════════════
    # 高频接口短缓存
    # ════════════════════════════════════════════════════════

    # 内存缓存 TTL（秒）
    # 适用接口: sentiment / dpm / hotwords / hot-videos / partition-ranking
    # 目的: 防止前端轮询（如每 5 秒刷新大屏）打爆 MySQL
    CACHE_TTL_SHORT = 2


class DevelopmentConfig(Config):
    """开发环境配置 — 开启 DEBUG 模式"""
    DEBUG = True


class ProductionConfig(Config):
    """生产环境配置 — 关闭 DEBUG，Talisman 强制 HTTPS"""
    DEBUG = False


# ── 配置映射表 ─────────────────────────────────────────────────
# 键名对应环境变量 FLASK_ENV 的值
# create_app() 通过此字典加载对应配置类
config_map = {
    'development': DevelopmentConfig,
    'production': ProductionConfig,
}
