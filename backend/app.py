"""
Flask 应用工厂模块 — Bilibili弹幕情感分析平台 后端入口
========================================================
本模块使用工厂模式创建 Flask 应用实例，负责：
  1. 加载环境配置（development / production）
  2. 注册 CORS 跨域、CSP 安全头、API 限流 等中间件
  3. 注册 5 个蓝图（认证、管理、实时、离线、推荐）
  4. 初始化 WebSocket（SocketIO + gevent 异步模式）

启动方式:
  $env:FLASK_APP = "app:create_app"
  flask run --host=0.0.0.0 --port=5000
"""

from flask import Flask
from flask_cors import CORS                    # 跨域资源共享
from flask_socketio import SocketIO            # WebSocket 支持
from flask_limiter import Limiter              # API 速率限制
from flask_limiter.util import get_remote_address  # 限流 key 函数（按客户端 IP）
from flask_talisman import Talisman            # HTTP 安全头（CSP / HTTPS 强制）

from config import config_map                  # 配置映射表 {name: ConfigClass}

# ── 全局 SocketIO 实例 ─────────────────────────────────────────
# 在工厂外部创建，以便其他模块可以导入进行推送
# 实际初始化在 create_app() 内调用 socketio.init_app()
socketio = SocketIO()


def create_app(config_name=None):
    """
    Flask 应用工厂函数

    参数:
        config_name: 配置名称 ('development' | 'production')，
                     默认从环境变量 FLASK_ENV 读取，未设置则为 'development'

    返回:
        Flask 应用实例（已注册所有蓝图和中间件）
    """
    # ── 1. 确定运行环境 ──────────────────────────────────────
    if config_name is None:
        import os
        config_name = os.getenv('FLASK_ENV', 'development')

    # ── 2. 创建 Flask 实例 + 加载配置 ─────────────────────────
    app = Flask(__name__)
    app.config.from_object(config_map[config_name])

    # ── 3. CORS 跨域 ─────────────────────────────────────────
    # 允许前端 Vue 开发服务器 (localhost:3000/5173/4173) 跨域请求
    # supports_credentials=True 允许携带 Cookie / Authorization 头
    CORS(app, origins=app.config['CORS_ORIGINS'], supports_credentials=True)

    # ── 4. Talisman 安全头（仅生产环境） ─────────────────────
    # 注意: Talisman WSGI 中间件会拦截 CORS 头，导致跨域请求失败
    # 因此仅在非 DEBUG 模式（生产环境）下启用
    # 生产环境: 强制 HTTPS + CSP + HSTS + 各类安全头
    # 开发环境: 跳过 Talisman，由 CORS 处理跨域
    if not app.config.get('DEBUG', True):
        Talisman(
            app,
            content_security_policy=app.config['CSP'],
            force_https=True,
        )

    # ── 5. API 限流 ──────────────────────────────────────────
    # 默认每 IP 每分钟 200 次请求
    # 存储后端为内存（生产环境可改为 Redis，但项目约束禁止使用 Redis）
    Limiter(
        key_func=get_remote_address,
        app=app,
        default_limits=[app.config['RATELIMIT_DEFAULT']],
        storage_uri=app.config['RATELIMIT_STORAGE_URL'],
    )

    # ── 6. 注册蓝图 ──────────────────────────────────────────
    # 延迟导入避免循环依赖（蓝图模块会 import 本文件的 socketio）
    from blueprints.auth import auth_bp
    from blueprints.admin import admin_bp
    from blueprints.realtime import realtime_bp
    from blueprints.offline import offline_bp
    from blueprints.recommend import recommend_bp

    # 认证相关: 登录 / 刷新令牌 / 获取当前用户
    app.register_blueprint(auth_bp, url_prefix='/api/v1/auth')

    # 管理后台: 用户 CRUD / 角色列表 / 审计日志
    app.register_blueprint(admin_bp, url_prefix='/api/v1/admin')

    # 实时舆情: 情感分布 / DPM / 热词 / 报警 / UP指数 / 热点视频 / 水军检测
    app.register_blueprint(realtime_bp, url_prefix='/api/v1/opinion/realtime')

    # 离线分析: 趋势 / 健康度 / 词云 / 联动 / 流失 / 分区排行 / 用户画像
    app.register_blueprint(offline_bp, url_prefix='/api/v1/opinion/offline')

    # 推荐引擎: 混合推荐 / 相似舆情
    app.register_blueprint(recommend_bp, url_prefix='/api/v1/opinion/recommend')

    # ── 7. WebSocket 初始化 ──────────────────────────────────
    # async_mode='gevent' 利用协程实现高并发推送
    # 用于实时报警推送，前端通过 Socket.IO 客户端订阅
    socketio.init_app(app, async_mode='gevent', cors_allowed_origins='*')

    return app
