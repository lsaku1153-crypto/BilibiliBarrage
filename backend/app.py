from flask import Flask
from flask_cors import CORS
from flask_socketio import SocketIO
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
from flask_talisman import Talisman

from config import config_map

socketio = SocketIO()


def create_app(config_name=None):
    if config_name is None:
        import os
        config_name = os.getenv('FLASK_ENV', 'development')

    app = Flask(__name__)
    app.config.from_object(config_map[config_name])

    CORS(app, origins=app.config['CORS_ORIGINS'], supports_credentials=True)

    Talisman(
        app,
        content_security_policy=app.config['CSP'],
        force_https=not app.config['DEBUG'],
    )

    Limiter(
        key_func=get_remote_address,
        app=app,
        default_limits=[app.config['RATELIMIT_DEFAULT']],
        storage_uri=app.config['RATELIMIT_STORAGE_URL'],
    )

    from blueprints.auth import auth_bp
    from blueprints.admin import admin_bp
    from blueprints.realtime import realtime_bp
    from blueprints.offline import offline_bp
    from blueprints.recommend import recommend_bp

    app.register_blueprint(auth_bp, url_prefix='/api/v1/auth')
    app.register_blueprint(admin_bp, url_prefix='/api/v1/admin')
    app.register_blueprint(realtime_bp, url_prefix='/api/v1/opinion/realtime')
    app.register_blueprint(offline_bp, url_prefix='/api/v1/opinion/offline')
    app.register_blueprint(recommend_bp, url_prefix='/api/v1/opinion/recommend')

    socketio.init_app(app, async_mode='gevent', cors_allowed_origins='*')

    return app
