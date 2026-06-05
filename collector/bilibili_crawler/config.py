"""
爬虫全局配置 —— 支持环境变量覆盖 (BILIBILI_ 前缀)
优先: 环境变量 > 代码默认值
"""
import os
from dataclasses import dataclass, field


def _env(key: str, default: str) -> str:
    return os.environ.get(f"BILIBILI_{key}", default)


def _env_int(key: str, default: int) -> int:
    v = os.environ.get(f"BILIBILI_{key}")
    if v is not None:
        return int(v)
    return default


def _env_float(key: str, default: float) -> float:
    v = os.environ.get(f"BILIBILI_{key}")
    if v is not None:
        return float(v)
    return default


@dataclass
class CrawlerConfig:
    # --- Kafka ---
    kafka_bootstrap_servers: str = _env("KAFKA_BOOTSTRAP_SERVERS", "192.168.88.134:9092")
    kafka_topic_raw: str = _env("KAFKA_TOPIC_RAW", "bilibili.danmaku.raw")
    kafka_acks: int = _env_int("KAFKA_ACKS", 1)  # 0, 1, or -1 (all)
    kafka_compression: str = _env("KAFKA_COMPRESSION", "gzip")
    kafka_batch_size: int = _env_int("KAFKA_BATCH_SIZE", 16384)
    kafka_linger_ms: int = _env_int("KAFKA_LINGER_MS", 5)

    # --- B站 API ---
    request_delay_ms: int = _env_int("REQUEST_DELAY_MS", 500)
    request_timeout_sec: int = _env_int("REQUEST_TIMEOUT_SEC", 15)
    request_max_retries: int = _env_int("REQUEST_MAX_RETRIES", 3)
    request_backoff_base_ms: int = _env_int("REQUEST_BACKOFF_BASE_MS", 1000)

    # --- User-Agent 轮换池 ---
    user_agents: tuple = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 Edg/124.0.0.0",
    )

    # --- Cookie (可选, 用于绕过部分限制) ---
    cookie_file: str = field(default_factory=lambda: _env("COOKIE_FILE", ""))
    cookie_string: str = field(default_factory=lambda: _env("COOKIE_STRING", ""))

    # --- 采集控制 ---
    danmaku_per_video_limit: int = _env_int("DANMAKU_PER_VIDEO_LIMIT", 0)  # 0=不限制
