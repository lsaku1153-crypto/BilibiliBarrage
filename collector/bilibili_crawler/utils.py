"""
工具函数: UID哈希, 时间戳格式化, 随机等待, 日志辅助
"""
import hashlib
import logging
import random
import time
from datetime import datetime, timezone, timedelta

logger = logging.getLogger("bilibili-crawler")

# 北京时间时区
TZ_BEIJING = timezone(timedelta(hours=8))


def sha256_hash(text: str) -> str:
    """SHA-256 哈希 (与 Scala 端 DanmakuDataGenerator 一致)"""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def ts_to_iso(unix_timestamp: int | float) -> str:
    """Unix时间戳 → ISO 8601 字符串"""
    dt = datetime.fromtimestamp(unix_timestamp, tz=timezone.utc)
    return dt.isoformat()


def now_iso() -> str:
    """当前 UTC 时间 → ISO 8601 字符串"""
    return datetime.now(timezone.utc).isoformat()


def random_jitter(base_ms: int, pct: float = 0.3) -> float:
    """在 base_ms 上下 pct 范围内随机抖动, 避免请求间隔过于规律"""
    lo = int(base_ms * (1 - pct))
    hi = int(base_ms * (1 + pct))
    return random.randint(lo, hi) / 1000.0


def format_rate(count: int, elapsed_sec: float) -> str:
    """格式化采集速率"""
    if elapsed_sec <= 0:
        return "N/A"
    r = count / elapsed_sec
    if r >= 1000:
        return f"{r / 1000:.1f}k/s"
    return f"{r:.1f}/s"


def is_valid_bv(bv: str) -> bool:
    """校验BV号格式"""
    import re
    return bool(re.match(r'^BV[a-zA-Z0-9]{10}$', bv))
