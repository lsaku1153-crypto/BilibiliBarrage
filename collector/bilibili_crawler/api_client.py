"""
B站 API HTTP 客户端
- 自动管理 Session + 请求头
- 指数退避重试 (429 / 5xx)
- 请求间隔控制 (rate limiting)
"""
import logging
import random
import time
from typing import Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .config import CrawlerConfig

logger = logging.getLogger("bilibili-crawler.api")

# B站 API 基础头
_BASE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    "Accept-Encoding": "gzip, deflate, br",
    "Referer": "https://www.bilibili.com/",
    "Origin": "https://www.bilibili.com",
    "Connection": "keep-alive",
}


class BilibiliApiClient:
    """封装 requests.Session, 带重试、UA轮换和速率控制"""

    def __init__(self, config: CrawlerConfig):
        self._cfg = config
        self._last_request_ts: float = 0.0

        self.session = requests.Session()

        # 重试适配器
        retry_strategy = Retry(
            total=config.request_max_retries,
            backoff_factor=config.request_backoff_base_ms / 1000.0,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
        )
        adapter = HTTPAdapter(
            max_retries=retry_strategy,
            pool_connections=10,
            pool_maxsize=10,
        )
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

        # Cookie
        self._setup_cookies()

        # 初始 UA
        self._rotate_ua()

    def _setup_cookies(self):
        """从配置文件或环境变量加载 Cookie"""
        cookie_str = self._cfg.cookie_string
        if not cookie_str and self._cfg.cookie_file:
            try:
                with open(self._cfg.cookie_file, "r", encoding="utf-8") as f:
                    cookie_str = f.read().strip()
            except FileNotFoundError:
                logger.warning("Cookie file not found: %s", self._cfg.cookie_file)

        if cookie_str:
            for item in cookie_str.split(";"):
                item = item.strip()
                if "=" in item:
                    k, v = item.split("=", 1)
                    self.session.cookies.set(k.strip(), v.strip())
            logger.info("Cookie loaded (%d cookies)", len(self.session.cookies))

    def _rotate_ua(self):
        """随机选择一个 User-Agent"""
        ua = random.choice(self._cfg.user_agents)
        self.session.headers.update(_BASE_HEADERS)
        self.session.headers["User-Agent"] = ua

    def _rate_limit(self):
        """请求间隔控制: 距上次请求不足 delay_ms 则等待"""
        elapsed = (time.monotonic() - self._last_request_ts) * 1000
        if elapsed < self._cfg.request_delay_ms:
            jitter = random.randint(-50, 50)
            wait = (self._cfg.request_delay_ms - elapsed + jitter) / 1000.0
            if wait > 0:
                time.sleep(wait)
        self._last_request_ts = time.monotonic()

    def get(self, url: str, params: Optional[dict] = None) -> requests.Response:
        """带速率控制和重试的 GET 请求"""
        self._rate_limit()
        self._rotate_ua()
        logger.debug("GET %s %s", url, params or "")
        resp = self.session.get(
            url,
            params=params,
            timeout=self._cfg.request_timeout_sec,
        )
        resp.raise_for_status()
        return resp

    def close(self):
        self.session.close()
