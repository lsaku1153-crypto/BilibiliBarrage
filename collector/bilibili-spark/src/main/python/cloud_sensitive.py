"""
?????????? ? CloudSensitiveChecker
============================================
?????? + ??API?????????

??:
  aggression.py
    ?? 1. ?? SENSITIVE_KEYWORDS / AGGRESSIVE_DICT ?? (??, ???)
    ?? 2. ???? ? CloudSensitiveChecker.check() (API??, ???)

??:
  - ????????????? LRU ??
  - API ?????????????
  - ?? mock ????????
  - ?????: ??????????
"""

import hashlib
import json
import logging
import time
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError
from typing import Optional, Dict, List, Tuple

logger = logging.getLogger("cloud_sensitive")

# ============================================================
# ??? (?? config.py ??)
# ============================================================
CLOUD_API_ENABLED = True          # ??????API
CLOUD_API_URL = ""                # ??API?? (?????)
CLOUD_API_TIMEOUT = 3.0           # API ?? (?)
CLOUD_API_MAX_RETRIES = 1         # ??????
CLOUD_CACHE_SIZE = 5000           # ???????
CLOUD_CACHE_TTL = 3600            # ????? (?)
CLOUD_BATCH_SIZE = 20            # ?????????


class CloudSensitiveChecker:
    """????????? ? ???? + API??"""

    def __init__(self):
        self._cache: Dict[str, Tuple[float, Optional[dict]]] = {}  # text_hash -> (expiry, result)
        self._api_available = True
        self._failure_count = 0
        self._mock_keywords = self._build_mock_keywords()

    # ---- ??? ----

    def check(self, text: str) -> Optional[dict]:
        """
        ????????????

        Args:
            text: ?????

        Returns:
            None ?????
            dict ??:
              {
                "categories": ["????", "??/??"],
                "keywords": ["???1", "???2"],
                "confidence": 0.85,
                "source": "cloud" | "mock"
              }
        """
        if not text or not text.strip():
            return None

        text_hash = hashlib.md5(text.encode("utf-8")).hexdigest()

        # 1. ???
        cached = self._cache_get(text_hash)
        if cached is not None:
            return cached

        # 2. ????API
        result = None
        if CLOUD_API_ENABLED and CLOUD_API_URL and self._api_available:
            result = self._call_api(text)

        # 3. API ??? ? mock??
        if result is None and CLOUD_API_ENABLED:
            result = self._mock_check(text)

        # 4. ???
        self._cache_put(text_hash, result)
        return result

    def check_batch(self, texts: List[str]) -> Dict[str, Optional[dict]]:
        """????, ??API??"""
        results = {}
        uncached = []
        uncached_texts = []

        for text in texts:
            text_hash = hashlib.md5(text.encode("utf-8")).hexdigest()
            cached = self._cache_get(text_hash)
            if cached is not None:
                results[text] = cached
            else:
                uncached.append(text_hash)
                uncached_texts.append(text)

        if uncached_texts:
            batch_results = self._check_uncached(uncached_texts)
            for text_hash, text, result in zip(uncached, uncached_texts, batch_results):
                self._cache_put(text_hash, result)
                results[text] = result

        return results

    # ---- ???? ----

    def _check_uncached(self, texts: List[str]) -> List[Optional[dict]]:
        """???????? (API??, mock??)"""
        if CLOUD_API_ENABLED and CLOUD_API_URL and self._api_available:
            try:
                return self._call_api_batch(texts)
            except Exception:
                self._mark_api_failure()

        return [self._mock_check(t) for t in texts]

    def _call_api(self, text: str) -> Optional[dict]:
        """??API??"""
        results = self._call_api_batch([text])
        return results[0] if results else None

    def _call_api_batch(self, texts: List[str]) -> List[Optional[dict]]:
        """
        ??API??

        ??API?? (???????API??):
          POST {CLOUD_API_URL}
          Content-Type: application/json
          Body: {"texts": ["??1", "??2", ...]}

          Response:
          {
            "results": [
              {
                "index": 0,
                "categories": ["????"],
                "keywords": ["???"],
                "confidence": 0.95
              },
              null   // ???
            ]
          }
        """
        for attempt in range(CLOUD_API_MAX_RETRIES + 1):
            try:
                # ????
                all_results = []
                for i in range(0, len(texts), CLOUD_BATCH_SIZE):
                    batch = texts[i:i + CLOUD_BATCH_SIZE]
                    body = json.dumps({"texts": batch}, ensure_ascii=False).encode("utf-8")

                    req = Request(
                        CLOUD_API_URL,
                        data=body,
                        headers={
                            "Content-Type": "application/json; charset=utf-8",
                            "Accept": "application/json",
                        },
                        method="POST",
                    )
                    with urlopen(req, timeout=CLOUD_API_TIMEOUT) as resp:
                        data = json.loads(resp.read().decode("utf-8"))
                        for item in data.get("results", []):
                            if item is None:
                                all_results.append(None)
                            else:
                                all_results.append({
                                    "categories": item.get("categories", []),
                                    "keywords": item.get("keywords", []),
                                    "confidence": item.get("confidence", 0.0),
                                    "source": "cloud",
                                })

                self._api_available = True
                self._failure_count = 0
                return all_results

            except (URLError, HTTPError, OSError, ValueError) as e:
                logger.warning(f"Cloud API attempt {attempt+1} failed: {e}")
                if attempt < CLOUD_API_MAX_RETRIES:
                    time.sleep(0.5 * (attempt + 1))

        self._mark_api_failure()
        return [None] * len(texts)

    def _mark_api_failure(self):
        """??API??, ????3????"""
        self._failure_count += 1
        if self._failure_count >= 3:
            self._api_available = False
            logger.warning("Cloud API degraded to mock mode after 3 consecutive failures")

    # ---- Mock?? (?????) ----

    def _build_mock_keywords(self) -> Dict[str, List[str]]:
        """??????? (B?????)"""
        return {
            "??/??": ["??", "??", "????", "?????", "????",
                       "????", "???", "????", "?????", "???"],
            "????": ["??", "????", "???", "????", "???",
                       "??", "??", "??", "???", "????"],
            "????": ["???", "??", "???", "????", "??",
                       "????", "??", "??", "????"],
            "UP???": ["???", "???", "????", "??", "?????",
                       "????", "????", "????"],
            "????": ["?????", "??", "??", "???", "??",
                       "????", "???", "????"],
        }

    def _mock_check(self, text: str) -> Optional[dict]:
        """???? ? ??????"""
        text_lower = text.lower()
        matched_categories = []
        matched_keywords = []

        for category, keywords in self._mock_keywords.items():
            for kw in keywords:
                if kw.lower() in text_lower:
                    if category not in matched_categories:
                        matched_categories.append(category)
                    if kw not in matched_keywords:
                        matched_keywords.append(kw)

        if matched_categories:
            confidence = min(0.5 + len(matched_keywords) * 0.1, 0.95)
            return {
                "categories": matched_categories,
                "keywords": matched_keywords,
                "confidence": round(confidence, 2),
                "source": "mock",
            }
        return None

    # ---- ?? ----

    def _cache_get(self, key: str) -> Optional[dict]:
        entry = self._cache.get(key)
        if entry is None:
            return None
        expiry, result = entry
        if time.time() > expiry:
            del self._cache[key]
            return None
        # None ???, ??"???, ???"
        return result

    def _cache_put(self, key: str, result: Optional[dict]):
        # LRU ??
        if len(self._cache) >= CLOUD_CACHE_SIZE:
            oldest = min(self._cache.keys(), key=lambda k: self._cache[k][0])
            del self._cache[oldest]
        self._cache[key] = (time.time() + CLOUD_CACHE_TTL, result)

    # ---- ?? ----

    def stats(self) -> dict:
        return {
            "cache_size": len(self._cache),
            "api_available": self._api_available,
            "failure_count": self._failure_count,
            "mock_keywords_count": sum(len(v) for v in self._mock_keywords.values()),
        }

    def reset(self):
        """???? (???)"""
        self._cache.clear()
        self._api_available = True
        self._failure_count = 0


# ============================================================
# ????
# ============================================================
_checker: Optional[CloudSensitiveChecker] = None


def get_checker() -> CloudSensitiveChecker:
    """???? CloudSensitiveChecker ??"""
    global _checker
    if _checker is None:
        _checker = CloudSensitiveChecker()
        logger.info(f"CloudSensitiveChecker initialized, mock_keywords={_checker.stats()['mock_keywords_count']}")
    return _checker


# ============================================================
# ????
# ============================================================
def check_sensitive(text: str) -> Optional[dict]:
    """???????? (????)"""
    return get_checker().check(text)


def check_sensitive_batch(texts: List[str]) -> Dict[str, Optional[dict]]:
    """???? (????)"""
    return get_checker().check_batch(texts)
