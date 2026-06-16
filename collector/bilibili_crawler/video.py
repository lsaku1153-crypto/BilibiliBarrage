"""Video metadata fetcher using Bilibili API"""

import logging
from typing import Optional

from api_client import BilibiliApiClient
from partition_map import partition_name, partition_rid
from utils import is_valid_bv

logger = logging.getLogger("bilibili-crawler.video")

_VIDEO_INFO_API = "https://api.bilibili.com/x/web-interface/view"
_RANKING_API = "https://api.bilibili.com/x/web-interface/ranking/v2"


class VideoInfo:
    """Video metadata from Bilibili view API"""

    __slots__ = (
        "bvid", "aid", "cid", "title", "tid", "sub_tid",
        "partition", "sub_partition",
        "up_uid", "up_name", "duration_sec",
        "view_count", "danmaku_count",
        "like_count", "coin_count", "favorite_count", "share_count", "reply_count",
        "pubdate",
    )

    def __init__(self, data: dict):
        self.bvid: str = data["bvid"]
        self.aid: int = data["aid"]
        self.cid: int = data["cid"]
        self.title: str = data["title"]
        self.tid: int = data["tid"]
        self.sub_tid: int = data.get("sub_tid", 0) or 0
        self.partition: str = data.get("tname", "") or partition_name(self.tid)
        self.sub_partition: Optional[str] = None

        owner = data.get("owner", {})
        self.up_uid: int = owner.get("mid", 0)
        self.up_name: str = owner.get("name", "")

        self.duration_sec: int = data.get("duration", 0)

        stat = data.get("stat", {})
        self.view_count: int = stat.get("view", 0)
        self.danmaku_count: int = stat.get("danmaku", 0)
        self.like_count: int = stat.get("like", 0)
        self.coin_count: int = stat.get("coin", 0)
        self.favorite_count: int = stat.get("favorite", 0)
        self.share_count: int = stat.get("share", 0)
        self.reply_count: int = stat.get("reply", 0)
        self.pubdate: int = data.get("pubdate", 0)

    def __repr__(self):
        return (f"VideoInfo(bvid={self.bvid}, cid={self.cid}, "
                f"title={self.title[:20]}..., partition={self.partition}, "
                f"danmaku={self.danmaku_count})")


class VideoFetcher:
    """Fetch video metadata from Bilibili"""

    def __init__(self, client: BilibiliApiClient):
        self._client = client

    def fetch(self, bvid: str) -> Optional[VideoInfo]:
        """Fetch video info by BV ID"""
        if not is_valid_bv(bvid):
            logger.error("Invalid BV ID: %s", bvid)
            return None

        try:
            resp = self._client.get(_VIDEO_INFO_API, params={"bvid": bvid})
            payload = resp.json()
            if payload.get("code") != 0:
                logger.error("API error for %s: code=%s msg=%s",
                             bvid, payload.get("code"), payload.get("message"))
                return None

            data = payload["data"]
            info = VideoInfo(data)
            logger.info("Fetched: %s (cid=%s, danmaku=%s, partition=%s)",
                        info.bvid, info.cid, info.danmaku_count, info.partition)
            return info

        except Exception:
            logger.exception("Failed to fetch video info for %s", bvid)
            return None

    def fetch_ranking(self, rid: int = 0, count: int = 20) -> list[VideoInfo]:
        """Fetch hot videos from partition ranking"""
        count = min(count, 100)
        results = []

        try:
            resp = self._client.get(_RANKING_API, params={"rid": rid, "type": "all"})
            payload = resp.json()
            if payload.get("code") != 0:
                logger.error("Ranking API error: code=%s msg=%s",
                             payload.get("code"), payload.get("message"))
                return results

            items = payload.get("data", {}).get("list", [])
            for item in items[:count]:
                info = VideoInfo(item)
                results.append(info)
                logger.info("Ranking #%s: %s (%s danmaku)", len(results), info.bvid, info.danmaku_count)

        except Exception:
            logger.exception("Failed to fetch ranking (rid=%s)", rid)

        return results