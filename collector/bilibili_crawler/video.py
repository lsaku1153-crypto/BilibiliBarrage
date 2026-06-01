"""
视频元信息获取 + 分区排行榜抓取
"""
import logging
from typing import Optional

from .api_client import BilibiliApiClient
from .partition_map import partition_name, partition_rid
from .utils import is_valid_bv

logger = logging.getLogger("bilibili-crawler.video")

# B站视频信息 API
_VIDEO_INFO_API = "https://api.bilibili.com/x/web-interface/view"
# 分区排行榜 API
_RANKING_API = "https://api.bilibili.com/x/web-interface/ranking/v2"


class VideoInfo:
    """视频元信息 (从 B站 view API 提取)"""

    __slots__ = (
        "bvid", "aid", "cid", "title", "tid", "sub_tid",
        "partition", "sub_partition",
        "up_uid", "up_name", "duration_sec",
        "view_count", "danmaku_count", "pubdate",
    )

    def __init__(self, data: dict):
        self.bvid: str = data["bvid"]
        self.aid: int = data["aid"]
        self.cid: int = data["cid"]
        self.title: str = data["title"]
        self.tid: int = data["tid"]
        self.sub_tid: int = data.get("sub_tid", 0) or 0
        self.partition: str = partition_name(self.tid)

        # 子分区 (B站API 可能返回 sub_tid 但没有文本映射, 暂用空)
        self.sub_partition: Optional[str] = None

        owner = data.get("owner", {})
        self.up_uid: int = owner.get("mid", 0)
        self.up_name: str = owner.get("name", "")

        self.duration_sec: int = data.get("duration", 0)

        stat = data.get("stat", {})
        self.view_count: int = stat.get("view", 0)
        self.danmaku_count: int = stat.get("danmaku", 0)
        self.pubdate: int = data.get("pubdate", 0)

    def __repr__(self):
        return (f"VideoInfo(bvid={self.bvid}, cid={self.cid}, "
                f"title={self.title[:20]}..., partition={self.partition}, "
                f"danmaku={self.danmaku_count})")


class VideoFetcher:
    """视频信息获取器"""

    def __init__(self, client: BilibiliApiClient):
        self._client = client

    def fetch(self, bvid: str) -> Optional[VideoInfo]:
        """通过 BV 号获取视频元信息"""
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
        """从分区排行榜获取热门视频列表

        Args:
            rid: 分区 rid, 0=全站热门
            count: 获取数量 (上限 100)
        """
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
