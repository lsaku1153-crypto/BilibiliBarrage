"""
弹幕获取 + XML 解析 + Danmaku JSON 序列化

B站弹幕 API:
  - dm/list.so?oid={cid}          → 最多返回 ~3000 条弹幕 (XML格式)
  - x/v2/dm/web/seg.so?oid={cid}  → 按6分钟分片返回历史弹幕

XML d 元素 p 属性格式 (逗号分隔, 8个字段):
  progress,mode,fontsize,color,ctime,pool,mid_hash,row_id
  0: progress    视频时间点(秒)
  1: mode        弹幕模式 (1=滚动 4=底端 5=顶端 6=逆向 7=精准 8=高级)
  2: fontsize    字号
  3: color       颜色(十进制)
  4: ctime       发送时间(Unix时间戳)
  5: pool        弹幕池 (0=普通 1=字幕 2=特殊)
  6: mid_hash    发送者UID的CRC32哈希
  7: row_id      弹幕数据库行ID
"""
import json
import logging
from typing import Iterator, Optional
from datetime import datetime, timezone

try:
    from lxml import etree as ET
    _XML_PARSER = ET.XMLParser(recover=True, encoding="utf-8")
    def _parse_xml(text: bytes) -> ET._Element:
        return ET.fromstring(text, parser=_XML_PARSER)
except ImportError:
    from xml.etree import ElementTree as ET
    def _parse_xml(text: bytes) -> ET.Element:
        return ET.fromstring(text)

from api_client import BilibiliApiClient
from utils import ts_to_iso, now_iso, sha256_hash, is_valid_bv

logger = logging.getLogger("bilibili-crawler.danmaku")

# B站弹幕 XML API
_DANMAKU_XML_API = "https://api.bilibili.com/x/v1/dm/list.so"
# 历史弹幕分段 API
_DANMAKU_SEG_API = "https://api.bilibili.com/x/v2/dm/web/seg.so"
# 弹幕分段信息 API (获取总分段数)
_DANMAKU_VIEW_API = "https://api.bilibili.com/x/v2/dm/web/view"


def _int_or(v: str, default=0) -> int:
    try:
        return int(v)
    except (ValueError, TypeError):
        return default


def parse_danmaku_xml(xml_bytes: bytes) -> list[dict]:
    """将B站弹幕XML解析为原始字段列表, 每个元素为一条弹幕的p字段+文本"""
    root = _parse_xml(xml_bytes)
    danmakus = []
    for d_elem in root.iter("d"):
        p_raw = d_elem.get("p", "")
        if not p_raw:
            continue
        parts = p_raw.split(",")
        if len(parts) < 8:
            continue

        text = (d_elem.text or "").strip()
        if not text:
            continue

        danmakus.append({
            "progress": float(parts[0]),
            "mode": _int_or(parts[1], 1),
            "fontsize": _int_or(parts[2], 25),
            "color": _int_or(parts[3], 0xFFFFFF),
            "ctime": _int_or(parts[4], 0),
            "pool": _int_or(parts[5], 0),
            "mid_hash": parts[6] if len(parts) > 6 else "",
            "row_id": parts[7] if len(parts) > 7 else "",
            "text": text,
        })
    return danmakus


def raw_to_danmaku_json(raw: dict, video_info) -> Optional[str]:
    """将原始弹幕字段 + 视频元信息 → Danmaku JSON (符合 Spark 端 Danmaku 模型)

    Args:
        raw: parse_danmaku_xml 返回的单条弹幕字典
        video_info: VideoInfo 对象

    Returns:
        JSON字符串, 失败返回None
    """
    try:
        # 构造 sender_uid (使用 mid_hash 作为匿名化ID)
        mid_hash = raw["mid_hash"]
        sender_uid_hash = sha256_hash(f"bilibili_user_{mid_hash}")[:16]

        danmaku_id = f"dm_{video_info.cid}_{raw['row_id']}"

        dm = {
            "danmaku_id": danmaku_id,
            "video_id": video_info.bvid,
            "video_title": video_info.title,
            "video_partition": video_info.partition,
            "video_sub_partition": video_info.sub_partition,
            "up_id": video_info.up_uid,
            "up_name": video_info.up_name,
            "danmaku_text": raw["text"],
            "danmaku_text_raw": raw["text"],
            "danmaku_color": raw["color"],
            "danmaku_mode": raw["mode"],
            "danmaku_font_size": raw["fontsize"],
            "video_time": raw["progress"],
            "send_timestamp": ts_to_iso(raw["ctime"]) if raw["ctime"] > 0 else now_iso(),
            "sender_uid": 0,  # B站API不返回原始uid
            "sender_uid_hash": sender_uid_hash,
            "danmaku_pool": raw["pool"],
            "collect_timestamp": now_iso(),
        }
        # 移除值为 None 的字段 (避免 Jackson DefaultScalaModule 的 null→Option 反序列化问题)
        dm = {k: v for k, v in dm.items() if v is not None}
        return json.dumps(dm, ensure_ascii=False)
    except Exception:
        logger.debug("Failed to serialize danmaku: %s", raw.get("row_id", "?"))
        return None


class DanmakuFetcher:
    """弹幕获取器"""

    def __init__(self, client: BilibiliApiClient, per_video_limit: int = 0):
        self._client = client
        self._limit = per_video_limit

    def fetch_json_list(self, cid: int, video_info) -> list[str]:
        """获取弹幕并返回 Danmaku JSON 字符串列表 (简单模式)"""
        try:
            resp = self._client.get(_DANMAKU_XML_API, params={"oid": cid})
            raw_list = parse_danmaku_xml(resp.content)

            if self._limit > 0 and len(raw_list) > self._limit:
                raw_list = raw_list[:self._limit]

            logger.info("Fetched %d danmaku for cid=%s (bv=%s)",
                        len(raw_list), cid, video_info.bvid)

            results = []
            for raw in raw_list:
                json_str = raw_to_danmaku_json(raw, video_info)
                if json_str:
                    results.append(json_str)
            return results

        except Exception:
            logger.exception("Failed to fetch danmaku for cid=%s", cid)
            return []

    def fetch_iter(self, cid: int, video_info) -> Iterator[str]:
        """流式获取弹幕, 逐条yield JSON字符串 (内存友好)"""
        try:
            resp = self._client.get(_DANMAKU_XML_API, params={"oid": cid})
            raw_list = parse_danmaku_xml(resp.content)

            count = 0
            for raw in raw_list:
                if self._limit > 0 and count >= self._limit:
                    break
                json_str = raw_to_danmaku_json(raw, video_info)
                if json_str:
                    count += 1
                    yield json_str

            logger.info("Fetched %d danmaku for cid=%s (bv=%s)", count, cid, video_info.bvid)

        except Exception:
            logger.exception("Failed to fetch danmaku for cid=%s", cid)
