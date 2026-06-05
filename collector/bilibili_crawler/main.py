#!/usr/bin/env python3
"""
Bilibili 弹幕爬虫 — 主入口

功能:
  1. 从 B站网页API 获取视频元信息 (标题、分区、UP主等)
  2. 抓取弹幕 XML, 解析为 JSON
  3. 发送到 Kafka topic (bilibili.danmaku.raw), 供 Spark Streaming 消费

用法:
  # 单个视频
  python main.py --bv BV1xx411c7mD

  # 从文件批量抓取 (每行一个BV号)
  python main.py --bv-list bv_ids.txt

  # 从分区排行榜抓取热门视频
  python main.py --partition 科技 --count 10

  # 指定 Kafka 地址
  python main.py --bv BV1xx411c7mD --bootstrap-servers 192.168.88.134:9092

  # 模拟模式 (只打印JSON, 不发送Kafka)
  python main.py --bv BV1xx411c7mD --dry-run
"""
import argparse
import logging
import os
import sys
import time
from typing import Optional

from config import CrawlerConfig
from api_client import BilibiliApiClient
from video import VideoFetcher
from danmaku import DanmakuFetcher
from kafka_writer import KafkaWriter
from partition_map import partition_rid
from utils import format_rate, is_valid_bv

logger = logging.getLogger("bilibili-crawler")


def setup_logging(verbose: bool = False):
    level = logging.DEBUG if verbose else logging.INFO
    fmt = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    logging.basicConfig(level=level, format=fmt, datefmt="%H:%M:%S")
    # Windows GBK console can't print emoji/CJK ext chars; force UTF-8 for stdout
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def load_bv_list(path: str) -> list[str]:
    """从文件加载BV号列表 (每行一个, 跳过空行和注释)"""
    bv_list = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            bv_list.append(line)
    logger.info("Loaded %d BV IDs from %s", len(bv_list), path)
    return bv_list


def crawl_single(
    bvid: str,
    video_fetcher: VideoFetcher,
    danmaku_fetcher: DanmakuFetcher,
    kafka: Optional[KafkaWriter],
    dry_run: bool,
) -> int:
    """采集单个视频的弹幕, 返回发送条数"""
    video_info = video_fetcher.fetch(bvid)
    if video_info is None:
        return 0

    if video_info.danmaku_count == 0:
        logger.info("Skipping %s: 0 danmaku", bvid)
        return 0

    count = 0
    for json_str in danmaku_fetcher.fetch_iter(video_info.cid, video_info):
        if dry_run:
            sys.stdout.buffer.write((json_str + "\n").encode("utf-8"))
            sys.stdout.buffer.flush()
        elif kafka is not None:
            kafka.send(video_info.bvid, json_str)
        count += 1

    if not dry_run and kafka is not None and count > 0:
        kafka.flush()

    return count


def main():
    parser = argparse.ArgumentParser(
        description="Bilibili Danmaku Crawler — 从B站采集弹幕 → Kafka",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python main.py --bv BV1xx411c7mD
  python main.py --bv BV1xx411c7mD --dry-run
  python main.py --bv-list bv_ids.txt
  python main.py --partition 科技 --count 10
  python main.py --bv BV1xx411c7mD --delay-ms 300 --cookie-file cookies.txt
        """,
    )

    # --- 数据源 ---
    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--bv", type=str, help="单个视频 BV 号")
    src.add_argument("--bv-list", type=str, help="BV 号列表文件路径 (每行一个)")
    src.add_argument("--partition", type=str, help="分区中文名, 从分区排行榜抓取 (如: 科技, 游戏, 知识)")

    # --- 排行榜参数 ---
    parser.add_argument("--count", type=int, default=10, help="排行榜抓取视频数量 (默认 10, 上限 100)")

    # --- Kafka ---
    parser.add_argument("--bootstrap-servers", type=str, default=None, help="Kafka 地址")
    parser.add_argument("--topic", type=str, default=None, help="Kafka topic")
    parser.add_argument("--dry-run", action="store_true", help="只打印JSON不发送Kafka")

    # --- 采集控制 ---
    parser.add_argument("--delay-ms", type=int, default=None, help="API请求间隔(毫秒), 默认 500")
    parser.add_argument("--limit", type=int, default=0, help="每个视频最多采集弹幕数 (0=不限制)")
    parser.add_argument("--cookie-file", type=str, default=None, help="Cookie文件路径")

    # --- 其他 ---
    parser.add_argument("--verbose", "-v", action="store_true", help="详细日志")

    args = parser.parse_args()

    setup_logging(args.verbose)

    # --- 构建配置 ---
    config = CrawlerConfig()
    if args.bootstrap_servers:
        config.kafka_bootstrap_servers = args.bootstrap_servers
    if args.topic:
        config.kafka_topic_raw = args.topic
    if args.delay_ms is not None:
        config.request_delay_ms = args.delay_ms
    if args.cookie_file:
        config.cookie_file = args.cookie_file
    if args.limit > 0:
        config.danmaku_per_video_limit = args.limit

    logger.info("=== Bilibili Danmaku Crawler v1.0.0 ===")
    logger.info("Kafka: %s, Topic: %s", config.kafka_bootstrap_servers, config.kafka_topic_raw)
    logger.info("Rate limit: %d ms/request", config.request_delay_ms)
    if args.dry_run:
        logger.info("Mode: DRY RUN (no Kafka output)")

    # --- 初始化组件 ---
    client = BilibiliApiClient(config)
    video_fetcher = VideoFetcher(client)
    danmaku_fetcher = DanmakuFetcher(client, per_video_limit=config.danmaku_per_video_limit)

    kafka = None
    if not args.dry_run:
        kafka = KafkaWriter(config)

    # --- 解析BV列表 ---
    bv_list: list[str] = []
    if args.bv:
        if not is_valid_bv(args.bv):
            logger.error("Invalid BV ID: %s", args.bv)
            sys.exit(1)
        bv_list = [args.bv]
    elif args.bv_list:
        bv_list = load_bv_list(args.bv_list)
        if not bv_list:
            logger.error("No BV IDs found in %s", args.bv_list)
            sys.exit(1)
    elif args.partition:
        rid = partition_rid(args.partition)
        logger.info("Fetching ranking for partition '%s' (rid=%s)...", args.partition, rid)
        videos = video_fetcher.fetch_ranking(rid=rid, count=args.count)
        bv_list = [v.bvid for v in videos]
        if not bv_list:
            logger.error("No videos found for partition '%s'", args.partition)
            sys.exit(1)

    # --- 开始采集 ---
    total_danmaku = 0
    total_videos = 0
    start_time = time.time()

    try:
        for bvid in bv_list:
            logger.info("─" * 40)
            logger.info("[%d/%d] Crawling %s", total_videos + 1, len(bv_list), bvid)

            count = crawl_single(bvid, video_fetcher, danmaku_fetcher, kafka, args.dry_run)
            total_danmaku += count
            total_videos += 1

            elapsed = time.time() - start_time
            logger.info("Done: %s → %d danmaku (total: %d, rate: %s)",
                        bvid, count, total_danmaku, format_rate(total_danmaku, elapsed))

    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        if kafka:
            kafka.close()
        client.close()

    # --- 汇总 ---
    elapsed = time.time() - start_time
    logger.info("=" * 40)
    logger.info("Crawl complete: %d videos, %d danmaku in %.1fs (avg %s)",
                total_videos, total_danmaku, elapsed, format_rate(total_danmaku, elapsed))


if __name__ == "__main__":
    main()
