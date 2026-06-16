#!/usr/bin/env python3
"""Bilibili Danmaku Crawler - fetch danmaku from Bilibili API -> Kafka"""

import argparse
import json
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
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def load_bv_list(path: str) -> list[str]:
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
    """Crawl a single video, return danmaku count sent"""
    video_info = video_fetcher.fetch(bvid)
    if video_info is None:
        return 0

    # Send video engagement metadata to Kafka video.meta topic
    if kafka is not None:
        meta = {
            "video_id": video_info.bvid,
            "video_title": video_info.title,
            "video_partition": video_info.partition,
            "up_id": video_info.up_uid,
            "up_name": video_info.up_name,
            "view_count": video_info.view_count,
            "danmaku_count": video_info.danmaku_count,
            "like_count": video_info.like_count,
            "coin_count": video_info.coin_count,
            "favorite_count": video_info.favorite_count,
            "share_count": video_info.share_count,
            "reply_count": video_info.reply_count,
        }
        kafka.send_video_meta(video_info.bvid, json.dumps(meta, ensure_ascii=False))
        logger.info("Video meta: %s likes=%s coins=%s favs=%s",
                    bvid, video_info.like_count, video_info.coin_count, video_info.favorite_count)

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
        description="Bilibili Danmaku Crawler -> Kafka",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Examples:\n  python main.py --bv BV1xx411c7mD\n  python main.py --bv-list bv_ids.txt\n  python main.py --partition tech --count 10",
    )

    src = parser.add_mutually_exclusive_group(required=True)
    src.add_argument("--bv", action="append", default=None, help="Single BV ID (repeatable: --bv A --bv B)")
    src.add_argument("--bv-list", type=str, help="File with one BV per line")
    src.add_argument("--partition", type=str, help="Partition name for ranking")

    parser.add_argument("--count", type=int, default=10, help="Videos to fetch from ranking (max 100)")
    parser.add_argument("--bootstrap-servers", type=str, default=None, help="Kafka bootstrap servers")
    parser.add_argument("--topic", type=str, default=None, help="Kafka topic override")
    parser.add_argument("--dry-run", action="store_true", help="Print JSON, no Kafka")
    parser.add_argument("--delay-ms", type=int, default=None, help="API request delay (default 500)")
    parser.add_argument("--limit", type=int, default=0, help="Max danmaku per video (0=unlimited)")
    parser.add_argument("--cookie-file", type=str, default=None, help="Cookie file path")
    parser.add_argument("--verbose", "-v", action="store_true", help="Debug logging")

    args = parser.parse_args()
    setup_logging(args.verbose)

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

    client = BilibiliApiClient(config)
    video_fetcher = VideoFetcher(client)
    danmaku_fetcher = DanmakuFetcher(client, per_video_limit=config.danmaku_per_video_limit)

    kafka = None
    if not args.dry_run:
        kafka = KafkaWriter(config)

    bv_list: list[str] = []
    if args.bv:
        for bv in args.bv:
            if not is_valid_bv(bv):
                logger.error("Invalid BV ID: %s", bv)
                sys.exit(1)
        bv_list = args.bv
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

    total_danmaku = 0
    total_videos = 0
    start_time = time.time()

    try:
        for bvid in bv_list:
            logger.info("-" * 40)
            logger.info("[%d/%d] Crawling %s", total_videos + 1, len(bv_list), bvid)
            count = crawl_single(bvid, video_fetcher, danmaku_fetcher, kafka, args.dry_run)
            total_danmaku += count
            total_videos += 1
            elapsed = time.time() - start_time
            logger.info("Done: %s -> %d danmaku (total: %d, rate: %s)",
                        bvid, count, total_danmaku, format_rate(total_danmaku, elapsed))
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        if kafka:
            kafka.close()
        client.close()

    elapsed = time.time() - start_time
    logger.info("=" * 40)
    logger.info("Crawl complete: %d videos, %d danmaku in %.1fs (avg %s)",
                total_videos, total_danmaku, elapsed, format_rate(total_danmaku, elapsed))


if __name__ == "__main__":
    main()