#!/usr/bin/env python3
"""
清理实时数据采集模块的 Kafka Topic 数据

原理: 将 topic 的 retention.ms 临时设为 1ms, 触发 Kafka 日志清理,
      清空后恢复原始保留时间。

用法:
  python cleanup_kafka.py [--bootstrap-servers 192.168.88.134:9092] [--dry-run]
"""
import argparse
import time
import sys
from kafka import KafkaAdminClient
from kafka.admin import NewTopic, ConfigResource, ConfigResourceType
from kafka.errors import UnknownTopicOrPartitionError

TOPICS_CONFIG = {
    "bilibili.danmaku.raw": {
        "partitions": 64,
        "replication_factor": 1,
        "retention_ms": 86400000,       # 1 天
        "max.message.bytes": 1048576,
        "compression.type": "snappy",
    },
    "bilibili.danmaku.nlp_result": {
        "partitions": 32,
        "replication_factor": 1,
        "retention_ms": 86400000,
        "max.message.bytes": 1048576,
    },
    "bilibili.danmaku.alarm": {
        "partitions": 8,
        "replication_factor": 1,
        "retention_ms": 604800000,      # 7 天
        "max.message.bytes": 5242880,
    },
    "bilibili.video.meta": {
        "partitions": 4,
        "replication_factor": 1,
        "retention_ms": 604800000,
    },
    "bilibili.danmaku.hotwords": {
        "partitions": 16,
        "replication_factor": 1,
        "retention_ms": 86400000,
    },
}

DELETE_TIMEOUT_SEC = 30
RECREATE_WAIT_SEC = 3


def build_retention_resources(bootstrap: str, retention_ms: int):
    """构建 ConfigResource 列表, 用于批量修改 retention.ms"""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    resources = []
    for topic_name in TOPICS_CONFIG:
        resources.append(ConfigResource(
            ConfigResourceType.TOPIC, topic_name,
            configs={"retention.ms": str(retention_ms)}
        ))
    return admin, resources


def cleanup_by_retention(bootstrap: str, dry_run: bool):
    """通过临时降低 retention.ms 触发数据清除"""
    print(f"[INFO] Connecting to Kafka: {bootstrap}")
    print(f"[INFO] Mode: {'DRY RUN' if dry_run else 'LIVE'}")
    print()

    admin, resources_clear = build_retention_resources(bootstrap, 1)
    admin, resources_restore = build_retention_resources(bootstrap, 0)
    # restore 时用 0 作为哨兵, 实际恢复为各 topic 原始值

    # Step 1: 将 retention.ms 设为 1ms
    print("[STEP 1] Setting retention.ms=1 on all topics...")
    for res in resources_clear:
        cfg = TOPICS_CONFIG[res.name]
        print(f"  {res.name} (partitions={cfg['partitions']}, retention={cfg['retention_ms']}ms)")

    if not dry_run:
        admin.alter_configs(resources_clear)
        print("[STEP 1] Done. Waiting 10s for log cleaner to purge data...")
        time.sleep(10)
    else:
        print("[STEP 1] DRY RUN — skipped")

    # Step 2: 恢复原始 retention.ms
    print("\n[STEP 2] Restoring original retention.ms...")
    for topic_name, cfg in TOPICS_CONFIG.items():
        print(f"  {topic_name} -> {cfg['retention_ms']}ms")

    if not dry_run:
        for topic_name, cfg in TOPICS_CONFIG.items():
            res = ConfigResource(
                ConfigResourceType.TOPIC, topic_name,
                configs={"retention.ms": str(cfg["retention_ms"])}
            )
            admin.alter_configs([res])
        print("[STEP 2] Done.")
    else:
        print("[STEP 2] DRY RUN — skipped")

    admin.close()

    # Step 3: 验证
    print("\n[STEP 3] Verifying topic sizes (via consumer lag check)...")
    print("  Use: kafka-run-class.sh kafka.tools.GetOffsetShell --broker-list <server> --topic <topic>")
    print("  Or run: python -c \"from kafka import KafkaConsumer; ...\"")
    print()
    print("Cleanup complete.")


def cleanup_by_delete_recreate(bootstrap: str, dry_run: bool):
    """通过删除再重建 topic 来清除数据（需要 broker 开启 delete.topic.enable=true）"""
    print(f"[INFO] Connecting to Kafka: {bootstrap}")
    print(f"[INFO] Mode: {'DRY RUN' if dry_run else 'LIVE'}")
    print(f"[INFO] Strategy: Delete & Recreate topics")
    print()

    admin = KafkaAdminClient(bootstrap_servers=bootstrap)

    # Step 1: 删除所有 topic
    topic_names = list(TOPICS_CONFIG.keys())
    print("[STEP 1] Deleting topics...")
    for t in topic_names:
        print(f"  Deleting: {t}")
    if not dry_run:
        admin.delete_topics(topic_names, timeout_ms=DELETE_TIMEOUT_SEC * 1000)
        print(f"[STEP 1] Waiting {DELETE_TIMEOUT_SEC}s for deletion to complete...")
        time.sleep(DELETE_TIMEOUT_SEC)
    else:
        print("[STEP 1] DRY RUN — skipped")

    # Step 2: 重建所有 topic
    print("\n[STEP 2] Recreating topics...")
    new_topics = []
    for topic_name, cfg in TOPICS_CONFIG.items():
        configs = {
            "retention.ms": str(cfg["retention_ms"]),
        }
        if "max.message.bytes" in cfg:
            configs["max.message.bytes"] = str(cfg["max.message.bytes"])
        if "compression.type" in cfg:
            configs["compression.type"] = cfg["compression.type"]
        nt = NewTopic(
            name=topic_name,
            num_partitions=cfg["partitions"],
            replication_factor=cfg["replication_factor"],
            topic_configs=configs,
        )
        new_topics.append(nt)
        print(f"  Creating: {topic_name} (partitions={cfg['partitions']}, rf={cfg['replication_factor']})")

    if not dry_run:
        admin.create_topics(new_topics)
        time.sleep(RECREATE_WAIT_SEC)
        print("[STEP 2] Done.")
    else:
        print("[STEP 2] DRY RUN — skipped")

    admin.close()
    print("\nCleanup complete.")


def main():
    parser = argparse.ArgumentParser(description="清理 Kafka 实时数据采集模块 Topic 数据")
    parser.add_argument("--bootstrap-servers", default="192.168.88.134:9092",
                        help="Kafka 地址 (默认: 192.168.88.134:9092)")
    parser.add_argument("--dry-run", action="store_true",
                        help="只打印操作, 不实际执行")
    parser.add_argument("--strategy", choices=["retention", "delete-recreate"],
                        default="retention",
                        help="清理策略: retention=降低保留时间(温和), delete-recreate=删建topic(彻底)")
    args = parser.parse_args()

    if args.strategy == "retention":
        cleanup_by_retention(args.bootstrap_servers, args.dry_run)
    else:
        cleanup_by_delete_recreate(args.bootstrap_servers, args.dry_run)


if __name__ == "__main__":
    main()
