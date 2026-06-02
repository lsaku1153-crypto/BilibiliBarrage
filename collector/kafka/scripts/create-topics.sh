#!/bin/bash
# ============================================================
# B站弹幕情感分析平台 - Kafka Topic 创建脚本
# 对应 BRD 4.1.1 节 Topic 设计
# 用法: bash create-topics.sh
# ============================================================

KAFKA_HOME=${KAFKA_HOME:-/opt/kafka}
BOOTSTRAP_SERVER=${BOOTSTRAP_SERVER:-node1:9092}

echo "============================================"
echo "  Bilibili Opinion Platform - Topic Setup"
echo "  Bootstrap Server: $BOOTSTRAP_SERVER"
echo "============================================"

# ------------------------------------------
# Topic 1: bilibili.danmaku.raw
# 全量弹幕原始数据流, 64分区, 1副本
# ------------------------------------------
echo ""
echo "[1/5] Creating bilibili.danmaku.raw ..."
$KAFKA_HOME/bin/kafka-topics.sh --create \
  --bootstrap-server $BOOTSTRAP_SERVER \
  --topic bilibili.danmaku.raw \
  --partitions 64 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --config max.message.bytes=1048576 \
  --config compression.type=snappy \
  --if-not-exists

# ------------------------------------------
# Topic 2: bilibili.danmaku.nlp_result
# NLP情感分析结果流, 32分区, 1副本
# ------------------------------------------
echo ""
echo "[2/5] Creating bilibili.danmaku.nlp_result ..."
$KAFKA_HOME/bin/kafka-topics.sh --create \
  --bootstrap-server $BOOTSTRAP_SERVER \
  --topic bilibili.danmaku.nlp_result \
  --partitions 32 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --config max.message.bytes=1048576 \
  --if-not-exists

# ------------------------------------------
# Topic 3: bilibili.danmaku.alarm
# 舆情异常报警事件流, 8分区, 1副本
# ------------------------------------------
echo ""
echo "[3/5] Creating bilibili.danmaku.alarm ..."
$KAFKA_HOME/bin/kafka-topics.sh --create \
  --bootstrap-server $BOOTSTRAP_SERVER \
  --topic bilibili.danmaku.alarm \
  --partitions 8 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --config max.message.bytes=5242880 \
  --if-not-exists

# ------------------------------------------
# Topic 4: bilibili.video.meta
# 视频元数据变更流, 4分区, 1副本
# ------------------------------------------
echo ""
echo "[4/5] Creating bilibili.video.meta ..."
$KAFKA_HOME/bin/kafka-topics.sh --create \
  --bootstrap-server $BOOTSTRAP_SERVER \
  --topic bilibili.video.meta \
  --partitions 4 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --if-not-exists

# ------------------------------------------
# Topic 5: bilibili.danmaku.hotwords
# 高频热词统计结果流, 16分区, 1副本
# ------------------------------------------
echo ""
echo "[5/5] Creating bilibili.danmaku.hotwords ..."
$KAFKA_HOME/bin/kafka-topics.sh --create \
  --bootstrap-server $BOOTSTRAP_SERVER \
  --topic bilibili.danmaku.hotwords \
  --partitions 16 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --if-not-exists

echo ""
echo "============================================"
echo "  All topics created. Verifying..."
echo "============================================"
$KAFKA_HOME/bin/kafka-topics.sh --list \
  --bootstrap-server $BOOTSTRAP_SERVER \
  | grep bilibili

echo ""
echo "Done. Use describe-topics.sh to see details."
