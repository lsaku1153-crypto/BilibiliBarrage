#!/bin/bash
# ============================================================
# Kafka Topic 诊断脚本 - 验证Topic配置
# 用法: bash describe-topics.sh
# ============================================================

KAFKA_HOME=${KAFKA_HOME:-/opt/kafka}
BOOTSTRAP_SERVER=${BOOTSTRAP_SERVER:-node1:9092}

TOPICS=(
  "bilibili.danmaku.raw"
  "bilibili.danmaku.nlp_result"
  "bilibili.danmaku.alarm"
  "bilibili.video.meta"
  "bilibili.danmaku.hotwords"
)

echo "============================================"
echo "  Kafka Topic Configuration Report"
echo "  Server: $BOOTSTRAP_SERVER"
echo "  Time:   $(date '+%Y-%m-%d %H:%M:%S')"
echo "============================================"

for topic in "${TOPICS[@]}"; do
  echo ""
  echo "--- Topic: $topic ---"
  $KAFKA_HOME/bin/kafka-topics.sh --describe \
    --bootstrap-server $BOOTSTRAP_SERVER \
    --topic "$topic" 2>/dev/null || echo "  [WARN] Topic not found"
done

echo ""
echo "============================================"
echo "  Consumer Group Status"
echo "============================================"
$KAFKA_HOME/bin/kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP_SERVER \
  --group bilibili-opinion-spark-streaming --describe 2>/dev/null || \
  echo "  Consumer group not active yet (expected before Spark launch)"
