"""
Kafka 生产者封装 — 将弹幕JSON发送到 bilibili.danmaku.raw
"""
import logging
import time
from typing import Optional

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError
    HAS_KAFKA = True
except ImportError:
    HAS_KAFKA = False

from config import CrawlerConfig

logger = logging.getLogger("bilibili-crawler.kafka")


class KafkaWriter:
    """Kafka 生产者, 支持批量发送和容错"""

    def __init__(self, config: CrawlerConfig):
        if not HAS_KAFKA:
            raise ImportError("kafka-python not installed. Run: pip install kafka-python")

        self._topic = config.kafka_topic_raw
        self._producer = KafkaProducer(
            bootstrap_servers=config.kafka_bootstrap_servers,
            api_version=(2, 5, 0),
            acks=config.kafka_acks,
            compression_type=config.kafka_compression,
            batch_size=config.kafka_batch_size,
            linger_ms=config.kafka_linger_ms,
            value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else v,
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            # 连接超时 & 重连
            max_block_ms=10000,
            request_timeout_ms=10000,
        )
        self._meta_topic = "bilibili.video.meta"
        self._meta_producer = KafkaProducer(
            bootstrap_servers=config.kafka_bootstrap_servers,
            api_version=(2, 5, 0),
            acks=config.kafka_acks,
            compression_type=config.kafka_compression,
            batch_size=16384,
            linger_ms=5,
            value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else v,
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            max_block_ms=10000,
            request_timeout_ms=10000,
        )
        logger.info("KafkaWriter connected to %s, topics=%s+%s",
                    config.kafka_bootstrap_servers, self._topic, self._meta_topic)

    def send(self, key: str, value: str):
        """发送单条弹幕 JSON (异步, 批量发送)"""
        self._producer.send(self._topic, key=key, value=value)

    def send_batch(self, messages: list[tuple[str, str]], flush_every: int = 500):
        """批量发送, 每 flush_every 条 flush 一次以防内存堆积"""
        for i, (key, value) in enumerate(messages):
            self._producer.send(self._topic, key=key, value=value)
            if (i + 1) % flush_every == 0:
                self._producer.flush()
        self._producer.flush()

    def send_video_meta(self, video_id: str, meta_json: str):
        self._meta_producer.send(self._meta_topic, key=video_id, value=meta_json)

    def flush(self):
        self._producer.flush()
        self._meta_producer.flush()

    def close(self):
        self._producer.flush()
        self._producer.close(timeout=10)
        self._meta_producer.flush()
        self._meta_producer.close(timeout=10)
        logger.info("KafkaWriter closed")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
