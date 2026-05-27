#!/usr/bin/env python3
"""
B站弹幕 NLP Worker — Spark Streaming Pipe 子进程入口
======================================================
通过 stdin 接收 JSON 行 (每行一条弹幕), 经 NLP 管线处理后,
将结果 JSON 行写入 stdout, 供 Scala NlpPipeline 读取。

对应 BRD NLP 管线 Step 1-7 的完整 Python 实现。
使用 -u 参数启动: python3 -u nlp_worker.py (无缓冲)

测试: echo '{"danmaku_id":"t1","video_id":"BVxxx","danmaku_text":"这一段讲得太好了!"}' | python nlp_worker.py
"""
import sys
import json
import time
from datetime import datetime, timezone

from preprocess import clean_text, is_meaningful
from segmenter import Segmenter
from sentiment import SentimentAnalyzer
from aggression import AggressionDetector
from keywords import KeywordExtractor
from config import STOP_WORDS


def process_danmaku(dm: dict, segmenter, analyzer, detector, extractor) -> dict:
    """处理单条弹幕, 执行完整NLP管线, 返回结果dict"""
    t_start = time.time()

    text_raw = dm.get("danmaku_text", "")
    video_id = dm.get("video_id", "")
    video_partition = dm.get("video_partition", "")
    up_id = dm.get("up_id", 0)
    up_name = dm.get("up_name", "")
    video_time = dm.get("video_time", 0.0)
    send_timestamp = dm.get("send_timestamp", "")
    sender_uid_hash = dm.get("sender_uid_hash", "")

    # Step 1: 文本预处理
    text_clean = clean_text(text_raw)

    # 无意义文本 -> 快速路径, 返回NEUTRAL
    if not is_meaningful(text_clean):
        t_end = time.time()
        return _empty_result(dm, int((t_end - t_start) * 1000))

    # Step 2-3: Jieba分词 + 词性标注
    words, pos_tags = segmenter.segment(text_clean)

    # Step 3: 去停用词
    filtered = [w for w in words if w not in STOP_WORDS and len(w.strip()) >= 1]

    # Step 4: SnowNLP情感三分类
    sentiment_result = analyzer.analyze(text_clean)

    # Step 5: 攻击性言论检测
    is_aggressive, categories = detector.detect(text_clean, filtered, sentiment_result)

    # Step 6: 关键词提取
    keywords = extractor.extract(filtered, pos_tags)

    # Step 7: 组装结果
    t_end = time.time()
    latency_ms = int((t_end - t_start) * 1000)
    nlp_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + \
             f"{int(datetime.now(timezone.utc).microsecond / 1000):03d}Z"

    return {
        "danmaku_id": dm["danmaku_id"],
        "video_id": video_id,
        "video_partition": video_partition,
        "up_id": up_id,
        "up_name": up_name,
        "danmaku_text": text_raw,
        "video_time": video_time,
        "send_timestamp": send_timestamp,
        "sender_uid_hash": sender_uid_hash,
        "nlp_timestamp": nlp_ts,
        "nlp_latency_ms": latency_ms,
        "segmented_text": filtered,
        "sentiment_label": sentiment_result["label"],
        "sentiment_positive_score": sentiment_result["positive"],
        "sentiment_neutral_score": sentiment_result["neutral"],
        "sentiment_negative_score": sentiment_result["negative"],
        "emotion_category": sentiment_result["emotion"],
        "keywords": keywords,
        "is_aggressive": is_aggressive,
        "is_spam": categories["spam_suspect"],
        "contains_sensitive": len(categories["sensitive"]) > 0,
        "sensitive_categories": categories["sensitive"]
    }


def _empty_result(dm: dict, latency_ms: int) -> dict:
    """空结果 (无意义文本跳过NLP)"""
    return {
        "danmaku_id": dm["danmaku_id"],
        "video_id": dm.get("video_id", ""),
        "video_partition": dm.get("video_partition", ""),
        "up_id": dm.get("up_id", 0),
        "up_name": dm.get("up_name", ""),
        "danmaku_text": dm.get("danmaku_text", ""),
        "video_time": dm.get("video_time", 0.0),
        "send_timestamp": dm.get("send_timestamp", ""),
        "sender_uid_hash": dm.get("sender_uid_hash", ""),
        "nlp_timestamp": datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.") + "000Z",
        "nlp_latency_ms": latency_ms,
        "segmented_text": [],
        "sentiment_label": "NEUTRAL",
        "sentiment_positive_score": 0.0,
        "sentiment_neutral_score": 1.0,
        "sentiment_negative_score": 0.0,
        "emotion_category": "无情感",
        "keywords": [],
        "is_aggressive": False,
        "is_spam": False,
        "contains_sensitive": False,
        "sensitive_categories": []
    }


def main():
    """stdin->stdout NLP Worker 主循环"""
    # 初始化 NLP 组件 (只初始化一次, 复用实例)
    segmenter = Segmenter()
    analyzer = SentimentAnalyzer()
    detector = AggressionDetector()
    extractor = KeywordExtractor()

    # 向父进程发送 ready 信号 (便于健康检查)
    sys.stderr.write("[nlp_worker] Ready\n")
    sys.stderr.flush()

    line_count = 0
    error_count = 0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue

        try:
            dm = json.loads(line)
        except json.JSONDecodeError:
            error_count += 1
            if error_count % 1000 == 0:
                sys.stderr.write(f"[nlp_worker] JSON decode errors: {error_count}\n")
                sys.stderr.flush()
            continue

        try:
            result = process_danmaku(dm, segmenter, analyzer, detector, extractor)
        except Exception as e:
            error_count += 1
            sys.stderr.write(f"[nlp_worker] Processing error: {e}\n")
            sys.stderr.flush()
            result = _empty_result(dm, 0)

        # 输出 JSON 行到 stdout
        sys.stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
        sys.stdout.flush()

        line_count += 1
        if line_count % 5000 == 0:
            sys.stderr.write(
                f"[nlp_worker] Processed {line_count} lines, errors: {error_count}\n"
            )
            sys.stderr.flush()

    sys.stderr.write(
        f"[nlp_worker] Shutting down. Total: {line_count}, Errors: {error_count}\n"
    )
    sys.stderr.flush()


if __name__ == "__main__":
    main()
