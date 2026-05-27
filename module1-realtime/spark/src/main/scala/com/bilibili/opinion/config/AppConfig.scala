package com.bilibili.opinion.config

import org.apache.spark.streaming.Seconds

/**
 * 全局配置常量 — 所有可调参数集中管理
 * 对应 BRD 4.1 各节的参数定义
 */
object AppConfig {

  // ==========================================
  // Kafka
  // ==========================================
  val BootstrapServers = "node1:9092"
  val RawTopic = "bilibili.danmaku.raw"
  val NlpResultTopic = "bilibili.danmaku.nlp_result"
  val AlarmTopic = "bilibili.danmaku.alarm"
  val HotwordsTopic = "bilibili.danmaku.hotwords"
  val VideoMetaTopic = "bilibili.video.meta"
  val ConsumerGroupId = "bilibili-opinion-spark-streaming"

  // ==========================================
  // Spark Streaming
  // ==========================================
  val BatchIntervalMs = 2000L
  val CheckpointDir = "/tmp/spark-checkpoint/bilibili-opinion"
  val MaxRatePerPartition = 10000

  // ==========================================
  // Python NLP Worker (Pipe)
  // ==========================================
  val PythonInterpreter = "python3"
  val PythonNlpWorkerPath = "./src/main/python/nlp_worker.py"
  val NlpWorkerPoolSize = 4
  val NlpBatchSize = 200
  val NlpTimeoutMs = 5000

  // ==========================================
  // Window Definitions (BRD 4.1.5.2)
  // ==========================================
  // Stream A: DPM
  val DpmWindowDuration = Seconds(60)
  val DpmSlideDuration = Seconds(2)

  // Stream B: Sentiment Distribution
  val SentimentWindowDuration = Seconds(30)
  val SentimentSlideDuration = Seconds(5)

  // Stream C: Hot Words
  val HotwordsWindowDuration = Seconds(10)
  val HotwordsSlideDuration = Seconds(2)

  // Stream D: Anomaly Detection
  val AnomalyWindowDuration = Seconds(10)
  val AnomalySlideDuration = Seconds(2)

  // Stream E: Partition Stats / UP Satisfaction / Water Army
  val PartitionWindowDuration = Seconds(300)
  val PartitionSlideDuration = Seconds(30)

  // Aggressive surge detection uses 30s window
  val AggressiveWindowDuration = Seconds(30)

  // ==========================================
  // Alarm Thresholds (BRD 4.1.3 & 4.1.5.1)
  // ==========================================
  val SentimentCrashThreshold = 0.60     // negative_ratio > 0.6 -> CRITICAL
  val SentimentCrashMinSamples = 10      // min danmaku count to trigger

  val DpmSpikeMultiplier = 5.0           // current DPM > 5x baseline -> HIGH
  val DpmSpikeMinSamples = 20

  val AggressiveSurgeThreshold = 0.30    // aggressive_ratio > 0.3 -> HIGH
  val AggressiveSurgeMinSamples = 30

  val SensitiveClusterThreshold = 5      // >= 5 sensitive keywords -> MEDIUM

  val WaterArmyDuplicateThreshold = 0.40 // duplicate_ratio > 0.4
  val WaterArmyDedupThreshold = 0.20     // sender_dedup_ratio < 0.2
  val WaterArmyMinSamples = 20           // min danmaku for detection

  // ==========================================
  // Fault Tolerance (BRD 4.1.5.4)
  // ==========================================
  val KafkaRetryMaxAttempts = 3
  val KafkaRetryIntervalsMs = Seq(100L, 500L, 2000L)
  val SqliteBufferPath = "/tmp/bilibili-opinion-buffer/buffer.db"
  val RecoveryScanIntervalMs = 30000L
  val DeadLetterMaxAgeMs = 86400000L

  // ==========================================
  // MySQL
  // ==========================================
  val MysqlUrl = "jdbc:mysql://localhost:3306/bilibili_opinion?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=utf8mb4"
  val MysqlUser = "root"
  val MysqlPassword = ""
  val MysqlBatchSize = 500

  // ==========================================
  // Text Preprocessing
  // ==========================================
  val EmojiPlaceholder = "[EMOJI]"
  val MinMeaningfulLength = 2

  // ==========================================
  // Hot Words
  // ==========================================
  val HotWordsTopN = 20

  // ==========================================
  // UP Satisfaction Formula Weights (BRD 4.1.3 Metric 7)
  // ==========================================
  val SatisfactionWeightPositive = 0.5
  val SatisfactionWeightAggressive = 0.3
  val SatisfactionWeightActive = 0.2

  // ==========================================
  // Burst Video (Metric 8)
  // ==========================================
  val BurstVideoTopN = 20
  val BurstBaselineWindowMinutes = 30

  // ==========================================
  // Quality Score (Metric 12)
  // ==========================================
  val QualityMeaninglessSet: Set[String] = Set(
    "打卡", "2333", "233", "前方高能", "666", "6666", "来了", "第一", "前排"
  )
}
