package com.bilibili.opinion.config

/**
 * 全局配置 — 从 application.properties 加载, 支持多级覆盖
 * ============================================================
 * 加载优先级 (高->低):
 *   1. 环境变量       (KAFKA_BOOTSTRAP_SERVERS)
 *   2. JVM 系统属性   (-Dkafka.bootstrap.servers=...)
 *   3. application.properties (classpath)
 *   4. 代码默认值
 *
 * 对应 BRD 4.1 各节的参数定义。
 * 所有字段使用 lazy val 以确保在 Driver/Executor 各自的 classpath 上延迟加载。
 */
object AppConfig {

  // ---- 内部: 加载 properties 文件 ----
  private lazy val props: java.util.Properties = {
    val p = new java.util.Properties()
    val stream = getClass.getClassLoader.getResourceAsStream("application.properties")
    if (stream != null) {
      try { p.load(stream) }
      finally { stream.close() }
    }
    p
  }

  /**
   * 按优先级读取配置值
   * @param key   properties 文件中的 key (如 kafka.bootstrap.servers)
   * @param default  代码默认值
   */
  private def get(key: String, default: String): String = {
    // 1. 环境变量 (点->下划线, 全大写)
    val envKey = key.replace('.', '_').toUpperCase
    val envVal = System.getenv(envKey)
    if (envVal != null && envVal.nonEmpty) return envVal

    // 2. JVM 系统属性
    val sysVal = System.getProperty(key)
    if (sysVal != null && sysVal.nonEmpty) return sysVal

    // 3. properties 文件
    val propVal = props.getProperty(key)
    if (propVal != null && propVal.nonEmpty) return propVal

    // 4. 默认值
    default
  }

  private def getInt(key: String, default: Int): Int =
    get(key, default.toString).toInt
  private def getLong(key: String, default: Long): Long =
    get(key, default.toString).toLong
  private def getDouble(key: String, default: Double): Double =
    get(key, default.toString).toDouble

  // ============================================================
  // Kafka
  // ============================================================
  lazy val BootstrapServers: String =
    get("kafka.bootstrap.servers", "node1:9092")
  lazy val RawTopic: String =
    get("kafka.topic.raw", "bilibili.danmaku.raw")
  lazy val NlpResultTopic: String =
    get("kafka.topic.nlp.result", "bilibili.danmaku.nlp_result")
  lazy val AlarmTopic: String =
    get("kafka.topic.alarm", "bilibili.danmaku.alarm")
  lazy val HotwordsTopic: String =
    get("kafka.topic.hotwords", "bilibili.danmaku.hotwords")
  lazy val VideoMetaTopic: String =
    get("kafka.topic.video.meta", "bilibili.video.meta")
  lazy val ConsumerGroupId: String =
    get("kafka.consumer.group.id", "bilibili-opinion-spark-streaming")

  // ============================================================
  // Spark Streaming
  // ============================================================
  lazy val SparkMaster: String =
    get("spark.master", "local[*]")
  lazy val BatchIntervalMs: Long =
    getLong("spark.batch.interval.ms", 2000L)
  lazy val CheckpointDir: String =
    get("spark.checkpoint.dir", "/tmp/spark-checkpoint/bilibili-opinion")
  lazy val MaxRatePerPartition: Int =
    getInt("spark.max.rate.per.partition", 10000)

  // ============================================================
  // Python NLP Worker (Pipe)
  // ============================================================
  lazy val PythonInterpreter: String =
    get("python.interpreter", "python3")
  lazy val PythonNlpWorkerPath: String =
    get("python.nlp.worker.path", "./src/main/python/nlp_worker.py")
  lazy val NlpWorkerPoolSize: Int =
    getInt("python.nlp.worker.pool.size", 4)
  lazy val NlpBatchSize: Int =
    getInt("python.nlp.batch.size", 200)
  lazy val NlpTimeoutMs: Int =
    getInt("python.nlp.timeout.ms", 5000)

  // ============================================================
  // Window Durations in seconds (BRD 4.1.5.2)
  // 调用方通过 org.apache.spark.streaming.Seconds(n) 转换为 Duration
  // ============================================================
  lazy val DpmWindowDuration: Long =
    getLong("window.dpm.duration", 60)
  lazy val DpmSlideDuration: Long =
    getLong("window.dpm.slide", 2)

  lazy val SentimentWindowDuration: Long =
    getLong("window.sentiment.duration", 30)
  lazy val SentimentSlideDuration: Long =
    getLong("window.sentiment.slide", 6)

  lazy val HotwordsWindowDuration: Long =
    getLong("window.hotwords.duration", 10)
  lazy val HotwordsSlideDuration: Long =
    getLong("window.hotwords.slide", 2)

  lazy val AnomalyWindowDuration: Long =
    getLong("window.anomaly.duration", 10)
  lazy val AnomalySlideDuration: Long =
    getLong("window.anomaly.slide", 2)

  lazy val PartitionWindowDuration: Long =
    getLong("window.partition.duration", 300)
  lazy val PartitionSlideDuration: Long =
    getLong("window.partition.slide", 30)

  lazy val AggressiveWindowDuration: Long =
    getLong("window.aggressive.duration", 30)

  // ============================================================
  // Alarm Thresholds (BRD 4.1.3 & 4.1.5.1)
  // ============================================================
  lazy val SentimentCrashThreshold: Double =
    getDouble("alarm.sentiment.crash.threshold", 0.60)
  lazy val SentimentCrashMinSamples: Int =
    getInt("alarm.sentiment.crash.min.samples", 10)

  lazy val DpmSpikeMultiplier: Double =
    getDouble("alarm.dpm.spike.multiplier", 5.0)
  lazy val DpmSpikeMinSamples: Int =
    getInt("alarm.dpm.spike.min.samples", 20)

  lazy val AggressiveSurgeThreshold: Double =
    getDouble("alarm.aggressive.surge.threshold", 0.30)
  lazy val AggressiveSurgeMinSamples: Int =
    getInt("alarm.aggressive.surge.min.samples", 30)

  lazy val SensitiveClusterThreshold: Int =
    getInt("alarm.sensitive.cluster.threshold", 5)

  lazy val WaterArmyDuplicateThreshold: Double =
    getDouble("alarm.water.army.duplicate.threshold", 0.40)
  lazy val WaterArmyDedupThreshold: Double =
    getDouble("alarm.water.army.dedup.threshold", 0.20)
  lazy val WaterArmyMinSamples: Int =
    getInt("alarm.water.army.min.samples", 20)

  // ============================================================
  // Fault Tolerance (BRD 4.1.5.4)
  // ============================================================
  lazy val KafkaRetryMaxAttempts: Int =
    getInt("fault.kafka.retry.max.attempts", 3)
  lazy val KafkaRetryIntervalsMs: Seq[Long] =
    get("fault.kafka.retry.intervals.ms", "100,500,2000")
      .split(",").map(_.trim.toLong).toSeq
  lazy val SqliteBufferPath: String =
    get("fault.sqlite.buffer.path", "/tmp/bilibili-opinion-buffer/buffer.db")
  lazy val RecoveryScanIntervalMs: Long =
    getLong("fault.recovery.scan.interval.ms", 30000L)
  lazy val DeadLetterMaxAgeMs: Long =
    getLong("fault.dead.letter.max.age.ms", 86400000L)

  // ============================================================
  // MySQL
  // ============================================================
  lazy val MysqlHost: String =
    get("mysql.host", "node1")
  lazy val MysqlPort: Int =
    getInt("mysql.port", 3306)
  lazy val MysqlDatabase: String =
    get("mysql.database", "bilibili_opinion")
  lazy val MysqlUser: String =
    get("mysql.user", "root")
  lazy val MysqlPassword: String =
    get("mysql.password", "123456")
  lazy val MysqlBatchSize: Int =
    getInt("mysql.batch.size", 500)

  lazy val MysqlUrl: String =
    s"jdbc:mysql://${MysqlHost}:${MysqlPort}/${MysqlDatabase}?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=utf8mb4"

  // ============================================================
  // Text Preprocessing
  // ============================================================
  lazy val EmojiPlaceholder: String =
    get("text.emoji.placeholder", "[EMOJI]")
  lazy val MinMeaningfulLength: Int =
    getInt("text.min.meaningful.length", 2)

  // ============================================================
  // Hot Words
  // ============================================================
  lazy val HotWordsTopN: Int =
    getInt("hotwords.top.n", 20)

  // ============================================================
  // UP Satisfaction Formula Weights (BRD 4.1.3 Metric 7)
  // ============================================================
  lazy val SatisfactionWeightPositive: Double =
    getDouble("satisfaction.weight.positive", 0.5)
  lazy val SatisfactionWeightAggressive: Double =
    getDouble("satisfaction.weight.aggressive", 0.3)
  lazy val SatisfactionWeightActive: Double =
    getDouble("satisfaction.weight.active", 0.2)

  // ============================================================
  // Burst Video (Metric 8)
  // ============================================================
  lazy val BurstVideoTopN: Int =
    getInt("burst.video.top.n", 20)
  lazy val BurstBaselineWindowMinutes: Int =
    getInt("burst.baseline.window.minutes", 30)

  // ============================================================
  // Quality Score (Metric 12)
  // ============================================================
  lazy val QualityMeaninglessSet: Set[String] = Set(
    "打卡", "2333", "233", "前方高能", "666", "6666", "来了", "第一", "前排"
  )
}
