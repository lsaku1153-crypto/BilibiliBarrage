package com.bilibili.opinion.offline.config

/**
 * 离线分析引擎全局配置
 * 加载优先级: 环境变量 > JVM系统属性 > application.properties > 代码默认值
 */
object OfflineConfig {

  private lazy val props: java.util.Properties = {
    val p = new java.util.Properties()
    val stream = getClass.getClassLoader.getResourceAsStream("offline.properties")
    if (stream != null) {
      try { p.load(stream) }
      finally { stream.close() }
    }
    p
  }

  private def get(key: String, default: String): String = {
    val envKey = key.replace('.', '_').toUpperCase
    val envVal = System.getenv(envKey)
    if (envVal != null && envVal.nonEmpty) return envVal
    val sysVal = System.getProperty(key)
    if (sysVal != null && sysVal.nonEmpty) return sysVal
    val propVal = props.getProperty(key)
    if (propVal != null && propVal.nonEmpty) return propVal
    default
  }

  private def getInt(key: String, default: Int): Int = get(key, default.toString).toInt
  private def getLong(key: String, default: Long): Long = get(key, default.toString).toLong
  private def getDouble(key: String, default: Double): Double = get(key, default.toString).toDouble

  // ============================================================
  // MySQL (连接bilibili_opinion库, 与collector共用)
  // ============================================================
  lazy val MysqlHost: String = get("mysql.host", "node1")
  lazy val MysqlPort: Int = getInt("mysql.port", 3306)
  lazy val MysqlDatabase: String = get("mysql.database", "bilibili_opinion")
  lazy val MysqlUser: String = get("mysql.user", "root")
  lazy val MysqlPassword: String = get("mysql.password", "")

  lazy val MysqlUrl: String =
    s"jdbc:mysql://${MysqlHost}:${MysqlPort}/${MysqlDatabase}?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&characterEncoding=utf8mb4"

  // ============================================================
  // Kafka
  // ============================================================
  lazy val BootstrapServers: String = get("kafka.bootstrap.servers", "node1:9092")
  lazy val NlpResultTopic: String = get("kafka.topic.nlp.result", "bilibili.danmaku.nlp_result")

  // ============================================================
  // Spark
  // ============================================================
  lazy val SparkAppName: String = get("spark.app.name", "BilibiliOfflineAnalysis")
  lazy val SparkMaster: String = get("spark.master", "local[*]")

  // ============================================================
  // 离线任务参数
  // ============================================================
  lazy val StatDate: String = get("offline.stat.date", "")
  lazy val OutputBatchSize: Int = getInt("offline.output.batch.size", 500)

  // ============================================================
  // ALS推荐参数
  // ============================================================
  lazy val AlsRank: Int = getInt("als.rank", 50)
  lazy val AlsIterations: Int = getInt("als.iterations", 20)
  lazy val AlsLambda: Double = getDouble("als.lambda", 0.1)
  lazy val AlsAlpha: Double = getDouble("als.alpha", 0.5)
  lazy val AlsBeta: Double = getDouble("als.beta", 0.3)
  lazy val AlsGamma: Double = getDouble("als.gamma", 0.2)
  lazy val AlsTopN: Int = getInt("als.top.n", 30)
  lazy val HybridTopN: Int = getInt("hybrid.top.n", 20)

  // ============================================================
  // 健康度评分阈值
  // ============================================================
  lazy val HealthHealthyThreshold: Double = getDouble("health.healthy.threshold", 75.0)
  lazy val HealthNormalThreshold: Double = getDouble("health.normal.threshold", 50.0)
  lazy val HealthRiskThreshold: Double = getDouble("health.risk.threshold", 30.0)

  lazy val ChurnHealthDropPct: Double = getDouble("churn.health.drop.pct", 15.0)
  lazy val ChurnDpmDropPct: Double = getDouble("churn.dpm.drop.pct", 30.0)

  // ============================================================
  // 分区排行榜权重
  // ============================================================
  lazy val PartitionWeightSatisfaction: Double = getDouble("partition.weight.satisfaction", 0.4)
  lazy val PartitionWeightDpmGrowth: Double = getDouble("partition.weight.dpm.growth", 0.3)
  lazy val PartitionWeightQuality: Double = getDouble("partition.weight.quality", 0.3)

  // ============================================================
  // 用户画像标签阈值
  // ============================================================
  lazy val UserAggressiveThreshold: Double = getDouble("user.aggressive.threshold", 0.3)
  lazy val UserWaterArmyDpmThreshold: Int = getInt("user.water.army.dpm.threshold", 50)
}
