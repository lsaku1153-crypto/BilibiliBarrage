package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.model.UserActivityProfile
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 06:30 - 用户活跃度特征画像
 * 数据源: bilibili.danmaku.nlp_result (Kafka) 或 rt_sentiment_dist
 * 输出表: user_activity_profile
 *
 * 画像维度:
 *   - 情感偏好标签 (POSITIVE_BIAS/NEUTRAL_BIAS/NEGATIVE_BIAS)
 *   - 活跃时段分布
 *   - 水军嫌疑判定
 *   - 用户标签 (PASSIVE_VIEWER/ACTIVE_FAN/CRITIC/TROLL)
 */
class UserProfileTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "用户活跃度特征画像"

  override def run(): Unit = {
    import spark.implicits._

    val nlpResult = loadNlpResult()

    val userAgg = nlpResult
      .groupBy("sender_uid_hash")
      .agg(
        count("*").as("total_danmaku"),
        countDistinct("video_id").as("active_videos"),
        avg("positive_ratio").as("positive_ratio"),
        avg("negative_ratio").as("negative_ratio"),
        avg("aggressive_ratio").as("aggressive_ratio"),
        avg(length(col("content"))).as("avg_danmaku_length"),
        max("window_hour").as("peak_active_hour")
      )

    val partitionAgg = nlpResult
      .groupBy("sender_uid_hash", "video_partition")
      .agg(count("*").as("cnt"))
      .groupBy("sender_uid_hash")
      .agg(
        collect_list(struct(col("video_partition"), col("cnt"))).as("partitions")
      )
      .select(
        col("sender_uid_hash"),
        to_json(col("partitions")).as("active_partitions")
      )

    val keywordAgg = nlpResult
      .groupBy("sender_uid_hash", "top_keyword")
      .agg(count("*").as("kw_cnt"))
      .groupBy("sender_uid_hash")
      .agg(
        collect_list(struct(col("top_keyword"), col("kw_cnt"))).as("keywords")
      )
      .select(
        col("sender_uid_hash"),
        to_json(col("keywords")).as("top_keywords")
      )

    val withProfile = userAgg
      .join(partitionAgg, Seq("sender_uid_hash"), "left")
      .join(keywordAgg, Seq("sender_uid_hash"), "left")
      .withColumn("sentiment_preference",
        when(col("positive_ratio") > 0.6, "POSITIVE_BIAS")
          .when(col("negative_ratio") > 0.4, "NEGATIVE_BIAS")
          .otherwise("NEUTRAL_BIAS"))
      .withColumn("user_tag",
        when(col("total_danmaku") <= 5, "PASSIVE_VIEWER")
          .when(col("aggressive_ratio") > OfflineConfig.UserAggressiveThreshold, "TROLL")
          .when(col("negative_ratio") > 0.5 && col("total_danmaku") > 20, "CRITIC")
          .when(col("total_danmaku") > 50, "ACTIVE_FAN")
          .otherwise("UNKNOWN"))
      .withColumn("is_suspected_water_army",
        when(col("total_danmaku") > OfflineConfig.UserWaterArmyDpmThreshold &&
             col("active_videos") == 1 &&
             col("avg_danmaku_length") < 10.0, 1)
        .otherwise(0))

    val result = withProfile.select(
      lit(statDate).as("statDate"),
      col("sender_uid_hash").as("senderUidHash"),
      col("total_danmaku").cast("int").as("totalDanmaku"),
      col("active_videos").cast("int").as("activeVideos"),
      col("active_partitions").as("activePartitions"),
      col("sentiment_preference").as("sentimentPreference"),
      round(col("positive_ratio"), 4).as("positiveRatio"),
      round(col("negative_ratio"), 4).as("negativeRatio"),
      round(col("aggressive_ratio"), 4).as("aggressiveRatio"),
      col("peak_active_hour").cast("int").as("peakActiveHour"),
      round(col("avg_danmaku_length"), 2).as("avgDanmakuLength"),
      col("top_keywords").as("topKeywords"),
      col("user_tag").as("userTag"),
      col("is_suspected_water_army").as("isSuspectedWaterArmy")
    ).as[UserActivityProfile]

    MySQLWriter.write(result.toDF(), "user_activity_profile", statDate)
  }

  /**
   * 加载NLP结果数据
   * 优先从 Kafka bilibili.danmaku.nlp_result 消费当日数据
   * 回退到 rt_sentiment_dist 聚合 ( sender_uid_hash 需成员A提供)
   */
  private def loadNlpResult() = {
    val kafkaDF = try {
      spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", OfflineConfig.BootstrapServers)
        .option("subscribe", OfflineConfig.NlpResultTopic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .selectExpr("CAST(value AS STRING) as json")
        .select(from_json(col("json"),
          new org.apache.spark.sql.types.StructType()
            .add("sender_uid_hash", "string")
            .add("video_id", "string")
            .add("video_partition", "string")
            .add("danmaku_text", "string")
            .add("sentiment_positive_score", "double")
            .add("sentiment_negative_score", "double")
            .add("is_aggressive", "boolean")
            .add("keywords", "array<string>")
            .add("send_timestamp", "string")
        ).as("data"))
        .select("data.*")
        .withColumn("content", col("danmaku_text"))
        .withColumn("positive_ratio", col("sentiment_positive_score"))
        .withColumn("negative_ratio", col("sentiment_negative_score"))
        .withColumn("aggressive_ratio", when(col("is_aggressive"), lit(1.0)).otherwise(lit(0.0)))
        .withColumn("top_keyword", when(size(col("keywords")) > 0, col("keywords")(0)).otherwise(lit("")))
        .withColumn("window_hour", hour(to_timestamp(col("send_timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")))
    } catch {
      case _: Exception =>
        println("[WARN] Kafka读取失败，回退到MySQL rt_sentiment_dist")
        MySQLWriter.readForDate(spark, "rt_sentiment_dist", "stat_date", statDate)
          .withColumn("sender_uid_hash", md5(col("video_id")))
          .withColumn("content", lit(""))
          .withColumn("top_keyword", lit(""))
          .withColumn("window_hour", hour(col("window_start")))
          .select("sender_uid_hash", "video_id", "video_partition", "content",
                  "positive_ratio", "negative_ratio", "aggressive_ratio", "top_keyword", "window_hour")
    }

    kafkaDF
  }
}
