package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 04:30 - Danmaku-Engagement Link Analysis
 * Source: rt_sentiment_dist + video meta (likes/coins/collects)
 * Output: danmaku_engagement_link
 */
class EngagementLinkTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "Danmaku-Engagement Link Analysis"

  override def run(): Unit = {
    import spark.implicits._

    val rtSentiment = MySQLWriter.read(spark, "rt_sentiment_dist")
      .filter(to_date(col("window_start")) === statDate)
      .filter(col("window_type") === "30s")

    val videoMeta = loadVideoMeta()

    val sentimentAgg = rtSentiment
      .groupBy("video_id", "video_title", "video_partition", "up_id", "up_name")
      .agg(
        sum("total_danmaku").as("danmaku_count"),
        avg("positive_ratio").as("positive_ratio"),
        avg("sentiment_index").as("sentiment_index")
      )

    val joined = sentimentAgg
      .join(videoMeta, Seq("video_id"), "left")
      .withColumn("like_per_danmaku",
        when(col("danmaku_count") > 0, (col("like_count") / col("danmaku_count")).cast("decimal(8,4)"))
        .otherwise(lit(null)))
      .withColumn("coin_per_danmaku",
        when(col("danmaku_count") > 0, (col("coin_count") / col("danmaku_count")).cast("decimal(8,4)"))
        .otherwise(lit(null)))
      .withColumn("engagement_anomaly",
        when(col("positive_ratio") > 0.60 && col("like_per_danmaku") < 0.10, 1)
          .when(col("positive_ratio") > 0.60 && col("coin_per_danmaku") < 0.01, 1)
          .otherwise(0))
      .withColumn("anomaly_reason",
        when(col("engagement_anomaly") === 1,
          concat(lit("high positive ratio "), round(col("positive_ratio") * 100, 1), lit("%, low engagement")))
        .otherwise(lit(null)))

    val result = joined.dropDuplicates("video_id").select(
      lit(statDate).as("stat_date"),
      col("video_id"),
      col("video_title"),
      col("video_partition"),
      col("up_id"),
      col("up_name"),
      col("danmaku_count").cast("int"),
      round(col("positive_ratio"), 4).as("positive_ratio"),
      round(col("sentiment_index"), 2).as("sentiment_index"),
      coalesce(col("like_count"), lit(0)).cast("int").as("like_count"),
      coalesce(col("coin_count"), lit(0)).cast("int").as("coin_count"),
      coalesce(col("collect_count"), lit(0)).cast("int").as("collect_count"),
      coalesce(col("share_count"), lit(0)).cast("int").as("share_count"),
      coalesce(col("view_count"), lit(0)).cast("int").as("view_count"),
      col("like_per_danmaku"),
      col("coin_per_danmaku"),
      col("engagement_anomaly"),
      col("anomaly_reason")
    )

    MySQLWriter.write(result, "danmaku_engagement_link", statDate)
  }

  private def loadVideoMeta() = {
    import spark.implicits._
    // Read video engagement metadata from Kafka topic via Spark
    try {
      spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", com.bilibili.opinion.offline.config.OfflineConfig.BootstrapServers)
        .option("subscribe", "bilibili.video.meta")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("kafkaConsumer.pollTimeoutMs", "10000")
        .load()
        .selectExpr("CAST(value AS STRING) as json")
        .select(
          org.apache.spark.sql.functions.get_json_object($"json", "$.video_id").as("video_id"),
          org.apache.spark.sql.functions.get_json_object($"json", "$.like_count").cast("int").as("like_count"),
          org.apache.spark.sql.functions.get_json_object($"json", "$.coin_count").cast("int").as("coin_count"),
          org.apache.spark.sql.functions.get_json_object($"json", "$.favorite_count").cast("int").as("collect_count"),
          org.apache.spark.sql.functions.get_json_object($"json", "$.share_count").cast("int").as("share_count"),
          org.apache.spark.sql.functions.get_json_object($"json", "$.view_count").cast("int").as("view_count")
        )
    } catch {
      case _: Exception =>
        // Fallback: empty DataFrame if Kafka unavailable
        Seq.empty[(String, Int, Int, Int, Int, Int)]
          .toDF("video_id", "like_count", "coin_count", "collect_count", "share_count", "view_count")
    }
  }
}