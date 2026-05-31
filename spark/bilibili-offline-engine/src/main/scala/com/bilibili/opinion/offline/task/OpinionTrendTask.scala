package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.model.OpinionTrendHistory
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * 03:00 - 多视频历史情感走势对比
 * 数据源: rt_sentiment_dist (成员A实时表)
 * 输出表: opinion_trend_history
 */
class OpinionTrendTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "多视频历史情感走势对比"

  override def run(): Unit = {
    import spark.implicits._

    val rtSentiment = MySQLWriter.read(spark, "rt_sentiment_dist")
      .filter(to_date(col("window_start")) === statDate)
      .filter(col("window_type") === "30s")

    val rtDpm = MySQLWriter.read(spark, "rt_dpm_stats")
      .filter(to_date(col("window_start")) === statDate)

    val today = rtSentiment
      .groupBy("video_id", "video_title", "video_partition", "up_id", "up_name")
      .agg(
        sum("total_danmaku").as("total_danmaku"),
        avg("positive_ratio").as("positive_ratio"),
        avg("neutral_ratio").as("neutral_ratio"),
        avg("negative_ratio").as("negative_ratio"),
        avg("sentiment_index").as("sentiment_index"),
        avg("aggressive_ratio").as("aggressive_ratio")
      )

    val dpmAgg = rtDpm
      .groupBy("video_id")
      .agg(
        avg("dpm").as("dpm_daily_avg"),
        max("dpm").as("dpm_peak")
      )

    val trend7d = loadTrendWindow(7)
    val trend30d = loadTrendWindow(30)

    val result = today
      .join(dpmAgg, Seq("video_id"), "left")
      .join(trend7d, Seq("video_id"), "left")
      .join(trend30d, Seq("video_id"), "left")
      .select(
        lit(statDate).as("statDate"),
        col("video_id").as("videoId"),
        col("video_title").as("videoTitle"),
        col("video_partition").as("videoPartition"),
        col("up_id").as("upId"),
        col("up_name").as("upName"),
        col("total_danmaku").cast("int").as("totalDanmaku"),
        round(col("positive_ratio"), 4).as("positiveRatio"),
        round(col("neutral_ratio"), 4).as("neutralRatio"),
        round(col("negative_ratio"), 4).as("negativeRatio"),
        round(col("sentiment_index"), 2).as("sentimentIndex"),
        round(col("dpm_daily_avg"), 2).as("dpmDailyAvg"),
        col("dpm_peak").cast("int").as("dpmPeak"),
        col("trend_7d").as("trend7d"),
        col("trend_30d").as("trend30d")
      )
      .as[OpinionTrendHistory]

    MySQLWriter.write(result.toDF(), "opinion_trend_history", statDate)
  }

  private def loadTrendWindow(days: Int): DataFrame = {
    val startDate = daysAgo(days)
    val df = MySQLWriter.read(spark, "rt_sentiment_dist")
      .filter(to_date(col("window_start")) >= startDate && to_date(col("window_start")) <= statDate)
      .groupBy("video_id")
      .agg(
        (avg("sentiment_index") - avg(when(to_date(col("window_start")) === statDate, col("sentiment_index")))).as(s"trend_${days}d")
      )
    df
  }
}
