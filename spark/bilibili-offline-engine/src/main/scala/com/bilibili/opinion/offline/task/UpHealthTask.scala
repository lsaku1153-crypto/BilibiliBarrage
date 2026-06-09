package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 03:30 - UP主粉丝情感健康度趋势
 * 数据源: rt_up_sentiment_index, rt_dpm_stats
 * 输出表: up_health_daily
 */
class UpHealthTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "UP主粉丝情感健康度趋势"

  override def run(): Unit = {
    import spark.implicits._

    val rtUp = MySQLWriter.read(spark, "rt_up_sentiment_index")
      .filter(to_date(col("window_end")) === statDate)

    val rtDpm = MySQLWriter.read(spark, "rt_dpm_stats")
      .filter(to_date(col("window_start")) === statDate)

    // rt_up_sentiment_index uses video_count (not video_id), no neutral_ratio column
    val todayAgg = rtUp
      .groupBy("up_id", "up_name")
      .agg(
        max("video_count").as("total_videos"),
        sum("total_danmaku").as("total_danmaku"),
        avg("satisfaction_score").as("avg_satisfaction"),
        avg("positive_ratio").as("positive_ratio"),
        avg("negative_ratio").as("negative_ratio"),
        avg("aggressive_ratio").as("aggressive_ratio")
      )
      .withColumn("neutral_ratio", lit(0.0)) // rt_up_sentiment_index has no neutral_ratio

    val dpmAgg = rtDpm
      .groupBy("up_id")
      .agg(avg("dpm").as("dpm_daily_avg"))

    val window7 = loadUpWindow(7)
    val window30 = loadUpWindow(30)

    // Load historical DPM from rt_dpm_stats separately
    val dpm7dAgo = loadDpmWindow(7)
    val dpm30dAgo = loadDpmWindow(30)

    val withHealth = todayAgg
      .join(dpmAgg, Seq("up_id"), "left")
      .join(window7, Seq("up_id"), "left")
      .join(window30, Seq("up_id"), "left")
      .join(dpm7dAgo, Seq("up_id"), "left")
      .join(dpm30dAgo, Seq("up_id"), "left")
      .withColumn("health_score",
        (col("avg_satisfaction") * 0.4 +
         (lit(1.0) - col("negative_ratio")) * 30.0 +
         (lit(1.0) - col("aggressive_ratio")) * 20.0 +
         when(col("dpm_daily_avg") > 1000, 10.0).otherwise(col("dpm_daily_avg") / 100.0))
        .cast("decimal(5,2)"))
      .withColumn("health_level",
        when(col("health_score") >= OfflineConfig.HealthHealthyThreshold, "HEALTHY")
          .when(col("health_score") >= OfflineConfig.HealthNormalThreshold, "NORMAL")
          .when(col("health_score") >= OfflineConfig.HealthRiskThreshold, "RISK")
          .otherwise("CRITICAL"))
      .withColumn("trend_7d_pct",
        when(col("satisfaction_7d").isNotNull,
          ((col("avg_satisfaction") - col("satisfaction_7d")) / col("satisfaction_7d") * 100.0).cast("decimal(6,2)"))
        .otherwise(lit(null)))
      .withColumn("trend_30d_pct",
        when(col("satisfaction_30d").isNotNull,
          ((col("avg_satisfaction") - col("satisfaction_30d")) / col("satisfaction_30d") * 100.0).cast("decimal(6,2)"))
        .otherwise(lit(null)))
      .withColumn("churn_risk_flag",
        when(col("trend_7d_pct") <= -OfflineConfig.ChurnHealthDropPct &&
             col("dpm_daily_avg") < col("dpm_7d_ago") * (lit(1.0) - OfflineConfig.ChurnDpmDropPct / 100.0), 1)
        .otherwise(0))

    val result = withHealth.select(
      lit(statDate).as("stat_date"),
      col("up_id"),
      col("up_name"),
      col("total_videos").cast("int"),
      col("total_danmaku").cast("int"),
      round(col("avg_satisfaction"), 2).as("avg_satisfaction"),
      round(col("positive_ratio"), 4).as("positive_ratio"),
      round(col("neutral_ratio"), 4).as("neutral_ratio"),
      round(col("negative_ratio"), 4).as("negative_ratio"),
      round(col("aggressive_ratio"), 4).as("aggressive_ratio"),
      round(col("dpm_daily_avg"), 2).as("dpm_daily_avg"),
      col("health_score").cast("decimal(5,2)").as("health_score"),
      col("health_level"),
      col("satisfaction_7d").as("satisfaction_7d"),
      col("satisfaction_30d").as("satisfaction_30d"),
      col("trend_7d_pct"),
      col("trend_30d_pct"),
      col("churn_risk_flag")
    )

    MySQLWriter.write(result, "up_health_daily", statDate)
  }

  private def loadUpWindow(days: Int) = {
    val startDate = daysAgo(days)
    val endDate = daysAgo(1)
    MySQLWriter.read(spark, "rt_up_sentiment_index")
      .filter(to_date(col("window_end")) >= startDate && to_date(col("window_end")) <= endDate)
      .groupBy("up_id")
      .agg(avg("satisfaction_score").as(s"satisfaction_${days}d"))
  }

  private def loadDpmWindow(days: Int) = {
    val startDate = daysAgo(days)
    val endDate = daysAgo(1)
    MySQLWriter.read(spark, "rt_dpm_stats")
      .filter(to_date(col("window_start")) >= startDate && to_date(col("window_start")) <= endDate)
      .groupBy("up_id")
      .agg(avg("dpm").as(s"dpm_${days}d_ago"))
  }
}
