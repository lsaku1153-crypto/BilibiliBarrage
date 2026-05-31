package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.model.PartitionRankingDaily
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 05:30 - 分区舆情排行榜与健康度报告
 * 数据源: opinion_trend_history (本任务前置依赖)
 * 输出表: partition_ranking_daily
 * 评分公式: 满意度×0.4 + DPM增长率×0.3 + 弹幕质量×0.3
 */
class PartitionRankingTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "分区舆情排行榜与健康度报告"

  override def run(): Unit = {
    import spark.implicits._

    val todayTrend = MySQLWriter.readForDate(spark, "opinion_trend_history", "stat_date", statDate)

    val yesterday = daysAgo(1)
    val yesterdayTrend = MySQLWriter.readForDate(spark, "opinion_trend_history", "stat_date", yesterday)
      .groupBy("video_partition")
      .agg(avg("dpm_daily_avg").as("yesterday_dpm_avg"))

    val partitionAgg = todayTrend
      .groupBy("video_partition")
      .agg(
        countDistinct("video_id").as("active_video_count"),
        sum("total_danmaku").as("total_danmaku"),
        avg("dpm_daily_avg").as("avg_dpm"),
        avg("positive_ratio").as("positive_ratio"),
        avg("negative_ratio").as("negative_ratio"),
        avg("sentiment_index").as("avg_satisfaction"),
        avg("aggressive_ratio").as("aggressive_ratio")
      )

    val topKeywords = todayTrend
      .groupBy("video_partition")
      .agg(
        collect_list(struct(col("video_title"), col("total_danmaku"))).as("videos")
      )
      .select(
        col("video_partition"),
        to_json(col("videos")).as("top_keywords")
      )

    val withGrowth = partitionAgg
      .join(yesterdayTrend, Seq("video_partition"), "left")
      .withColumn("dpm_growth_pct",
        when(col("yesterday_dpm_avg").isNotNull && col("yesterday_dpm_avg") > 0,
          ((col("avg_dpm") - col("yesterday_dpm_avg")) / col("yesterday_dpm_avg") * 100.0).cast("decimal(6,2)"))
        .otherwise(lit(null)))
      .withColumn("quality_score",
        (col("positive_ratio") * 50.0 + (lit(1.0) - col("negative_ratio")) * 30.0 + col("avg_satisfaction") * 0.2).cast("decimal(5,2)"))
      .withColumn("dpm_growth_normalized",
        when(col("dpm_growth_pct").isNotNull,
          greatest(least(col("dpm_growth_pct"), lit(100.0)), lit(-100.0)) / 100.0 * 100.0)
        .otherwise(lit(50.0)))
      .withColumn("health_score",
        (col("avg_satisfaction") * OfflineConfig.PartitionWeightSatisfaction +
         col("dpm_growth_normalized") * OfflineConfig.PartitionWeightDpmGrowth +
         col("quality_score") * OfflineConfig.PartitionWeightQuality).cast("decimal(5,2)"))
      .withColumn("health_trend",
        when(col("dpm_growth_pct") > 10.0, "RISING")
          .when(col("dpm_growth_pct") < -10.0, "FALLING")
          .otherwise("STABLE"))

    val withRank = withGrowth
      .withColumn("health_rank", row_number().over(org.apache.spark.sql.expressions.Window.orderBy(col("health_score").desc)))

    val result = withRank
      .join(topKeywords, Seq("video_partition"), "left")
      .select(
        lit(statDate).as("statDate"),
        col("video_partition").as("videoPartition"),
        col("active_video_count").cast("int").as("activeVideoCount"),
        col("total_danmaku").cast("int").as("totalDanmaku"),
        round(col("avg_dpm"), 2).as("avgDpm"),
        round(col("positive_ratio"), 4).as("positiveRatio"),
        round(col("negative_ratio"), 4).as("negativeRatio"),
        round(col("aggressive_ratio"), 4).as("aggressiveRatio"),
        col("health_score").cast("double").as("healthScore"),
        col("health_rank").cast("int").as("healthRank"),
        col("quality_score").cast("double").as("qualityScore"),
        col("dpm_growth_pct").as("dpmGrowthPct"),
        col("top_keywords").as("topKeywords"),
        col("health_trend").as("healthTrend")
      ).as[PartitionRankingDaily]

    MySQLWriter.write(result.toDF(), "partition_ranking_daily", statDate)
  }
}
