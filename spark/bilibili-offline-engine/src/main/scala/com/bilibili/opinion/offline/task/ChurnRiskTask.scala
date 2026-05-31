package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.model.UpChurnRisk
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 05:00 - 流失高危UP主预警
 * 数据源: up_health_daily (本任务前置依赖)
 * 输出表: up_churn_risk
 * 判定规则: 健康度连续7天下降 > 15% 且 DPM持续下降
 */
class ChurnRiskTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "流失高危UP主预警"

  override def run(): Unit = {
    import spark.implicits._

    val todayHealth = MySQLWriter.readForDate(spark, "up_health_daily", "stat_date", statDate)

    val day7Ago = daysAgo(7)
    val health7d = MySQLWriter.readForDate(spark, "up_health_daily", "stat_date", day7Ago)
      .select(
        col("up_id").as("up_id_7d"),
        col("health_score").as("health_7d_ago"),
        col("dpm_daily_avg").as("dpm_7d_ago")
      )

    val joined = todayHealth
      .join(health7d, col("up_id") === col("up_id_7d"), "left")
      .withColumn("health_drop_pct",
        when(col("health_7d_ago").isNotNull && col("health_7d_ago") > 0,
          ((col("health_7d_ago") - col("health_score")) / col("health_7d_ago") * 100.0).cast("decimal(6,2)"))
        .otherwise(lit(0.0)))
      .withColumn("dpm_drop_pct",
        when(col("dpm_7d_ago").isNotNull && col("dpm_7d_ago") > 0,
          ((col("dpm_7d_ago") - col("dpm_daily_avg")) / col("dpm_7d_ago") * 100.0).cast("decimal(6,2)"))
        .otherwise(lit(0.0)))
      .withColumn("risk_level",
        when(col("health_drop_pct") >= 30.0 && col("dpm_drop_pct") >= 50.0, "CRITICAL")
          .when(col("health_drop_pct") >= 20.0 && col("dpm_drop_pct") >= 30.0, "HIGH")
          .when(col("health_drop_pct") >= OfflineConfig.ChurnHealthDropPct || col("dpm_drop_pct") >= OfflineConfig.ChurnDpmDropPct, "MEDIUM")
          .when(col("health_drop_pct") >= 10.0 || col("dpm_drop_pct") >= 20.0, "LOW")
          .otherwise("NONE"))
      .withColumn("risk_factors",
        when(col("health_drop_pct") >= OfflineConfig.ChurnHealthDropPct && col("dpm_drop_pct") >= OfflineConfig.ChurnDpmDropPct,
          concat(lit("[\"健康度7日下降"), round(col("health_drop_pct"), 1), lit("%\", \"DPM下降"), round(col("dpm_drop_pct"), 1), lit("%\"]")))
          .when(col("health_drop_pct") >= OfflineConfig.ChurnHealthDropPct,
            concat(lit("[\"健康度7日下降"), round(col("health_drop_pct"), 1), lit("%\"]")))
          .when(col("dpm_drop_pct") >= OfflineConfig.ChurnDpmDropPct,
            concat(lit("[\"DPM下降"), round(col("dpm_drop_pct"), 1), lit("%\"]")))
          .otherwise(lit(null)))
      .withColumn("recommended_action",
        when(col("risk_level") === "CRITICAL", "立即联系UP主，安排运营介入，分析内容问题")
          .when(col("risk_level") === "HIGH", "发送预警通知，建议调整内容策略")
          .when(col("risk_level") === "MEDIUM", "关注后续走势，准备干预方案")
          .otherwise(lit(null)))

    val result = joined
      .filter(col("risk_level") =!= "NONE")
      .select(
        lit(statDate).as("statDate"),
        col("up_id").as("upId"),
        col("up_name").as("upName"),
        col("health_score").cast("double").as("currentHealth"),
        col("health_7d_ago").as("health7dAgo"),
        col("health_drop_pct").cast("double").as("healthDropPct"),
        col("dpm_daily_avg").cast("double").as("currentDpmAvg"),
        col("dpm_7d_ago").as("dpm7dAgo"),
        col("dpm_drop_pct").cast("double").as("dpmDropPct"),
        round(col("negative_ratio"), 4).as("negativeRatioNow"),
        round(col("aggressive_ratio"), 4).as("aggressiveRatioNow"),
        col("risk_level").as("riskLevel"),
        col("risk_factors").as("riskFactors"),
        col("recommended_action").as("recommendedAction"),
        lit(0).as("isNotified")
      ).as[UpChurnRisk]

    MySQLWriter.write(result.toDF(), "up_churn_risk", statDate)
  }
}
