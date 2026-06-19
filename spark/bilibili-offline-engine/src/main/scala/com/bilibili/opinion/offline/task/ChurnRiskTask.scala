package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 05:00 - UP主健康预警
 * 数据源: up_health_daily (本任务前置依赖)
 * 输出表: up_churn_risk
 * 判定规则: 基于当日 health_score 绝对值 + negative_ratio 即时分级
 *   CRITICAL: health_score < 30
 *   HIGH:     health_score < 50
 *   MEDIUM:   health_score < 65
 *   LOW:      health_score < 75 或 negative_ratio > 0.30
 *   NONE:     其余（不写入表）
 *
 * 改造说明 (2026-06-19): 原设计为"7日环比流失预测"需要至少7天历史数据，
 * 但 Spark Streaming 刚启动时 up_health_daily 只有当天数据，导致
 * health_7d_ago 全 null → risk_level 全 NONE → 0 行输出。
 * 改为"即时健康评估"后仅依赖当天数据即可产出预警。
 */
class ChurnRiskTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "UP主健康预警"

  override def run(): Unit = {
    import spark.implicits._

    val todayHealth = MySQLWriter.readForDate(spark, "up_health_daily", "stat_date", statDate)

    val result = todayHealth
      .withColumn("risk_level",
        when(col("health_score") < OfflineConfig.HealthRiskThreshold, "CRITICAL")
          .when(col("health_score") < OfflineConfig.HealthNormalThreshold, "HIGH")
          .when(col("health_score") < 65.0, "MEDIUM")
          .when(col("health_score") < OfflineConfig.HealthHealthyThreshold
            || col("negative_ratio") > 0.30, "LOW")
          .otherwise("NONE"))
      .withColumn("risk_factors",
        when(col("risk_level") === "CRITICAL",
          concat(lit("[\"健康度严重偏低:"), round(col("health_score"), 1),
            lit("\", \"负面率:"), round(col("negative_ratio") * 100, 1), lit("%\"]")))
          .when(col("risk_level") === "HIGH",
            concat(lit("[\"健康度偏低:"), round(col("health_score"), 1),
              lit("\", \"负面率:"), round(col("negative_ratio") * 100, 1), lit("%\"]")))
          .when(col("risk_level") === "MEDIUM",
            concat(lit("[\"健康度一般:"), round(col("health_score"), 1), lit("\"]")))
          .when(col("risk_level") === "LOW",
            when(col("health_score") < OfflineConfig.HealthHealthyThreshold,
              concat(lit("[\"健康度略低于健康线:"), round(col("health_score"), 1), lit("\"]")))
              .otherwise(concat(lit("[\"负面率偏高:"), round(col("negative_ratio") * 100, 1), lit("%\"]"))))
          .otherwise(lit(null)))
      .withColumn("recommended_action",
        when(col("risk_level") === "CRITICAL", "立即联系UP主，安排运营介入，分析内容问题")
          .when(col("risk_level") === "HIGH", "发送预警通知，建议调整内容策略")
          .when(col("risk_level") === "MEDIUM", "关注后续走势，准备干预方案")
          .when(col("risk_level") === "LOW", "持续观察，预防恶化")
          .otherwise(lit(null)))

    val selected = result
      .filter(col("risk_level") =!= "NONE")
      .select(
        lit(statDate).as("stat_date"),
        col("up_id"),
        col("up_name"),
        col("health_score").as("current_health"),
        lit(null).cast("decimal(5,2)").as("health_7d_ago"),
        lit(0.0).cast("decimal(6,2)").as("health_drop_pct"),
        col("dpm_daily_avg").as("current_dpm_avg"),
        lit(null).cast("decimal(10,2)").as("dpm_7d_ago"),
        lit(0.0).cast("decimal(6,2)").as("dpm_drop_pct"),
        round(col("negative_ratio"), 4).as("negative_ratio_now"),
        round(col("aggressive_ratio"), 4).as("aggressive_ratio_now"),
        col("risk_level"),
        col("risk_factors"),
        col("recommended_action"),
        lit(0).as("is_notified")
      )

    MySQLWriter.write(selected, "up_churn_risk", statDate)
  }
}
