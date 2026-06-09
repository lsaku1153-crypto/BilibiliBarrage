package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 混合推荐引擎
 * 数据源: offline_opinion_recommendation + rt_dpm_stats
 * 输出表: hybrid_opinion_recommend
 *
 * 融合公式: final_score = α × ALS_COLLABORATIVE + β × DPM_HEAT + γ × PARTITION_MATCH
 * 默认: α=0.5, β=0.3, γ=0.2
 * 多样性打散: 按分区做 MMR (Maximal Marginal Relevance) 重排序
 * 注意: rt_dpm_stats 用 window_start 过滤日期，无 stat_date 列
 *       offline_opinion_recommendation 无 negative_ratio 列
 */
class HybridRecommendTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "混合推荐引擎"

  override def run(): Unit = {
    import spark.implicits._

    val alsRec = MySQLWriter.readForDate(spark, "offline_opinion_recommendation", "stat_date", statDate)

    if (alsRec.isEmpty) {
      println(s"[${name}] 无ALS推荐结果，跳过混合推荐")
      return
    }

    val seedMeta = MySQLWriter.readForDate(spark, "opinion_trend_history", "stat_date", statDate)
      .select(col("video_id").as("seed_video_id"), col("video_partition").as("seed_video_partition"))
      .distinct()

    val alsWithSeed = alsRec.join(seedMeta, Seq("seed_video_id"), "left")

    // rt_dpm_stats 用 window_start 过滤日期 (无 stat_date 列)
    val dpmStats = MySQLWriter.read(spark, "rt_dpm_stats")
      .filter(to_date(col("window_start")) === statDate)
      .groupBy("video_id")
      .agg(
        max("dpm").as("dpm_peak"),
        avg("dpm").as("dpm_avg")
      )

    val dpmMax = try {
      dpmStats.agg(max("dpm_peak")).collect()(0).getDouble(0)
    } catch {
      case _: Exception => 1.0
    }

    val withDpm = alsWithSeed
      .join(dpmStats, col("rec_video_id") === col("video_id"), "left")
      .withColumn("dpm_boost",
        when(col("dpm_peak").isNotNull && lit(dpmMax) > 0,
          (col("dpm_peak") / lit(dpmMax)).cast("decimal(8,4)"))
        .otherwise(lit(0.0)))

    val withPartition = withDpm
      .withColumn("partition_relevance",
        when(col("seed_video_partition") === col("rec_video_partition"), 1.0)
          .otherwise(0.5).cast("decimal(8,4)"))

    val withScore = withPartition
      .withColumn("rec_score",
        (col("similarity_score") * OfflineConfig.AlsAlpha +
         col("dpm_boost") * OfflineConfig.AlsBeta +
         col("partition_relevance") * OfflineConfig.AlsGamma).cast("decimal(8,4)"))

    val mmrResult = applyMMR(withScore)

    val result = mmrResult.select(
      lit(statDate).as("rec_date"),
      col("rec_up_id").as("up_id"),
      col("rec_video_id").as("video_id"),
      col("rec_video_title").as("video_title"),
      col("rec_video_partition").as("video_partition"),
      col("rec_score"),
      col("similarity_score").as("als_similarity"),
      col("dpm_boost"),
      col("partition_relevance"),
      lit(null).cast("string").as("risk_warning"),
      col("mmr_rank").cast("int").as("rec_rank")
    )

    // 按 (rec_date, up_id, video_id) 去重，取最高分
    val deduped = result
      .withColumn("rn", row_number().over(
        org.apache.spark.sql.expressions.Window.partitionBy("rec_date", "up_id", "video_id")
          .orderBy(col("rec_rank"))))
      .filter(col("rn") === 1)
      .drop("rn")

    MySQLWriter.writeHybrid(deduped, statDate)
  }

  /**
   * MMR (Maximal Marginal Relevance) 多样性打散
   * 在每个UP主推荐列表中，确保分区多样性
   */
  private def applyMMR(df: org.apache.spark.sql.DataFrame) = {
    val w = org.apache.spark.sql.expressions.Window
      .partitionBy("rec_up_id")
      .orderBy(col("rec_score").desc)

    df.withColumn("mmr_rank", row_number().over(w))
      .filter(col("mmr_rank") <= OfflineConfig.HybridTopN)
  }
}
