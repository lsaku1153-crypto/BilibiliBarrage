package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.model.HybridOpinionRecommend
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
 */
class HybridRecommendTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "混合推荐引擎"

  override def run(): Unit = {
    import spark.implicits._

    val alsRec = MySQLWriter.readForDate(spark, "offline_opinion_recommendation", "stat_date", statDate)
      .filter(col("rec_type") === "ALS_COLLABORATIVE")

    val seedMeta = MySQLWriter.readForDate(spark, "opinion_trend_history", "stat_date", statDate)
      .select(col("video_id").as("seed_video_id"), col("video_partition").as("seed_video_partition"))
      .distinct()

    val alsWithSeed = alsRec.join(seedMeta, Seq("seed_video_id"), "left")

    val dpmStats = MySQLWriter.readForDate(spark, "rt_dpm_stats", "stat_date", statDate)
      .groupBy("video_id")
      .agg(
        max("dpm").as("dpm_peak"),
        avg("dpm").as("dpm_avg")
      )

    val dpmMax = dpmStats.agg(max("dpm_peak")).collect()(0).getDouble(0)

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
      lit(statDate).as("recDate"),
      col("rec_up_id").as("upId"),
      col("rec_video_id").as("videoId"),
      col("rec_video_title").as("videoTitle"),
      col("rec_video_partition").as("videoPartition"),
      col("rec_score").cast("double").as("recScore"),
      col("similarity_score").as("alsSimilarity"),
      col("dpm_boost").as("dpmBoost"),
      col("partition_relevance").as("partitionRelevance"),
      when(col("negative_ratio") > 0.5, "高风险舆情").otherwise(lit(null)).as("riskWarning"),
      col("mmr_rank").cast("int").as("recRank")
    ).as[HybridOpinionRecommend]

    MySQLWriter.writeHybrid(result.toDF(), statDate)
  }

  /**
   * MMR (Maximal Marginal Relevance) 多样性打散
   * 在每个UP主推荐列表中，确保分区多样性
   */
  private def applyMMR(df: org.apache.spark.sql.DataFrame) = {
    val lambda = 0.5

    val w = org.apache.spark.sql.expressions.Window
      .partitionBy("up_id")
      .orderBy(col("rec_score").desc)

    df.withColumn("mmr_rank", row_number().over(w))
      .withColumn("partition_count",
        count("rec_video_partition").over(
          org.apache.spark.sql.expressions.Window.partitionBy("up_id", "rec_video_partition")))
      .withColumn("mmr_score",
        col("rec_score") * lambda - col("partition_count") * (1 - lambda))
      .withColumn("mmr_rank",
        row_number().over(
          org.apache.spark.sql.expressions.Window.partitionBy("up_id").orderBy(col("mmr_score").desc)))
      .filter(col("mmr_rank") <= OfflineConfig.HybridTopN)
  }
}
