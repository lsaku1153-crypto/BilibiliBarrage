package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 06:00 - ALS相似舆情视频推荐训练
 * 数据源: opinion_trend_history (本任务前置依赖)
 * 输出表: offline_opinion_recommendation
 *
 * 本地模式: 按情感指数余弦相似度推荐 (ALS交叉连接在本地容易OOM)
 * 生产环境可替换为 Spark ML ALS
 */
class AlsRecommendationTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "ALS相似舆情推荐训练"

  override def run(): Unit = {
    import spark.implicits._

    val trend = MySQLWriter.readForDate(spark, "opinion_trend_history", "stat_date", statDate)
      .select("video_id", "video_title", "video_partition", "up_id", "up_name",
              "sentiment_index", "positive_ratio", "negative_ratio", "total_danmaku")
      .distinct()

    if (trend.isEmpty) {
      println(s"[${name}] 无历史趋势数据，跳过推荐训练")
      return
    }

    val videoFeatures = trend
      .select("video_id", "video_title", "video_partition", "up_id", "up_name",
              "sentiment_index", "positive_ratio", "negative_ratio", "total_danmaku")

    // 特征向量归一化: sentiment_index, positive_ratio, negative_ratio 作为三维情感向量
    val featureCols = Array("sentiment_index", "positive_ratio", "negative_ratio")
    val assembler = new org.apache.spark.ml.feature.VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("features")

    val assembled = assembler.transform(videoFeatures)
      .select("video_id", "video_title", "video_partition", "up_id", "up_name", "features")

    val normalized = new org.apache.spark.ml.feature.Normalizer()
      .setInputCol("features")
      .setOutputCol("norm_features")
      .transform(assembled)

    // 对每对视频计算余弦相似度 (self-join)
    val seed = normalized
      .withColumnRenamed("video_id", "seed_video_id")
      .withColumnRenamed("video_title", "seed_video_title")
      .withColumnRenamed("norm_features", "seed_features")

    val rec = normalized
      .withColumnRenamed("video_id", "rec_video_id")
      .withColumnRenamed("video_title", "rec_video_title")
      .withColumnRenamed("video_partition", "rec_video_partition")
      .withColumnRenamed("up_id", "rec_up_id")
      .withColumnRenamed("up_name", "rec_up_name")
      .withColumnRenamed("norm_features", "rec_features")

    val result = seed
      .join(rec, col("seed_video_id") =!= col("rec_video_id"), "inner")
      .withColumn("similarity_score", cosineUDF(col("seed_features"), col("rec_features")))
      .withColumn("rec_rank",
        row_number().over(
          org.apache.spark.sql.expressions.Window.partitionBy("seed_video_id")
            .orderBy(col("similarity_score").desc)))
      .filter(col("rec_rank") <= OfflineConfig.AlsTopN)
      .select(
        lit(statDate).as("stat_date"),
        col("seed_video_id"),
        col("seed_video_title"),
        col("rec_video_id"),
        col("rec_video_title"),
        col("rec_video_partition"),
        col("rec_up_id"),
        col("rec_up_name"),
        col("similarity_score"),
        lit(null).cast("decimal(6,4)").as("sentiment_correlation"),
        lit("SENTIMENT_SIMILAR").as("rec_type"),
        col("rec_rank").cast("int"),
        lit("基于情感走势余弦相似度的推荐").as("rec_reason")
      )

    MySQLWriter.write(result, "offline_opinion_recommendation", statDate)
  }

  private val cosineUDF = udf((v1: org.apache.spark.ml.linalg.Vector, v2: org.apache.spark.ml.linalg.Vector) => {
    val dot = v1.toArray.zip(v2.toArray).map { case (a, b) => a * b }.sum
    val norm1 = math.sqrt(v1.toArray.map(x => x * x).sum)
    val norm2 = math.sqrt(v2.toArray.map(x => x * x).sum)
    if (norm1 > 0 && norm2 > 0) dot / (norm1 * norm2) else 0.0
  })
}
