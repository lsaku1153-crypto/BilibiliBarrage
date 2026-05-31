package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.model.OfflineOpinionRecommendation
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.ml.recommendation.ALS
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 06:00 - ALS相似舆情视频推荐训练
 * 数据源: opinion_trend_history (本任务前置依赖)
 * 输出表: offline_opinion_recommendation
 *
 * 算法流程:
 *   1. 构建视频×UP主评分矩阵 (评分 = 情感满意度指数)
 *   2. ALS协同过滤训练 (rank=50, iter=20)
 *   3. 为每个视频生成 Top-N 相似舆情视频候选
 *   4. 同时计算余弦相似度作为补充
 */
class AlsRecommendationTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "ALS相似舆情推荐训练"

  override def run(): Unit = {
    import spark.implicits._

    val trend = MySQLWriter.readForDate(spark, "opinion_trend_history", "stat_date", statDate)
      .select("video_id", "video_title", "video_partition", "up_id", "up_name",
              "sentiment_index", "positive_ratio", "negative_ratio", "total_danmaku")

    val videoFeatures = trend
      .select("video_id", "sentiment_index", "positive_ratio", "negative_ratio", "total_danmaku")
      .distinct()

    val alsResult = runALS(trend)
    val cosineResult = runCosineSimilarity(videoFeatures)

    val combined = alsResult
      .union(cosineResult)
      .withColumn("rec_rank", row_number().over(
        org.apache.spark.sql.expressions.Window.partitionBy("seed_video_id").orderBy(col("similarity_score").desc)))
      .filter(col("rec_rank") <= OfflineConfig.AlsTopN)

    val result = combined.select(
      lit(statDate).as("statDate"),
      col("seed_video_id").as("seedVideoId"),
      col("seed_video_title").as("seedVideoTitle"),
      col("rec_video_id").as("recVideoId"),
      col("rec_video_title").as("recVideoTitle"),
      col("rec_video_partition").as("recVideoPartition"),
      col("rec_up_id").as("recUpId"),
      col("rec_up_name").as("recUpName"),
      round(col("similarity_score"), 6).as("similarityScore"),
      col("sentiment_correlation").as("sentimentCorrelation"),
      col("rec_type").as("recType"),
      col("rec_rank").cast("int").as("recRank"),
      col("rec_reason").as("recReason")
    ).as[OfflineOpinionRecommendation]

    MySQLWriter.write(result.toDF(), "offline_opinion_recommendation", statDate)
  }

  private def runALS(trend: org.apache.spark.sql.DataFrame) = {
    val ratings = trend
      .select(
        col("video_id").as("video_id_str"),
        col("up_id").as("up_id_long"),
        col("sentiment_index").cast("float").as("rating")
      )
      .withColumn("video_id", hash(col("video_id_str")).cast("int"))
      .withColumn("up_id", col("up_id_long").cast("int"))
      .na.drop()

    val als = new ALS()
      .setRank(OfflineConfig.AlsRank)
      .setNumUserBlocks(10)
      .setNumItemBlocks(10)
      .setMaxIter(OfflineConfig.AlsIterations)
      .setRegParam(OfflineConfig.AlsLambda)
      .setImplicitPrefs(false)
      .setUserCol("up_id")
      .setItemCol("video_id")
      .setRatingCol("rating")
      .setColdStartStrategy("drop")

    val model = als.fit(ratings)

    val videoFactors = model.itemFactors
      .withColumnRenamed("id", "video_id")
      .withColumnRenamed("features", "video_features")

    val videoMeta = trend.select("video_id", "video_title", "video_partition", "up_id", "up_name").distinct()
      .withColumn("video_id_int", hash(col("video_id")).cast("int"))

    val crossJoin = videoFactors
      .join(videoMeta.withColumnRenamed("video_id", "seed_video_id")
        .withColumnRenamed("video_title", "seed_video_title")
        .withColumnRenamed("video_id_int", "video_id"), Seq("video_id"), "inner")
      .join(videoFactors.withColumnRenamed("video_id", "rec_video_id")
        .withColumnRenamed("video_features", "rec_features"), lit(true), "cross")
      .filter(col("video_id") =!= col("rec_video_id"))

    val withSimilarity = crossJoin
      .withColumn("similarity_score",
        cosineSimilarityUDF(col("video_features"), col("rec_features")))
      .join(videoMeta.withColumnRenamed("video_id", "rec_video_id_str")
        .withColumnRenamed("video_title", "rec_video_title")
        .withColumnRenamed("video_partition", "rec_video_partition")
        .withColumnRenamed("up_id", "rec_up_id")
        .withColumnRenamed("up_name", "rec_up_name")
        .withColumnRenamed("video_id_int", "rec_video_id"), Seq("rec_video_id"), "left")

    withSimilarity.select(
      col("seed_video_id"),
      col("seed_video_title"),
      col("rec_video_id_str").as("rec_video_id"),
      col("rec_video_title"),
      col("rec_video_partition"),
      col("rec_up_id"),
      col("rec_up_name"),
      col("similarity_score"),
      lit(null).as("sentiment_correlation"),
      lit("ALS_COLLABORATIVE").as("rec_type"),
      lit("基于ALS协同过滤的舆情相似视频推荐").as("rec_reason")
    )
  }

  private def runCosineSimilarity(videoFeatures: org.apache.spark.sql.DataFrame) = {
    val featureCols = Array("sentiment_index", "positive_ratio", "negative_ratio")
    val assembler = new org.apache.spark.ml.feature.VectorAssembler()
      .setInputCols(featureCols)
      .setOutputCol("features")

    val assembled = assembler.transform(videoFeatures)
      .select("video_id", "features")
      .distinct()

    val normalized = new org.apache.spark.ml.feature.Normalizer()
      .setInputCol("features")
      .setOutputCol("norm_features")
      .transform(assembled)

    val cross = normalized
      .withColumnRenamed("video_id", "seed_video_id")
      .withColumnRenamed("norm_features", "seed_features")
      .crossJoin(normalized.withColumnRenamed("video_id", "rec_video_id")
        .withColumnRenamed("norm_features", "rec_features"))
      .filter(col("seed_video_id") =!= col("rec_video_id"))

    val withSim = cross
      .withColumn("similarity_score",
        cosineSimilarityUDF(col("seed_features"), col("rec_features")))

    val meta = videoFeatures.select("video_id", "video_title", "video_partition", "up_id", "up_name").distinct()

    val seedMeta = meta.withColumnRenamed("video_id", "seed_video_id")
      .withColumnRenamed("video_title", "seed_video_title")

    val recMeta = meta.withColumnRenamed("video_id", "rec_video_id")
      .withColumnRenamed("video_title", "rec_video_title")
      .withColumnRenamed("video_partition", "rec_video_partition")
      .withColumnRenamed("up_id", "rec_up_id")
      .withColumnRenamed("up_name", "rec_up_name")

    withSim
      .join(seedMeta, Seq("seed_video_id"), "left")
      .join(recMeta, Seq("rec_video_id"), "left")
      .select(
        col("seed_video_id"),
        col("seed_video_title"),
        col("rec_video_id"),
        col("rec_video_title"),
        col("rec_video_partition"),
        col("rec_up_id"),
        col("rec_up_name"),
        col("similarity_score"),
        lit(null).as("sentiment_correlation"),
        lit("SENTIMENT_SIMILAR").as("rec_type"),
        lit("基于情感走势余弦相似度的推荐").as("rec_reason")
      )
  }

  private val cosineSimilarityUDF = udf((v1: org.apache.spark.ml.linalg.Vector, v2: org.apache.spark.ml.linalg.Vector) => {
    val dot = v1.toArray.zip(v2.toArray).map { case (a, b) => a * b }.sum
    val norm1 = math.sqrt(v1.toArray.map(x => x * x).sum)
    val norm2 = math.sqrt(v2.toArray.map(x => x * x).sum)
    if (norm1 > 0 && norm2 > 0) dot / (norm1 * norm2) else 0.0
  })
}
