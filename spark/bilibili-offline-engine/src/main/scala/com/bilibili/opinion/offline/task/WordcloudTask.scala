package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.model.WordcloudDaily
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 04:00 - 视频弹幕高频词云日聚合 + TF-IDF
 * 数据源: rt_hotwords (成员A实时表)
 * 输出表: wordcloud_daily
 * 聚合级别: VIDEO / PARTITION / GLOBAL
 */
class WordcloudTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "视频弹幕高频词云日聚合 + TF-IDF"

  override def run(): Unit = {
    import spark.implicits._

    val rtHotwords = MySQLWriter.read(spark, "rt_hotwords")
      .filter(to_date(col("window_end")) === statDate)

    val videoLevel = computeLevel(rtHotwords, "VIDEO", "video_id", "video_title")
    val partitionLevel = computeLevel(rtHotwords, "PARTITION", "video_partition", "video_partition")
    val globalLevel = computeGlobalLevel(rtHotwords)

    val result = videoLevel
      .union(partitionLevel)
      .union(globalLevel)
      .as[WordcloudDaily]

    MySQLWriter.write(result.toDF(), "wordcloud_daily", statDate)
  }

  private def computeLevel(df: org.apache.spark.sql.DataFrame, targetType: String, idCol: String, nameCol: String) = {
    val grouped = df.groupBy(idCol, nameCol, "keyword")
      .agg(
        sum("frequency").as("frequency"),
        avg("sentiment_avg").as("sentiment_avg"),
        min("window_end").as("first_appear_time"),
        max("window_end").as("peak_time")
      )
      .withColumn("first_appear_hour", hour(col("first_appear_time")))
      .withColumn("peak_hour", hour(col("peak_time")))

    val totalDocs = grouped.select(idCol).distinct().count().toDouble

    val idf = grouped
      .groupBy("keyword")
      .agg(countDistinct(idCol).as("doc_count"))
      .withColumn("idf", log(lit(totalDocs + 1) / (col("doc_count") + 1)) + 1.0)

    grouped
      .join(idf, Seq("keyword"), "left")
      .withColumn("tfidf_score", (col("frequency") * col("idf")).cast("decimal(10,4)"))
      .select(
        lit(statDate).as("statDate"),
        lit(targetType).as("targetType"),
        col(idCol).as("targetId"),
        col(nameCol).as("targetName"),
        col("keyword").as("keyword"),
        col("frequency").cast("int").as("frequency"),
        col("tfidf_score").cast("double").as("tfidfScore"),
        when(col("sentiment_avg") > 0.6, "POSITIVE")
          .when(col("sentiment_avg") < 0.4, "NEGATIVE")
          .otherwise("NEUTRAL").as("sentimentLabel"),
        col("first_appear_hour").cast("int").as("firstAppearHour"),
        col("peak_hour").cast("int").as("peakHour")
      )
  }

  private def computeGlobalLevel(df: org.apache.spark.sql.DataFrame) = {
    val grouped = df.groupBy("keyword")
      .agg(
        sum("frequency").as("frequency"),
        avg("sentiment_avg").as("sentiment_avg"),
        min("window_end").as("first_appear_time"),
        max("window_end").as("peak_time")
      )
      .withColumn("first_appear_hour", hour(col("first_appear_time")))
      .withColumn("peak_hour", hour(col("peak_time")))

    val totalDocs = df.select("video_partition").distinct().count().toDouble

    val idf = grouped
      .groupBy("keyword")
      .agg(lit(1L).as("doc_count"))
      .withColumn("idf", log(lit(totalDocs + 1) / (col("doc_count") + 1)) + 1.0)

    grouped
      .join(idf, Seq("keyword"), "left")
      .withColumn("tfidf_score", (col("frequency") * col("idf")).cast("decimal(10,4)"))
      .select(
        lit(statDate).as("statDate"),
        lit("GLOBAL").as("targetType"),
        lit("GLOBAL").as("targetId"),
        lit("全平台").as("targetName"),
        col("keyword").as("keyword"),
        col("frequency").cast("int").as("frequency"),
        col("tfidf_score").cast("double").as("tfidfScore"),
        when(col("sentiment_avg") > 0.6, "POSITIVE")
          .when(col("sentiment_avg") < 0.4, "NEGATIVE")
          .otherwise("NEUTRAL").as("sentimentLabel"),
        col("first_appear_hour").cast("int").as("firstAppearHour"),
        col("peak_hour").cast("int").as("peakHour")
      )
  }
}
