package com.bilibili.opinion.offline.task

import com.bilibili.opinion.offline.model.DanmakuEngagementLink
import com.bilibili.opinion.offline.util.MySQLWriter
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 04:30 - 弹幕评论联动关联性分析
 * 数据源: rt_sentiment_dist + 视频元数据(点赞/投币/收藏)
 * 输出表: danmaku_engagement_link
 * 异常检测: 弹幕好评率 > 60% 但 点赞/弹幕比 < 0.1
 */
class EngagementLinkTask(spark: SparkSession, statDate: String)
  extends OfflineTask(spark, statDate) {

  override def name: String = "弹幕评论联动关联性分析"

  override def run(): Unit = {
    import spark.implicits._

    val rtSentiment = MySQLWriter.read(spark, "rt_sentiment_dist")
      .filter(to_date(col("window_start")) === statDate)
      .filter(col("window_type") === "30s")

    val videoMeta = loadVideoMeta()

    val sentimentAgg = rtSentiment
      .groupBy("video_id", "video_title", "video_partition", "up_id", "up_name")
      .agg(
        sum("total_danmaku").as("danmaku_count"),
        avg("positive_ratio").as("positive_ratio"),
        avg("sentiment_index").as("sentiment_index")
      )

    val joined = sentimentAgg
      .join(videoMeta, Seq("video_id"), "left")
      .withColumn("like_per_danmaku",
        when(col("danmaku_count") > 0, (col("like_count") / col("danmaku_count")).cast("decimal(8,4)"))
        .otherwise(lit(null)))
      .withColumn("coin_per_danmaku",
        when(col("danmaku_count") > 0, (col("coin_count") / col("danmaku_count")).cast("decimal(8,4)"))
        .otherwise(lit(null)))
      .withColumn("engagement_anomaly",
        when(col("positive_ratio") > 0.60 && col("like_per_danmaku") < 0.10, 1)
          .when(col("positive_ratio") > 0.60 && col("coin_per_danmaku") < 0.01, 1)
          .otherwise(0))
      .withColumn("anomaly_reason",
        when(col("engagement_anomaly") === 1,
          concat(lit("弹幕好评率"), round(col("positive_ratio") * 100, 1), lit("%, 但互动率异常低")))
        .otherwise(lit(null)))

    val result = joined.select(
      lit(statDate).as("statDate"),
      col("video_id").as("videoId"),
      col("video_title").as("videoTitle"),
      col("video_partition").as("videoPartition"),
      col("up_id").as("upId"),
      col("up_name").as("upName"),
      col("danmaku_count").cast("int").as("danmakuCount"),
      round(col("positive_ratio"), 4).as("positiveRatio"),
      round(col("sentiment_index"), 2).as("sentimentIndex"),
      col("like_count").cast("int").as("likeCount"),
      col("coin_count").cast("int").as("coinCount"),
      col("collect_count").cast("int").as("collectCount"),
      col("share_count").cast("int").as("shareCount"),
      col("view_count").cast("int").as("viewCount"),
      col("like_per_danmaku").as("likePerDanmaku"),
      col("coin_per_danmaku").as("coinPerDanmaku"),
      col("engagement_anomaly").as("engagementAnomaly"),
      col("anomaly_reason").as("anomalyReason")
    ).as[DanmakuEngagementLink]

    MySQLWriter.write(result.toDF(), "danmaku_engagement_link", statDate)
  }

  /**
   * 加载视频元数据 (点赞/投币/收藏/分享/播放)
   * TODO: 实际生产环境应从 bilibili.video.meta Kafka topic 或 B站 API 获取
   * 当前使用基于 video_id hash 的 mock 数据，仅供开发测试使用
   * 对接成员C的 backend 服务后，应替换为真实数据接口
   */
  private def loadVideoMeta() = {
    import spark.implicits._

    val rtSentiment = MySQLWriter.read(spark, "rt_sentiment_dist")
      .filter(to_date(col("window_start")) === statDate)
      .select("video_id")
      .distinct()

    val mockData = rtSentiment.map { row =>
      val vid = row.getString(0)
      val hash = vid.hashCode.abs
      (vid, (hash % 10000 + 100).toInt, (hash % 1000 + 10).toInt,
       (hash % 500 + 5).toInt, (hash % 200 + 1).toInt, (hash % 50000 + 1000).toInt)
    }.toDF("video_id", "like_count", "coin_count", "collect_count", "share_count", "view_count")

    mockData
  }
}
