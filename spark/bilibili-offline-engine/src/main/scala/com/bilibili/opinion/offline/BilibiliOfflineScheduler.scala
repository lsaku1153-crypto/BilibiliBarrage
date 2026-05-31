package com.bilibili.opinion.offline

import com.bilibili.opinion.offline.config.OfflineConfig
import com.bilibili.opinion.offline.task._
import org.apache.spark.sql.SparkSession
import org.apache.log4j.{Level, Logger}

/**
 * T+1 离线任务调度器
 * 每日凌晨 03:00 → 06:30 串行执行8个离线分析任务
 *
 * 执行流:
 *   03:00 - OpinionTrendTask      多视频历史情感走势对比
 *   03:30 - UpHealthTask          UP主粉丝情感健康度趋势
 *   04:00 - WordcloudTask         视频弹幕高频词云日聚合
 *   04:30 - EngagementLinkTask    弹幕评论联动关联性分析
 *   05:00 - ChurnRiskTask         流失高危UP主预警
 *   05:30 - PartitionRankingTask  分区舆情排行榜
 *   06:00 - AlsRecommendationTask ALS相似舆情推荐训练
 *   06:30 - UserProfileTask       用户活跃度特征画像
 *
 * 启动方式:
 *   spark-submit --class com.bilibili.opinion.offline.BilibiliOfflineScheduler \
 *     --master yarn --deploy-mode cluster \
 *     bilibili-offline-engine-1.0.0-jar-with-dependencies.jar [YYYY-MM-DD]
 */
object BilibiliOfflineScheduler {

  Logger.getLogger("org").setLevel(Level.WARN)
  Logger.getLogger("akka").setLevel(Level.WARN)

  def main(args: Array[String]): Unit = {
    val statDate = if (args.length > 0) args(0) else {
      val fmt = new java.text.SimpleDateFormat("yyyy-MM-dd")
      val cal = java.util.Calendar.getInstance()
      cal.add(java.util.Calendar.DATE, -1)
      fmt.format(cal.getTime)
    }

    println(s"============================================================")
    println(s" B站弹幕情感分析 — 离线分析引擎启动")
    println(s" 统计日期: $statDate")
    println(s"============================================================")

    val spark = SparkSession.builder()
      .appName(s"${OfflineConfig.SparkAppName}-$statDate")
      .master(OfflineConfig.SparkMaster)
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.shuffle.partitions", "200")
      .config("spark.default.parallelism", "100")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val startTime = System.currentTimeMillis()

    try {
      val tasks = Seq(
        ("03:00", new OpinionTrendTask(spark, statDate)),
        ("03:30", new UpHealthTask(spark, statDate)),
        ("04:00", new WordcloudTask(spark, statDate)),
        ("04:30", new EngagementLinkTask(spark, statDate)),
        ("05:00", new ChurnRiskTask(spark, statDate)),
        ("05:30", new PartitionRankingTask(spark, statDate)),
        ("06:00", new AlsRecommendationTask(spark, statDate)),
        ("06:15", new HybridRecommendTask(spark, statDate)),
        ("06:30", new UserProfileTask(spark, statDate))
      )

      var allSuccess = true

      for ((timeLabel, task) <- tasks) {
        val taskStart = System.currentTimeMillis()
        println(s"\n[$timeLabel] 开始执行: ${task.name}")

        try {
          task.run()
          val cost = (System.currentTimeMillis() - taskStart) / 1000
          println(s"[$timeLabel] 完成: ${task.name} (耗时 ${cost}s)")
        } catch {
          case e: Exception =>
            val cost = (System.currentTimeMillis() - taskStart) / 1000
            println(s"[$timeLabel] 失败: ${task.name} (耗时 ${cost}s)")
            e.printStackTrace()
            allSuccess = false
        }
      }

      val totalCost = (System.currentTimeMillis() - startTime) / 1000
      println(s"\n============================================================")
      if (allSuccess) {
        println(s" 全部任务执行成功! 总耗时: ${totalCost}s")
      } else {
        println(s" 部分任务执行失败! 总耗时: ${totalCost}s")
      }
      println(s"============================================================")

    } finally {
      spark.stop()
    }
  }
}
