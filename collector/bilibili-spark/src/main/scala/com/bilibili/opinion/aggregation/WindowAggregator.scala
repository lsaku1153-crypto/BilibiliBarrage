package com.bilibili.opinion.aggregation

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model._
import com.bilibili.opinion.alarm.AnomalyDetector
import org.apache.spark.streaming.Seconds
import org.apache.spark.streaming.dstream.DStream

/**
 * 5路 DStream 窗口聚合器
 * 对应 BRD 4.1.5.2: Spark Streaming 多流窗口聚合
 */
object WindowAggregator {

  /** Stream A: DPM — window(60s, slide 2s) */
  def streamDpm(enriched: DStream[EnrichedDanmaku]): DStream[DpmResult] = {
    enriched
      .map(e => (e.danmaku.video_id, e))
      .window(Seconds(AppConfig.DpmWindowDuration), Seconds(AppConfig.DpmSlideDuration))
      .groupByKey()
      .map { case (_, entries) =>
        val list = entries.toSeq
        val now = System.currentTimeMillis()
        MetricsCalculator.computeDpm(list, 60L, now - 60000L, now)
      }
  }

  /** Stream B: 实时情感极性分布 — window(30s, slide 4s) */
  def streamSentimentDist(enriched: DStream[EnrichedDanmaku]): DStream[SentimentDistResult] = {
    enriched
      .map(e => (e.danmaku.video_id, e))
      .window(Seconds(AppConfig.SentimentWindowDuration), Seconds(AppConfig.SentimentSlideDuration))
      .groupByKey()
      .map { case (_, entries) =>
        val now = System.currentTimeMillis()
        MetricsCalculator.computeSentimentDist(
          entries.toSeq, now - 30000L, now, "30s"
        )
      }
  }

  /** Stream C: 高频关键词 Top 20 — window(10s, slide 2s) */
  def streamHotwords(enriched: DStream[EnrichedDanmaku]): DStream[HotWordsResult] = {
    enriched
      .window(Seconds(AppConfig.HotwordsWindowDuration), Seconds(AppConfig.HotwordsSlideDuration))
      .transform { rdd =>
        val entries = rdd.collect()
        val now = System.currentTimeMillis()
        val results = MetricsCalculator.computeHotWordsTop20(
          entries.toSeq, AppConfig.HotWordsTopN, now - 10000L, now
        )
        rdd.sparkContext.parallelize(results)
      }
  }

  /** Stream D: 异常检测 — window(10s, slide 2s) */
  def streamAnomaly(enriched: DStream[EnrichedDanmaku]): DStream[Alarm] = {
    AnomalyDetector.detectAll(
      enriched.window(Seconds(AppConfig.AnomalyWindowDuration), Seconds(AppConfig.AnomalySlideDuration))
    )
  }

  /** Stream E: 分区统计 + UP满意度 + 水军检测 — window(300s, slide 30s) */
  def streamPartitionStats(enriched: DStream[EnrichedDanmaku]):
      (DStream[UpSatisfactionResult], DStream[WaterArmySuspect], DStream[SentimentDistResult]) = {

    val windowed = enriched.window(Seconds(AppConfig.PartitionWindowDuration), Seconds(AppConfig.PartitionSlideDuration))

    val upStream = windowed
      .map(e => (e.danmaku.up_id, e))
      .groupByKey()
      .map { case (upId, entries) =>
        val now = System.currentTimeMillis()
        MetricsCalculator.computeUpSatisfaction(
          upId, entries.toSeq, Map.empty,
          now - 300000L, now
        )
      }

    val waterArmyStream = windowed
      .map(e => (e.danmaku.video_id, e))
      .groupByKey()
      .flatMap { case (_, entries) =>
        val now = System.currentTimeMillis()
        MetricsCalculator.detectWaterArmy(
          entries.toSeq, now - 300000L, now
        )
      }

    val partitionSentimentStream = windowed
      .map(e => (e.danmaku.video_partition, e))
      .groupByKey()
      .map { case (_, entries) =>
        val now = System.currentTimeMillis()
        MetricsCalculator.computeSentimentDist(
          entries.toSeq, now - 300000L, now, "5min"
        )
      }

    (upStream, waterArmyStream, partitionSentimentStream)
  }
}
