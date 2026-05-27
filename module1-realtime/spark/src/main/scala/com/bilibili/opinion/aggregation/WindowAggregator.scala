package com.bilibili.opinion.aggregation

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model._
import com.bilibili.opinion.alarm.AnomalyDetector
import org.apache.spark.streaming.dstream.DStream

/**
 * 5路 DStream 窗口聚合器
 * 对应 BRD 4.1.5.2: Spark Streaming 多流窗口聚合
 *
 * Stream A: DPM — window(60s, slide 2s)
 * Stream B: Sentiment分布 — window(30s, slide 5s)
 * Stream C: 高频词 Top20 — window(10s, slide 2s)
 * Stream D: 异常检测 — window(10s, slide 2s)
 * Stream E: 分区统计 + UP满意度 + 水军检测 — window(300s, slide 30s)
 */
object WindowAggregator {

  /**
   * Stream A: DPM 实时弹幕速率
   * 窗口: 60s, 滑动: 2s
   * 输出: DpmResult -> MySQL rt_dpm_stats
   */
  def streamDpm(enriched: DStream[EnrichedDanmaku]): DStream[DpmResult] = {
    enriched
      .map(e => (e.danmaku.video_id, e))
      .window(AppConfig.DpmWindowDuration, AppConfig.DpmSlideDuration)
      .groupByKey()
      .map { case (_, entries) =>
        val list = entries.toSeq
        val now = System.currentTimeMillis()
        MetricsCalculator.computeDpm(list, 60L, now - 60000L, now)
      }
  }

  /**
   * Stream B: 实时情感极性分布
   * 窗口: 30s, 滑动: 5s
   * 输出: SentimentDistResult -> MySQL rt_sentiment_dist
   */
  def streamSentimentDist(enriched: DStream[EnrichedDanmaku]): DStream[SentimentDistResult] = {
    enriched
      .map(e => (e.danmaku.video_id, e))
      .window(AppConfig.SentimentWindowDuration, AppConfig.SentimentSlideDuration)
      .groupByKey()
      .map { case (_, entries) =>
        val now = System.currentTimeMillis()
        MetricsCalculator.computeSentimentDist(
          entries.toSeq, now - 30000L, now, "30s"
        )
      }
  }

  /**
   * Stream C: 高频关键词 Top 20
   * 窗口: 10s, 滑动: 2s
   * 输出: HotWordsResult -> MySQL rt_hotwords + Kafka hotwords topic
   */
  def streamHotwords(enriched: DStream[EnrichedDanmaku]): DStream[HotWordsResult] = {
    enriched
      .window(AppConfig.HotwordsWindowDuration, AppConfig.HotwordsSlideDuration)
      .transform { rdd =>
        val entries = rdd.collect()
        val now = System.currentTimeMillis()
        val results = MetricsCalculator.computeHotWordsTop20(
          entries.toSeq, AppConfig.HotWordsTopN, now - 10000L, now
        )
        rdd.sparkContext.parallelize(results)
      }
  }

  /**
   * Stream D: 异常检测 (情感暴跌 / DPM飙升 / 攻击性激增)
   * 窗口: 10s, 滑动: 2s
   * 输出: Alarm -> MySQL rt_alarm_events + Kafka alarm topic
   */
  def streamAnomaly(enriched: DStream[EnrichedDanmaku]): DStream[Alarm] = {
    AnomalyDetector.detectAll(
      enriched.window(AppConfig.AnomalyWindowDuration, AppConfig.AnomalySlideDuration)
    )
  }

  /**
   * Stream E: 分区统计 + UP满意度 + 水军检测
   * 窗口: 300s, 滑动: 30s
   * 输出:
   *   - UpSatisfactionResult -> MySQL rt_up_sentiment_index
   *   - WaterArmySuspect -> MySQL rt_water_army_suspect
   */
  def streamPartitionStats(enriched: DStream[EnrichedDanmaku]):
      (DStream[UpSatisfactionResult], DStream[WaterArmySuspect], DStream[SentimentDistResult]) = {

    val windowed = enriched.window(AppConfig.PartitionWindowDuration, AppConfig.PartitionSlideDuration)

    // E1: 按 UP 聚合满意度
    val upStream = windowed
      .map(e => (e.danmaku.up_id, e))
      .groupByKey()
      .map { case (upId, entries) =>
        val now = System.currentTimeMillis()
        val list = entries.toSeq
        MetricsCalculator.computeUpSatisfaction(
          upId, list, Map.empty,  // prevScores 通过 updateStateByKey 外挂
          now - 300000L, now
        )
      }

    // E2: 按视频检测水军
    val waterArmyStream = windowed
      .map(e => (e.danmaku.video_id, e))
      .groupByKey()
      .flatMap { case (_, entries) =>
        val now = System.currentTimeMillis()
        MetricsCalculator.detectWaterArmy(
          entries.toSeq, now - 300000L, now
        )
      }

    // E3: 分区维度情感分布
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
