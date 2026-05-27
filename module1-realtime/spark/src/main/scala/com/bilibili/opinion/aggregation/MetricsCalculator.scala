package com.bilibili.opinion.aggregation

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model._

/**
 * 12项核心实时指标计算器
 * 对应 BRD 4.1.3 节: 核心实时分析指标
 *
 * 从窗口聚合的 EnrichedDanmaku 序列中提取各维度指标,
 * 输出到对应的 MySQL 表和 Kafka Topic.
 */
object MetricsCalculator {

  // ============================================================
  // Metric 1: 秒级弹幕发送速率 DPM (Danmaku Per Minute)
  // 窗口内弹幕数 * (60 / 窗口时长秒数) 换算为每分钟
  // ============================================================
  def computeDpm(entries: Seq[EnrichedDanmaku], windowDurationSec: Long,
                 windowStart: Long, windowEnd: Long): DpmResult = {
    if (entries.isEmpty) return emptyDpm(windowStart, windowEnd)

    val total = entries.size
    val uniqueSenders = entries.map(_.danmaku.sender_uid_hash).distinct.size
    val avgVideoTime = entries.map(_.danmaku.video_time).sum / total.toDouble
    val dpmValue = (total * (60.0 / windowDurationSec)).toInt

    val first = entries.head.danmaku
    DpmResult(
      video_id = first.video_id,
      video_title = first.video_title,
      video_partition = first.video_partition,
      up_id = first.up_id,
      up_name = first.up_name,
      dpm = dpmValue,
      unique_senders = uniqueSenders,
      avg_video_time = avgVideoTime,
      window_start = windowStart,
      window_end = windowEnd
    )
  }

  private def emptyDpm(ws: Long, we: Long): DpmResult =
    DpmResult("", "", "", 0, "", 0, 0, 0.0, ws, we)

  // ============================================================
  // Metric 2: 实时情感极性分布占比 (Positive/Neutral/Negative)
  // Metric 6: 热门激进言论捕获率 -> aggressive_count / total
  // Metric 7: UP主粉丝情感满意度指数 (0-100)
  // ============================================================
  def computeSentimentDist(entries: Seq[EnrichedDanmaku],
                           windowStart: Long, windowEnd: Long,
                           windowType: String): SentimentDistResult = {
    if (entries.isEmpty) return emptySentimentDist(ws = windowStart, we = windowEnd, wt = windowType)

    val total = entries.size
    val posCount = entries.count(_.nlp.sentiment_label == "POSITIVE")
    val neuCount = entries.count(_.nlp.sentiment_label == "NEUTRAL")
    val negCount = entries.count(_.nlp.sentiment_label == "NEGATIVE")
    val aggCount = entries.count(_.nlp.is_aggressive)

    val posRatio = posCount.toDouble / total
    val neuRatio = neuCount.toDouble / total
    val negRatio = negCount.toDouble / total
    val aggRatio = aggCount.toDouble / total

    // Metric 7: 综合情感满意度指数
    // 公式: (正向比 * 0.5 + (1-攻击比) * 0.3 + 活跃度 * 0.2) * 100
    val activityFactor = entries.map(_.danmaku.sender_uid_hash).distinct.size.toDouble / total
    val sentimentIndex = (
      posRatio * AppConfig.SatisfactionWeightPositive * 100 +
      (1.0 - aggRatio) * AppConfig.SatisfactionWeightAggressive * 100 +
      activityFactor * AppConfig.SatisfactionWeightActive * 100
    ).min(100.0)

    val first = entries.head.danmaku
    val videoTimes = entries.map(_.danmaku.video_time).sorted
    val vtStart = videoTimes.headOption
    val vtEnd = videoTimes.lastOption

    SentimentDistResult(
      video_id = first.video_id,
      video_title = first.video_title,
      video_partition = first.video_partition,
      up_id = first.up_id,
      up_name = first.up_name,
      total_danmaku = total,
      positive_count = posCount, neutral_count = neuCount, negative_count = negCount,
      positive_ratio = posRatio, neutral_ratio = neuRatio, negative_ratio = negRatio,
      sentiment_index = sentimentIndex,
      aggressive_count = aggCount, aggressive_ratio = aggRatio,
      video_time_start = vtStart, video_time_end = vtEnd,
      window_start = windowStart, window_end = windowEnd, window_type = windowType
    )
  }

  private def emptySentimentDist(ws: Long, we: Long, wt: String): SentimentDistResult =
    SentimentDistResult("", "", "", 0, "", 0, 0, 0, 0, 0.0, 0.0, 0.0, 50.0, 0, 0.0, None, None, ws, we, wt)

  // ============================================================
  // Metric 3: 正负情感极性比值趋势
  // Pos/(Neg+1), 比值骤降表示舆情恶化
  // ============================================================
  def computeSentimentRatio(posCount: Int, negCount: Int): Double = {
    posCount.toDouble / (negCount + 1).toDouble
  }

  // ============================================================
  // Metric 4: 10秒滑动窗口高频词 Top 20
  // 按 frequency 排序, 取前 N
  // ============================================================
  def computeHotWordsTop20(
    entries: Seq[EnrichedDanmaku],
    topN: Int, windowStart: Long, windowEnd: Long
  ): Seq[HotWordsResult] = {
    if (entries.isEmpty) return Seq.empty

    // 按 (video_id, keyword) 聚合
    val keywordGroups = entries.flatMap { e =>
      e.nlp.keywords.map { kw =>
        val key = (e.danmaku.video_id, kw, e.danmaku.video_partition)
        (key, e)
      }
    }

    val aggregated = keywordGroups.groupBy(_._1).map { case (key @ (vid, kw, part), pairs) =>
      val list = pairs.map(_._2).toSeq
      val freq = list.size
      val avgSentiment = list.map { e =>
        if (e.nlp.sentiment_label == "POSITIVE") 1.0
        else if (e.nlp.sentiment_label == "NEGATIVE") -1.0
        else 0.0
      }.sum / freq.toDouble.max(1.0)

      // 归一化到 0~1
      val sentimentAvg = (avgSentiment + 1.0) / 2.0

      HotWordsResult(
        video_id = vid, video_partition = part, keyword = kw,
        frequency = freq, sentiment_avg = sentimentAvg,
        is_negative_trend = avgSentiment < -0.3,
        window_start = windowStart, window_end = windowEnd
      )
    }.toSeq

    // 排序, 取 TopN
    aggregated.sortBy(-_.frequency).take(topN)
  }

  // ============================================================
  // Metric 5: 特定视频时间点情感暴跌检测
  // 将视频时间分成 10s 桶, 比较相邻桶的正向情感比变化
  // ============================================================
  def detectVideoTimeCrash(
    entries: Seq[EnrichedDanmaku], bucketSize: Double = 10.0
  ): Seq[SentimentCrashPoint] = {
    if (entries.size < 20) return Seq.empty

    val videoId = entries.head.danmaku.video_id

    // 按 10s 桶分组
    val bucketed = entries.groupBy { e =>
      (e.danmaku.video_time / bucketSize).toInt
    }.toSeq.sortBy(_._1)

    val crashes = scala.collection.mutable.ListBuffer[SentimentCrashPoint]()
    bucketed.sliding(2).foreach { case Seq((idx1, e1), (idx2, e2)) =>
      val pos1 = e1.count(_.nlp.sentiment_label == "POSITIVE").toDouble / e1.size.max(1)
      val pos2 = e2.count(_.nlp.sentiment_label == "POSITIVE").toDouble / e2.size.max(1)

      // 正向情感下降 >50% 视为暴跌
      if (pos1 > 0.3 && pos2 < pos1 * 0.5) {
        crashes += SentimentCrashPoint(
          video_id = videoId,
          video_time_start = idx1 * bucketSize,
          video_time_end = (idx2 + 1) * bucketSize,
          prev_positive_ratio = pos1,
          curr_positive_ratio = pos2,
          drop_pct = (1.0 - pos2 / pos1.max(0.001)) * 100.0
        )
      }
    }
    crashes.toSeq
  }

  // ============================================================
  // Metric 7: UP主粉丝情感满意度指数
  // ============================================================
  def computeUpSatisfaction(
    upId: Long, entries: Seq[EnrichedDanmaku],
    prevScores: Map[Long, Double], // 前窗口分数, 用于计算趋势
    windowStart: Long, windowEnd: Long
  ): UpSatisfactionResult = {
    val total = entries.size
    if (total == 0) {
      return UpSatisfactionResult(upId, "", 0, 0, 50.0, 0.5, 0.0, 0.0, "STABLE", windowStart, windowEnd)
    }

    val posRatio = entries.count(_.nlp.sentiment_label == "POSITIVE").toDouble / total
    val negRatio = entries.count(_.nlp.sentiment_label == "NEGATIVE").toDouble / total
    val aggRatio = entries.count(_.nlp.is_aggressive).toDouble / total
    val videoCount = entries.map(_.danmaku.video_id).distinct.size
    val upName = entries.head.danmaku.up_name

    // 满意度 = Pos*(1-Agg) + 活跃度
    val activeRatio = entries.map(_.danmaku.sender_uid_hash).distinct.size.toDouble / total
    val satisfaction = (
      posRatio * (1.0 - aggRatio) * AppConfig.SatisfactionWeightPositive * 100.0 +
      activeRatio * AppConfig.SatisfactionWeightActive * 100.0 +
      (1.0 - negRatio) * AppConfig.SatisfactionWeightAggressive * 100.0 * 0.5
    ).min(100.0).max(0.0)

    val trend = prevScores.get(upId) match {
      case Some(prev) if satisfaction > prev + 2.0 => "RISING"
      case Some(prev) if satisfaction < prev - 2.0 => "FALLING"
      case _ => "STABLE"
    }

    UpSatisfactionResult(
      up_id = upId, up_name = upName,
      video_count = videoCount, total_danmaku = total,
      satisfaction_score = satisfaction,
      positive_ratio = posRatio, negative_ratio = negRatio,
      aggressive_ratio = aggRatio,
      trend_direction = trend,
      window_start = windowStart, window_end = windowEnd
    )
  }

  // ============================================================
  // Metric 8: 全站突发热点视频 Top 20
  // DPM 增长率 = (当前DPM - 基线DPM) / 基线DPM
  // ============================================================
  def computeBurstVideos(
    currentDpms: Seq[DpmResult], baselineDpms: Map[String, Long]
  ): Seq[(String, String, String, Double)] = {
    currentDpms.map { dpm =>
      val baseline = baselineDpms.getOrElse(dpm.video_id, 1L).max(1L)
      val growthRate = dpm.dpm.toDouble / baseline.toDouble
      (dpm.video_id, dpm.video_title, dpm.video_partition, growthRate)
    }.filter(_._4 > 1.5)  // 增长率 > 50% 才算热点
    .sortBy(-_._4)
  }

  // ============================================================
  // Metric 9: 实时水军/刷屏嫌疑视频标记
  // 条件: 文本重复率 > 40% 且 发送者去重率 < 20%
  // ============================================================
  def detectWaterArmy(
    entries: Seq[EnrichedDanmaku], windowStart: Long, windowEnd: Long
  ): Option[WaterArmySuspect] = {
    val total = entries.size
    if (total < AppConfig.WaterArmyMinSamples) return None

    val uniqueTexts = entries.map(_.danmaku.danmaku_text).distinct.size
    val uniqueSenders = entries.map(_.danmaku.sender_uid_hash).distinct.size
    val duplicateRatio = 1.0 - uniqueTexts.toDouble / total
    val senderDedupRatio = uniqueSenders.toDouble / total

    val (level, reason) = {
      if (duplicateRatio > AppConfig.WaterArmyDuplicateThreshold &&
          senderDedupRatio < AppConfig.WaterArmyDedupThreshold) {
        ("HIGH", f"文本重复率${duplicateRatio * 100}%.0f%%, 发送者去重率${senderDedupRatio * 100}%.0f%%")
      } else if (duplicateRatio > AppConfig.WaterArmyDuplicateThreshold * 0.75 ||
                 senderDedupRatio < AppConfig.WaterArmyDedupThreshold * 1.5) {
        ("MEDIUM", "疑似刷屏行为")
      } else {
        ("NONE", "")
      }
    }

    if (level == "NONE") return None

    val first = entries.head.danmaku
    Some(WaterArmySuspect(
      video_id = first.video_id, video_title = first.video_title,
      up_id = first.up_id, up_name = first.up_name,
      total_danmaku = total,
      unique_text_count = uniqueTexts, duplicate_ratio = duplicateRatio,
      unique_sender_count = uniqueSenders, sender_dedup_ratio = senderDedupRatio,
      suspect_level = level, suspect_reason = reason,
      window_start = windowStart, window_end = windowEnd
    ))
  }

  // ============================================================
  // Metric 10: 弹幕活跃观众实时估数
  // = window 内去重 sender_uid_hash 数量
  // ============================================================
  def computeActiveAudience(entries: Seq[EnrichedDanmaku]): Int = {
    entries.map(_.danmaku.sender_uid_hash).distinct.size
  }

  // ============================================================
  // Metric 11: 分区实时舆情热度排行
  // 健康度 = 满意度*0.4 + DPM增长率归一化*0.3 + 弹幕质量*0.3
  // ============================================================
  def computePartitionRanking(
    entries: Seq[EnrichedDanmaku], dpmGrowth: Map[String, Double],
    windowStart: Long, windowEnd: Long
  ): Seq[PartitionStat] = {
    val byPartition = entries.groupBy(_.danmaku.video_partition)
    byPartition.map { case (partition, parts) =>
      val total = parts.size
      val posRatio = parts.count(_.nlp.sentiment_label == "POSITIVE").toDouble / total.max(1)
      val negRatio = parts.count(_.nlp.sentiment_label == "NEGATIVE").toDouble / total.max(1)
      val activeVideos = parts.map(_.danmaku.video_id).distinct.size
      val quality = computeQualityScore(parts)

      // 满意度 (0~100)
      val satisfaction = posRatio * 100.0
      // DPM 增长率归一化
      val dpmGrowthNorm = dpmGrowth.getOrElse(partition, 0.0).min(3.0) / 3.0 * 100.0

      val healthScore = (satisfaction * 0.4 + dpmGrowthNorm * 0.3 + quality * 0.3).min(100.0)

      PartitionStat(
        video_partition = partition,
        total_danmaku = total,
        positive_ratio = posRatio,
        negative_ratio = negRatio,
        health_score = healthScore,
        active_video_count = activeVideos,
        window_start = windowStart, window_end = windowEnd
      )
    }.toSeq.sortBy(-_.health_score)
  }

  // ============================================================
  // Metric 12: 弹幕文本质量评分
  // 有意义弹幕占比 (非纯数字/纯表情/打卡类)
  // ============================================================
  def computeQualityScore(entries: Seq[EnrichedDanmaku]): Double = {
    if (entries.isEmpty) return 0.0
    val meaningful = entries.count { e =>
      val text = e.danmaku.danmaku_text
      val stripped = text.replaceAll("[\\d\\p{Punct}\\s]", "")
      stripped.length >= 2 && !AppConfig.QualityMeaninglessSet.contains(text.trim)
    }
    meaningful.toDouble / entries.size * 100.0
  }
}
