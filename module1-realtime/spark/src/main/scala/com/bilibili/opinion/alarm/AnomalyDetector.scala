package com.bilibili.opinion.alarm

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model._
import com.bilibili.opinion.util.MySQLUtils
import org.apache.spark.rdd.RDD
import org.apache.spark.streaming.dstream.DStream
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

/**
 * 舆情异常检测器 — 5种报警类型
 * 对应 BRD 4.1.3 (Metrics 5,8,9) 和 4.1.5.3 (报警流转)
 *
 * 5种报警:
 * 1. SENTIMENT_CRASH — 情感极性瞬间逆转 (CRITICAL)
 * 2. DPM_SPIKE — 弹幕瞬时飙升 (HIGH)
 * 3. AGGRESSIVE_SURGE — 攻击性弹幕激增 (HIGH)
 * 4. SENSITIVE_CLUSTER — 敏感关键词集群 (MEDIUM)
 * 5. WATER_ARMY — 水军/刷屏嫌疑 (MEDIUM)
 */
object AnomalyDetector {

  private val alarmSeq = new AtomicLong(0L)

  /**
   * 主入口: 对窗口聚合后的 EnrichedDanmaku 执行全部 5 种检测
   * @param windowed 窗口化后的 DStream
   * @return 报警事件的 DStream
   */
  def detectAll(windowed: DStream[EnrichedDanmaku]): DStream[Alarm] = {
    windowed.transform { rdd =>
      if (rdd.isEmpty()) return rdd.sparkContext.emptyRDD[Alarm]

      val allEntries = rdd.collect().toSeq
      val byVideo: Map[String, Seq[EnrichedDanmaku]] = allEntries.groupBy(_.danmaku.video_id)

      val alarms = byVideo.flatMap { case (_, entries) =>
        val list = entries.toSeq

        // Run all detectors
        detectSentimentCrash(list) ++
        detectDpmSpike(list) ++
        detectAggressiveSurge(list) ++
        detectSensitiveCluster(list) ++
        detectWaterArmy(list)
      }.toSeq

      rdd.sparkContext.parallelize(alarms)
    }
  }

  // ============================================================
  // Alarm 1: SENTIMENT_CRASH
  // 条件: 负向弹幕比例 > 0.6, 且窗口内样本数 >= 10
  // 级别: CRITICAL
  // ============================================================
  private[alarm] def detectSentimentCrash(entries: Seq[EnrichedDanmaku]): Option[Alarm] = {
    val total = entries.size
    if (total < AppConfig.SentimentCrashMinSamples) return None

    val negCount = entries.count(_.nlp.sentiment_label == "NEGATIVE")
    val posCount = entries.count(_.nlp.sentiment_label == "POSITIVE")
    val negRatio = negCount.toDouble / total

    if (negRatio <= AppConfig.SentimentCrashThreshold) return None

    val first = entries.head
    val vid = first.danmaku.video_id
    val baselineDpm = MySQLUtils.getBaselineDpm(vid)
    val dpm = entries.size * 6L  // 10s窗口换算为DPM

    // 样本弹幕 (取负向弹幕前5条)
    val samples = entries.filter(_.nlp.sentiment_label == "NEGATIVE")
      .take(5).map(_.danmaku.danmaku_text)

    // 高频关键词 (负向弹幕关键词)
    val allKeywords = entries.filter(_.nlp.sentiment_label == "NEGATIVE")
      .flatMap(_.nlp.keywords)
    val topKeywords = allKeywords.groupBy(identity)
      .view.mapValues(_.size).toSeq.sortBy(-_._2).take(5).map(_._1)

    val videoTimes = entries.map(_.danmaku.video_time).sorted
    val affected = entries.map(_.danmaku.sender_uid_hash).distinct.size.toLong

    Some(Alarm(
      alarm_id = generateAlarmId(),
      alarm_type = Alarm.TYPE_SENTIMENT_CRASH,
      video_id = vid,
      video_title = first.danmaku.video_title,
      video_partition = first.danmaku.video_partition,
      up_id = first.danmaku.up_id,
      up_name = first.danmaku.up_name,
      severity = Alarm.SEV_CRITICAL,
      alarm_time = Instant.now().toString,
      trigger_condition = f"negative_ratio=$negRatio%.4f > ${AppConfig.SentimentCrashThreshold} within 10s window",
      trigger_value = TriggerValue(
        negative_ratio = negRatio,
        positive_ratio = posCount.toDouble / total,
        dpm = dpm,
        baseline_dpm = baselineDpm
      ),
      video_time_start = videoTimes.headOption,
      video_time_end = videoTimes.lastOption,
      sample_danmaku = samples,
      top_keywords = topKeywords,
      estimated_affected_viewers = affected
    ))
  }

  // ============================================================
  // Alarm 2: DPM_SPIKE
  // 条件: 当前DPM > 基线DPM * 5
  // 级别: HIGH
  // ============================================================
  private[alarm] def detectDpmSpike(entries: Seq[EnrichedDanmaku]): Option[Alarm] = {
    val total = entries.size
    if (total < AppConfig.DpmSpikeMinSamples) return None

    val first = entries.head
    val vid = first.danmaku.video_id
    val baselineDpm = MySQLUtils.getBaselineDpm(vid)
    val dpm = entries.size * 6L  // 10s -> per minute

    if (baselineDpm <= 0 || dpm <= baselineDpm * AppConfig.DpmSpikeMultiplier) return None

    val posCount = entries.count(_.nlp.sentiment_label == "POSITIVE")
    val negCount = entries.count(_.nlp.sentiment_label == "NEGATIVE")
    val samples = entries.take(5).map(_.danmaku.danmaku_text)
    val affected = entries.map(_.danmaku.sender_uid_hash).distinct.size.toLong

    Some(Alarm(
      alarm_id = generateAlarmId(),
      alarm_type = Alarm.TYPE_DPM_SPIKE,
      video_id = vid,
      video_title = first.danmaku.video_title,
      video_partition = first.danmaku.video_partition,
      up_id = first.danmaku.up_id,
      up_name = first.danmaku.up_name,
      severity = Alarm.SEV_HIGH,
      alarm_time = Instant.now().toString,
      trigger_condition = f"DPM=$dpm > ${baselineDpm * AppConfig.DpmSpikeMultiplier} (baseline=$baselineDpm)",
      trigger_value = TriggerValue(
        negative_ratio = negCount.toDouble / total,
        positive_ratio = posCount.toDouble / total,
        dpm = dpm,
        baseline_dpm = baselineDpm
      ),
      video_time_start = None, video_time_end = None,
      sample_danmaku = samples,
      top_keywords = Seq.empty,
      estimated_affected_viewers = affected
    ))
  }

  // ============================================================
  // Alarm 3: AGGRESSIVE_SURGE
  // 条件: 攻击性弹幕比例 > 0.3 (在30s窗口内)
  // 级别: HIGH
  // ============================================================
  private[alarm] def detectAggressiveSurge(entries: Seq[EnrichedDanmaku]): Option[Alarm] = {
    val total = entries.size
    if (total < AppConfig.AggressiveSurgeMinSamples) return None

    val aggCount = entries.count(_.nlp.is_aggressive)
    val aggRatio = aggCount.toDouble / total

    if (aggRatio <= AppConfig.AggressiveSurgeThreshold) return None

    val first = entries.head
    val samples = entries.filter(_.nlp.is_aggressive).take(5).map(_.danmaku.danmaku_text)
    val keywords = entries.filter(_.nlp.is_aggressive).flatMap(_.nlp.keywords)
      .groupBy(identity).view.mapValues(_.size).toSeq.sortBy(-_._2).take(5).map(_._1)
    val affected = entries.map(_.danmaku.sender_uid_hash).distinct.size.toLong

    Some(Alarm(
      alarm_id = generateAlarmId(),
      alarm_type = Alarm.TYPE_AGGRESSIVE_SURGE,
      video_id = first.danmaku.video_id,
      video_title = first.danmaku.video_title,
      video_partition = first.danmaku.video_partition,
      up_id = first.danmaku.up_id,
      up_name = first.danmaku.up_name,
      severity = Alarm.SEV_HIGH,
      alarm_time = Instant.now().toString,
      trigger_condition = f"aggressive_ratio=$aggRatio%.4f > ${AppConfig.AggressiveSurgeThreshold}",
      trigger_value = TriggerValue(
        negative_ratio = aggRatio,
        positive_ratio = entries.count(_.nlp.sentiment_label == "POSITIVE").toDouble / total,
        dpm = entries.size * 6L,
        baseline_dpm = MySQLUtils.getBaselineDpm(first.danmaku.video_id)
      ),
      video_time_start = None, video_time_end = None,
      sample_danmaku = samples,
      top_keywords = keywords,
      estimated_affected_viewers = affected
    ))
  }

  // ============================================================
  // Alarm 4: SENSITIVE_CLUSTER
  // 条件: 敏感词出现次数 >= 阈值 (5次)
  // 级别: MEDIUM
  // ============================================================
  private[alarm] def detectSensitiveCluster(entries: Seq[EnrichedDanmaku]): Option[Alarm] = {
    val sensitiveEntries = entries.filter(_.nlp.contains_sensitive)
    if (sensitiveEntries.size < AppConfig.SensitiveClusterThreshold) return None

    val first = sensitiveEntries.head
    val allSensitive = sensitiveEntries.flatMap(_.nlp.sensitive_categories)
      .groupBy(identity).view.mapValues(_.size).toSeq

    Some(Alarm(
      alarm_id = generateAlarmId(),
      alarm_type = Alarm.TYPE_SENSITIVE_CLUSTER,
      video_id = first.danmaku.video_id,
      video_title = first.danmaku.video_title,
      video_partition = first.danmaku.video_partition,
      up_id = first.danmaku.up_id,
      up_name = first.danmaku.up_name,
      severity = Alarm.SEV_MEDIUM,
      alarm_time = Instant.now().toString,
      trigger_condition =
        s"sensitive key count=${sensitiveEntries.size} >= ${AppConfig.SensitiveClusterThreshold}",
      trigger_value = TriggerValue(
        negative_ratio = 0.0,
        positive_ratio = 0.0,
        dpm = entries.size * 6L,
        baseline_dpm = MySQLUtils.getBaselineDpm(first.danmaku.video_id)
      ),
      video_time_start = None, video_time_end = None,
      sample_danmaku = sensitiveEntries.take(5).map(_.danmaku.danmaku_text),
      top_keywords = allSensitive.map(_._1),
      estimated_affected_viewers = entries.map(_.danmaku.sender_uid_hash).distinct.size.toLong
    ))
  }

  // ============================================================
  // Alarm 5: WATER_ARMY
  // 条件: 文本重复率 > 0.4 AND 发送者去重率 < 0.2
  // 级别: MEDIUM
  // ============================================================
  private[alarm] def detectWaterArmy(entries: Seq[EnrichedDanmaku]): Option[Alarm] = {
    val total = entries.size
    if (total < AppConfig.WaterArmyMinSamples) return None

    val uniqueTexts = entries.map(_.danmaku.danmaku_text).distinct.size
    val uniqueSenders = entries.map(_.danmaku.sender_uid_hash).distinct.size
    val dupRatio = 1.0 - uniqueTexts.toDouble / total
    val dedupRatio = uniqueSenders.toDouble / total

    if (!(dupRatio > AppConfig.WaterArmyDuplicateThreshold &&
          dedupRatio < AppConfig.WaterArmyDedupThreshold)) return None

    val first = entries.head
    val samples = entries.groupBy(_.danmaku.danmaku_text)
      .view.mapValues(_.size).toSeq.sortBy(-_._2).take(3)
      .map { case (text, count) => s"[$count条] $text" }

    Some(Alarm(
      alarm_id = generateAlarmId(),
      alarm_type = Alarm.TYPE_WATER_ARMY,
      video_id = first.danmaku.video_id,
      video_title = first.danmaku.video_title,
      video_partition = first.danmaku.video_partition,
      up_id = first.danmaku.up_id,
      up_name = first.danmaku.up_name,
      severity = Alarm.SEV_MEDIUM,
      alarm_time = Instant.now().toString,
      trigger_condition =
        f"dup_ratio=$dupRatio%.4f > ${AppConfig.WaterArmyDuplicateThreshold} " +
        f"AND dedup=$dedupRatio%.4f < ${AppConfig.WaterArmyDedupThreshold}",
      trigger_value = TriggerValue(
        negative_ratio = 0.0,
        positive_ratio = 0.0,
        dpm = entries.size * 6L,
        baseline_dpm = MySQLUtils.getBaselineDpm(first.danmaku.video_id)
      ),
      video_time_start = None, video_time_end = None,
      sample_danmaku = samples,
      top_keywords = entries.flatMap(_.nlp.keywords).distinct.take(5),
      estimated_affected_viewers = entries.map(_.danmaku.sender_uid_hash).distinct.size.toLong
    ))
  }

  /** 生成唯一报警ID */
  private def generateAlarmId(): String = {
    val ts = System.currentTimeMillis()
    val seq = alarmSeq.incrementAndGet()
    s"alarm_${ts}_$seq"
  }
}
