package com.bilibili.opinion.model

/**
 * 窗口聚合中间结果数据结构
 * 对应 BRD 4.1.3 各指标输出和 4.1.6 MySQL 表结构
 */

/** Stream A: DPM 窗口聚合结果 -> MySQL rt_dpm_stats */
case class DpmResult(
  video_id: String,
  video_title: String,
  video_partition: String,
  up_id: Long,
  up_name: String,
  dpm: Int,
  unique_senders: Int,
  avg_video_time: Double,
  window_start: Long,
  window_end: Long
)

/** Stream B: 情感分布窗口聚合结果 -> MySQL rt_sentiment_dist */
case class SentimentDistResult(
  video_id: String,
  video_title: String,
  video_partition: String,
  up_id: Long,
  up_name: String,
  total_danmaku: Int,
  positive_count: Int,
  neutral_count: Int,
  negative_count: Int,
  positive_ratio: Double,
  neutral_ratio: Double,
  negative_ratio: Double,
  sentiment_index: Double,
  aggressive_count: Int,
  aggressive_ratio: Double,
  video_time_start: Option[Double],
  video_time_end: Option[Double],
  window_start: Long,
  window_end: Long,
  window_type: String
)

/** Stream C: 高频词统计结果 -> MySQL rt_hotwords */
case class HotWordsResult(
  video_id: String,
  video_partition: String,
  keyword: String,
  frequency: Int,
  sentiment_avg: Double,
  is_negative_trend: Boolean,
  window_start: Long,
  window_end: Long
)

/** Stream E: UP主满意度 -> MySQL rt_up_sentiment_index */
case class UpSatisfactionResult(
  up_id: Long,
  up_name: String,
  video_count: Int,
  total_danmaku: Int,
  satisfaction_score: Double,
  positive_ratio: Double,
  negative_ratio: Double,
  aggressive_ratio: Double,
  trend_direction: String,
  window_start: Long,
  window_end: Long
)

/** Stream E: 水军嫌疑 -> MySQL rt_water_army_suspect */
case class WaterArmySuspect(
  video_id: String,
  video_title: String,
  up_id: Long,
  up_name: String,
  total_danmaku: Int,
  unique_text_count: Int,
  duplicate_ratio: Double,
  unique_sender_count: Int,
  sender_dedup_ratio: Double,
  suspect_level: String,
  suspect_reason: String,
  window_start: Long,
  window_end: Long
)

/** 分区舆情统计 (Metric 11) */
case class PartitionStat(
  video_partition: String,
  total_danmaku: Int,
  positive_ratio: Double,
  negative_ratio: Double,
  health_score: Double,
  active_video_count: Int,
  window_start: Long,
  window_end: Long
)

/** 情感暴跌检测结果 (Metric 5) */
case class SentimentCrashPoint(
  video_id: String,
  video_time_start: Double,
  video_time_end: Double,
  prev_positive_ratio: Double,
  curr_positive_ratio: Double,
  drop_pct: Double
)
