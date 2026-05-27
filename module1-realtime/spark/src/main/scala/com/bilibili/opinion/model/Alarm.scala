package com.bilibili.opinion.model

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule

/**
 * 报警触发指标值 — 对应 BRD 4.1.2.3 trigger_value
 */
case class TriggerValue(
  negative_ratio: Double,
  positive_ratio: Double,
  dpm: Long,
  baseline_dpm: Long
)

/**
 * 舆情异常报警事件 — 对应 BRD 4.1.2.3 JSON Schema
 */
case class Alarm(
  alarm_id: String,
  alarm_type: String,
  video_id: String,
  video_title: String,
  video_partition: String,
  up_id: Long,
  up_name: String,
  severity: String,
  alarm_time: String,
  trigger_condition: String,
  trigger_value: TriggerValue,
  video_time_start: Option[Double],
  video_time_end: Option[Double],
  sample_danmaku: Seq[String],
  top_keywords: Seq[String],
  estimated_affected_viewers: Long
)

object Alarm {
  private val mapper: ObjectMapper = {
    val m = new ObjectMapper()
    m.registerModule(DefaultScalaModule)
    m
  }

  def toJson(alarm: Alarm): String = mapper.writeValueAsString(alarm)

  // 报警类型常量
  val TYPE_SENTIMENT_CRASH = "SENTIMENT_CRASH"
  val TYPE_DPM_SPIKE = "DPM_SPIKE"
  val TYPE_AGGRESSIVE_SURGE = "AGGRESSIVE_SURGE"
  val TYPE_SENSITIVE_CLUSTER = "SENSITIVE_CLUSTER"
  val TYPE_WATER_ARMY = "WATER_ARMY"

  // 严重级别常量
  val SEV_CRITICAL = "CRITICAL"
  val SEV_HIGH = "HIGH"
  val SEV_MEDIUM = "MEDIUM"
  val SEV_LOW = "LOW"
}
