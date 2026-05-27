package com.bilibili.opinion.model

import com.fasterxml.jackson.databind.{DeserializationFeature, ObjectMapper}
import com.fasterxml.jackson.module.scala.DefaultScalaModule

/**
 * NLP情感分析结果 — 对应 BRD 4.1.2.2 JSON Schema
 */
case class NlpResult(
  danmaku_id: String,
  video_id: String,
  video_partition: String,
  up_id: Long,
  up_name: String,
  danmaku_text: String,
  video_time: Double,
  send_timestamp: String,
  sender_uid_hash: String,
  nlp_timestamp: String,
  nlp_latency_ms: Long,
  segmented_text: Seq[String],
  sentiment_label: String,
  sentiment_positive_score: Double,
  sentiment_neutral_score: Double,
  sentiment_negative_score: Double,
  emotion_category: String,
  keywords: Seq[String],
  is_aggressive: Boolean,
  is_spam: Boolean,
  contains_sensitive: Boolean,
  sensitive_categories: Seq[String]
)

object NlpResult {
  private val mapper: ObjectMapper = {
    val m = new ObjectMapper()
    m.registerModule(DefaultScalaModule)
    m.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
    m
  }

  def fromJson(json: String): Option[NlpResult] = {
    try {
      Some(mapper.readValue(json, classOf[NlpResult]))
    } catch {
      case _: Exception => None
    }
  }

  def toJson(result: NlpResult): String = mapper.writeValueAsString(result)
}

/** Danmaku与NlpResult的合并结构, 供下游窗口聚合使用 */
case class EnrichedDanmaku(danmaku: Danmaku, nlp: NlpResult)
