package com.bilibili.opinion.model

import com.fasterxml.jackson.databind.{DeserializationFeature, ObjectMapper}
import com.fasterxml.jackson.module.scala.DefaultScalaModule

/**
 * 原始弹幕数据模型 — 对应 BRD 4.1.2.1 JSON Schema
 */
case class Danmaku(
  danmaku_id: String,
  video_id: String,
  video_title: String,
  video_partition: String,
  video_sub_partition: Option[String],
  up_id: Long,
  up_name: String,
  danmaku_text: String,
  danmaku_text_raw: String,
  danmaku_color: Option[Int],
  danmaku_mode: Int,
  danmaku_font_size: Option[Int],
  video_time: Double,
  send_timestamp: String,
  sender_uid: Long,
  sender_uid_hash: String,
  sender_is_vip: Option[Boolean],
  sender_level: Option[Int],
  danmaku_pool: Int,
  collect_timestamp: String
)

object Danmaku {
  private val mapper: ObjectMapper = {
    val m = new ObjectMapper()
    m.registerModule(DefaultScalaModule)
    m.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
    m
  }

  def fromJson(json: String): Option[Danmaku] = {
    try {
      Some(mapper.readValue(json, classOf[Danmaku]))
    } catch {
      case _: Exception => None
    }
  }

  def toJson(dm: Danmaku): String = mapper.writeValueAsString(dm)

  /** 发送给Python NLP Worker的精简JSON (只传必要字段,减少序列化开销) */
  def toNlpInputJson(dm: Danmaku): String = {
    s"""{"danmaku_id":"${escapeJson(dm.danmaku_id)}","video_id":"${escapeJson(dm.video_id)}",""" +
    s""""video_partition":"${escapeJson(dm.video_partition)}","up_id":${dm.up_id},""" +
    s""""up_name":"${escapeJson(dm.up_name)}","danmaku_text":"${escapeJson(dm.danmaku_text)}",""" +
    s""""video_time":${dm.video_time},"send_timestamp":"${escapeJson(dm.send_timestamp)}",""" +
    s""""sender_uid_hash":"${escapeJson(dm.sender_uid_hash)}","sender_level":${dm.sender_level.getOrElse(0)},""" +
    s""""danmaku_pool":${dm.danmaku_pool}}"""
  }

  private def escapeJson(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
}
