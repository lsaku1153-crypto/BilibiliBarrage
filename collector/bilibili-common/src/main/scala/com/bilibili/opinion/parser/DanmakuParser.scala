package com.bilibili.opinion.parser

import com.bilibili.opinion.model.Danmaku

/**
 * 弹幕JSON解析与校验
 * 对应 BRD 4.1.5.2 Pipeline Step 1: JSON解析 -> Danmaku对象
 */
object DanmakuParser {

  /**
   * 解析JSON字符串为Danmaku对象
   * @return None if parsing fails or validation fails
   */
  def parse(json: String): Option[Danmaku] = {
    Danmaku.fromJson(json).filter(validate)
  }

  /**
   * 字段合法性校验 (BRD 4.1.2.1 字段约束)
   */
  def validate(dm: Danmaku): Boolean = {
    dm.danmaku_id.nonEmpty &&
    dm.video_id.nonEmpty &&
    isValidVideoId(dm.video_id) &&
    dm.danmaku_text.nonEmpty &&
    dm.danmaku_text.length <= 100 &&
    dm.video_partition.nonEmpty &&
    dm.up_id > 0 &&
    dm.up_name.nonEmpty &&
    dm.video_time >= 0.0 &&
    dm.send_timestamp.nonEmpty &&
    dm.sender_uid_hash.nonEmpty &&
    dm.danmaku_mode >= 1 && dm.danmaku_mode <= 5
  }

  /**
   * 视频ID格式校验: BV号或AV号
   */
  def isValidVideoId(videoId: String): Boolean = {
    videoId.matches("^(BV[a-zA-Z0-9]{10}|av\\d+)$")
  }

  /**
   * 判断弹幕池类型
   * 0=普通池, 1=字幕池, 2=特殊池
   */
  def isNormalPool(dm: Danmaku): Boolean = dm.danmaku_pool == 0

  /**
   * 是否跳过此弹幕 (纯数字/纯符号/空内容)
   */
  def isSkipCandidate(text: String): Boolean = {
    val stripped = text.replaceAll("[\\d\\p{Punct}\\s]", "")
    stripped.length < 2
  }
}
