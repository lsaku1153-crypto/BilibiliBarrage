package com.bilibili.opinion.parser

import com.bilibili.opinion.model.Danmaku

/**
 * 弹幕JSON解析与校验
 * 对应 BRD 4.1.5.2 Pipeline Step 1: JSON解析 -> Danmaku对象
 */
object DanmakuParser {

  private var parseAttempts = 0L
  private var parseSuccesses = 0L
  private var validateFailures = 0L

  /**
   * 解析JSON字符串为Danmaku对象
   * @return None if parsing fails or validation fails
   */
  def parse(json: String): Option[Danmaku] = {
    parseAttempts += 1
    if (parseAttempts <= 3) {
      System.err.println(s"[DanmakuParser DEBUG] Raw JSON #$parseAttempts (first 300 chars): ${json.take(300)}")
    }
    val result = Danmaku.fromJson(json)
    result match {
      case Some(dm) =>
        parseSuccesses += 1
        if (!validate(dm)) {
          validateFailures += 1
          if (validateFailures <= 3) {
            System.err.println(s"[DanmakuParser DEBUG] Validate failed: mode=${dm.danmaku_mode} pool=${dm.danmaku_pool} up_id=${dm.up_id} textLen=${dm.danmaku_text.length} uidHashEmpty=${dm.sender_uid_hash.isEmpty} videoId=${dm.video_id}")
          }
        }
      case None =>
        if (parseAttempts <= 3) {
          System.err.println(s"[DanmakuParser DEBUG] JSON parse failed for #$parseAttempts")
        }
    }
    if (parseAttempts % 100 == 0) {
      System.err.println(s"[DanmakuParser STATS] attempts=$parseAttempts successes=$parseSuccesses validateFailures=$validateFailures")
    }
    result.filter(validate)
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
