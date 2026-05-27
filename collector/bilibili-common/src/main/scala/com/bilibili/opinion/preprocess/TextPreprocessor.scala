package com.bilibili.opinion.preprocess

import com.bilibili.opinion.config.AppConfig

/**
 * 弹幕文本预处理 (Scala端)
 * 对应 BRD NLP 管线 Step 1: 全半角转换、去特殊字符、Emoji替换
 *
 * 在弹幕进入Python NLP Worker之前做轻量清洗,
 * 减少跨进程数据传输量
 */
object TextPreprocessor {

  /** 全角转半角 */
  def fullToHalf(text: String): String = {
    val sb = new StringBuilder(text.length)
    text.foreach { ch =>
      val code = ch.toInt
      if (code >= 0xFF01 && code <= 0xFF5E) {
        sb.append((code - 0xFEE0).toChar)
      } else if (code == 0x3000) {
        sb.append(' ')
      } else {
        sb.append(ch)
      }
    }
    sb.toString()
  }

  /** 去除URL */
  def removeUrls(text: String): String = {
    text.replaceAll("https?://\\S+|www\\.\\S+", "")
  }

  /** 去除控制字符 */
  def removeControlChars(text: String): String = {
    text.replaceAll("[\\x00-\\x08\\x0B\\x0C\\x0E-\\x1F\\x7F]", "")
  }

  /** 去除HTML标签 */
  def removeHtmlTags(text: String): String = {
    text.replaceAll("<[^>]+>", "")
  }

  /** Emoji替换为占位符 */
  def replaceEmoji(text: String): String = {
    text.replaceAll(
      "[\\x{1F600}-\\x{1F64F}\\x{1F300}-\\x{1F5FF}" +
      "\\x{1F680}-\\x{1F6FF}\\x{1F1E0}-\\x{1F1FF}" +
      "\\x{2600}-\\x{27BF}\\x{FE00}-\\x{FE0F}" +
      "\\x{1F900}-\\x{1F9FF}\\x{1FA00}-\\x{1FA6F}" +
      "\\x{1FA70}-\\x{1FAFF}]+",
      AppConfig.EmojiPlaceholder
    )
  }

  /** 规整连续重复字符 (哈哈哈哈 -> 哈哈) */
  def normalizeRepeats(text: String): String = {
    text.replaceAll("(.)\\1{3,}", "$1$1")
  }

  /**
   * 完整预处理管线
   * @return 清洗后文本, 空字符串表示应丢弃此弹幕
   */
  def preprocess(text: String): String = {
    if (text == null || text.isEmpty) return ""

    var cleaned = text.trim
    cleaned = removeUrls(cleaned)
    cleaned = removeHtmlTags(cleaned)
    cleaned = fullToHalf(cleaned)
    cleaned = removeControlChars(cleaned)
    cleaned = replaceEmoji(cleaned)
    cleaned = normalizeRepeats(cleaned)
    cleaned = cleaned.trim

    // 纯占位符无意义
    if (cleaned == AppConfig.EmojiPlaceholder) "" else cleaned
  }

  /** 判断是否有实际语义 */
  def isMeaningful(text: String): Boolean = {
    if (text == null || text.length < AppConfig.MinMeaningfulLength) return false
    val stripped = text.replaceAll("[\\p{Punct}\\s\\d]", "")
    stripped.length >= AppConfig.MinMeaningfulLength
  }
}
