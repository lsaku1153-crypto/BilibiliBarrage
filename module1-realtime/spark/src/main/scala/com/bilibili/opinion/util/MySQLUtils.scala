package com.bilibili.opinion.util

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model._
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import java.sql.{Connection, DriverManager, PreparedStatement, Timestamp}
import java.time.Instant

/**
 * MySQL JDBC 工具类
 * 对应 BRD 4.1.6 各表批量INSERT操作
 *
 * 设计要点:
 * - 使用 ThreadLocal 连接池 (每个 Executor 线程一个连接)
 * - 批量 INSERT (500条/批) 减少数据库往返
 * - 不使用 Redis 缓存, 全部直写 MySQL
 */
object MySQLUtils {

  private val mapper = new ObjectMapper()
  mapper.registerModule(DefaultScalaModule)

  private val connLocal = new ThreadLocal[Connection]()

  private def getConnection(): Connection = {
    var conn = connLocal.get()
    if (conn == null || conn.isClosed) {
      Class.forName("com.mysql.cj.jdbc.Driver")
      conn = java.sql.DriverManager.getConnection(
        AppConfig.MysqlUrl, AppConfig.MysqlUser, AppConfig.MysqlPassword
      )
      conn.setAutoCommit(true)
      connLocal.set(conn)
    }
    conn
  }

  private def ts(millis: Long): Timestamp = new Timestamp(millis)

  // ============================================================
  // Stream A: DPM -> rt_dpm_stats
  // ============================================================
  def batchInsertDpm(results: Seq[DpmResult]): Int = {
    if (results.isEmpty) return 0
    val conn = getConnection()
    val sql =
      """INSERT INTO rt_dpm_stats
        (video_id, video_title, video_partition, up_id, up_name,
         dpm, unique_senders, avg_video_time, window_start, window_end)
        VALUES (?,?,?,?,?,?,?,?,?,?)"""
    val ps = conn.prepareStatement(sql)
    results.foreach { r =>
      ps.setString(1, r.video_id)
      ps.setString(2, r.video_title)
      ps.setString(3, r.video_partition)
      ps.setLong(4, r.up_id)
      ps.setString(5, r.up_name)
      ps.setInt(6, r.dpm)
      ps.setInt(7, r.unique_senders)
      ps.setDouble(8, r.avg_video_time)
      ps.setTimestamp(9, ts(r.window_start))
      ps.setTimestamp(10, ts(r.window_end))
      ps.addBatch()
    }
    val counts = ps.executeBatch()
    ps.close()
    counts.sum
  }

  // ============================================================
  // Stream B: Sentiment Distribution -> rt_sentiment_dist
  // ============================================================
  def batchInsertSentimentDist(results: Seq[SentimentDistResult]): Int = {
    if (results.isEmpty) return 0
    val conn = getConnection()
    val sql =
      """INSERT INTO rt_sentiment_dist
        (video_id, video_title, video_partition, up_id, up_name,
         total_danmaku, positive_count, neutral_count, negative_count,
         positive_ratio, neutral_ratio, negative_ratio, sentiment_index,
         aggressive_count, aggressive_ratio, video_time_start, video_time_end,
         window_start, window_end, window_type)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""
    val ps = conn.prepareStatement(sql)
    results.foreach { r =>
      ps.setString(1, r.video_id)
      ps.setString(2, r.video_title)
      ps.setString(3, r.video_partition)
      ps.setLong(4, r.up_id)
      ps.setString(5, r.up_name)
      ps.setInt(6, r.total_danmaku)
      ps.setInt(7, r.positive_count)
      ps.setInt(8, r.neutral_count)
      ps.setInt(9, r.negative_count)
      ps.setDouble(10, r.positive_ratio)
      ps.setDouble(11, r.neutral_ratio)
      ps.setDouble(12, r.negative_ratio)
      ps.setDouble(13, r.sentiment_index)
      ps.setInt(14, r.aggressive_count)
      ps.setDouble(15, r.aggressive_ratio)
      r.video_time_start.foreach(v => ps.setDouble(16, v))
      if (r.video_time_start.isEmpty) ps.setNull(16, java.sql.Types.DOUBLE)
      r.video_time_end.foreach(v => ps.setDouble(17, v))
      if (r.video_time_end.isEmpty) ps.setNull(17, java.sql.Types.DOUBLE)
      ps.setTimestamp(18, ts(r.window_start))
      ps.setTimestamp(19, ts(r.window_end))
      ps.setString(20, r.window_type)
      ps.addBatch()
    }
    val counts = ps.executeBatch()
    ps.close()
    counts.sum
  }

  // ============================================================
  // Stream C: Hot Words -> rt_hotwords
  // ============================================================
  def batchInsertHotwords(results: Seq[HotWordsResult]): Int = {
    if (results.isEmpty) return 0
    val conn = getConnection()
    val sql =
      """INSERT INTO rt_hotwords
        (video_id, video_partition, keyword, frequency, sentiment_avg,
         is_negative_trend, window_start, window_end)
        VALUES (?,?,?,?,?,?,?,?)"""
    val ps = conn.prepareStatement(sql)
    results.foreach { r =>
      ps.setString(1, r.video_id)
      ps.setString(2, r.video_partition)
      ps.setString(3, r.keyword)
      ps.setInt(4, r.frequency)
      ps.setDouble(5, r.sentiment_avg)
      ps.setInt(6, if (r.is_negative_trend) 1 else 0)
      ps.setTimestamp(7, ts(r.window_start))
      ps.setTimestamp(8, ts(r.window_end))
      ps.addBatch()
    }
    val counts = ps.executeBatch()
    ps.close()
    counts.sum
  }

  // ============================================================
  // Stream D: Alarm -> rt_alarm_events (单条插入, 报警事件不频繁)
  // ============================================================
  def insertAlarm(alarm: Alarm): Boolean = {
    val conn = getConnection()
    val sql =
      """INSERT INTO rt_alarm_events
        (alarm_id, alarm_type, video_id, video_title, video_partition,
         up_id, up_name, severity, alarm_time, trigger_condition,
         trigger_value_json, video_time_start, video_time_end,
         sample_danmaku_json, top_keywords_json, estimated_audience)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""
    val ps = conn.prepareStatement(sql)
    ps.setString(1, alarm.alarm_id)
    ps.setString(2, alarm.alarm_type)
    ps.setString(3, alarm.video_id)
    ps.setString(4, alarm.video_title)
    ps.setString(5, alarm.video_partition)
    ps.setLong(6, alarm.up_id)
    ps.setString(7, alarm.up_name)
    ps.setString(8, alarm.severity)
    ps.setString(9, alarm.alarm_time)
    ps.setString(10, alarm.trigger_condition)
    ps.setString(11, mapper.writeValueAsString(alarm.trigger_value))
    alarm.video_time_start.foreach(v => ps.setDouble(12, v))
    if (alarm.video_time_start.isEmpty) ps.setNull(12, java.sql.Types.DOUBLE)
    alarm.video_time_end.foreach(v => ps.setDouble(13, v))
    if (alarm.video_time_end.isEmpty) ps.setNull(13, java.sql.Types.DOUBLE)
    ps.setString(14, mapper.writeValueAsString(alarm.sample_danmaku))
    ps.setString(15, mapper.writeValueAsString(alarm.top_keywords))
    ps.setLong(16, alarm.estimated_affected_viewers)
    val result = ps.executeUpdate() > 0
    ps.close()
    result
  }

  // ============================================================
  // Stream E: UP Satisfaction -> rt_up_sentiment_index
  // ============================================================
  def batchInsertUpSatisfaction(results: Seq[UpSatisfactionResult]): Int = {
    if (results.isEmpty) return 0
    val conn = getConnection()
    val sql =
      """INSERT INTO rt_up_sentiment_index
        (up_id, up_name, video_count, total_danmaku, satisfaction_score,
         positive_ratio, negative_ratio, aggressive_ratio, trend_direction,
         window_start, window_end)
        VALUES (?,?,?,?,?,?,?,?,?,?,?)"""
    val ps = conn.prepareStatement(sql)
    results.foreach { r =>
      ps.setLong(1, r.up_id)
      ps.setString(2, r.up_name)
      ps.setInt(3, r.video_count)
      ps.setInt(4, r.total_danmaku)
      ps.setDouble(5, r.satisfaction_score)
      ps.setDouble(6, r.positive_ratio)
      ps.setDouble(7, r.negative_ratio)
      ps.setDouble(8, r.aggressive_ratio)
      ps.setString(9, r.trend_direction)
      ps.setTimestamp(10, ts(r.window_start))
      ps.setTimestamp(11, ts(r.window_end))
      ps.addBatch()
    }
    val counts = ps.executeBatch()
    ps.close()
    counts.sum
  }

  // ============================================================
  // Stream E: Water Army -> rt_water_army_suspect
  // ============================================================
  def batchInsertWaterArmy(results: Seq[WaterArmySuspect]): Int = {
    if (results.isEmpty) return 0
    val conn = getConnection()
    val sql =
      """INSERT INTO rt_water_army_suspect
        (video_id, video_title, up_id, up_name, total_danmaku,
         unique_text_count, duplicate_ratio, unique_sender_count,
         sender_dedup_ratio, suspect_level, suspect_reason,
         window_start, window_end)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)"""
    val ps = conn.prepareStatement(sql)
    results.foreach { r =>
      ps.setString(1, r.video_id)
      ps.setString(2, r.video_title)
      ps.setLong(3, r.up_id)
      ps.setString(4, r.up_name)
      ps.setInt(5, r.total_danmaku)
      ps.setInt(6, r.unique_text_count)
      ps.setDouble(7, r.duplicate_ratio)
      ps.setInt(8, r.unique_sender_count)
      ps.setDouble(9, r.sender_dedup_ratio)
      ps.setString(10, r.suspect_level)
      ps.setString(11, r.suspect_reason)
      ps.setTimestamp(12, ts(r.window_start))
      ps.setTimestamp(13, ts(r.window_end))
      ps.addBatch()
    }
    val counts = ps.executeBatch()
    ps.close()
    counts.sum
  }

  // ============================================================
  // 辅助查询: 获取视频近期DPM基线 (用于 DPM_SPIKE 报警)
  // ============================================================
  def getBaselineDpm(videoId: String): Long = {
    try {
      val conn = getConnection()
      val sql =
        """SELECT COALESCE(AVG(dpm), 0)
          FROM rt_dpm_stats
          WHERE video_id = ?
          AND window_end >= DATE_SUB(NOW(), INTERVAL 30 MINUTE)"""
      val ps = conn.prepareStatement(sql)
      ps.setString(1, videoId)
      val rs = ps.executeQuery()
      val result = if (rs.next()) rs.getLong(1) else 0L
      rs.close(); ps.close()
      result
    } catch {
      case _: Exception => 0L
    }
  }

  /** 关闭当前线程的数据库连接 */
  def closeConnection(): Unit = {
    try {
      val conn = connLocal.get()
      if (conn != null && !conn.isClosed) conn.close()
    } catch { case _: Exception => }
    connLocal.remove()
  }
}
