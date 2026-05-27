package com.bilibili.opinion.fault

import com.bilibili.opinion.config.AppConfig
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord, RecordMetadata}
import org.slf4j.{Logger, LoggerFactory}
import java.sql.{Connection, DriverManager, ResultSet}
import java.util.concurrent.{Executors, Future, TimeUnit}

/**
 * Kafka 容错与数据恢复机制
 * 对应 BRD 4.1.5.4: 采集网络波动与缓存容错流程
 *
 * 容错层级:
 * 1. 内存重试 (3次, 100ms/500ms/2s)
 * 2. SQLite 本地缓冲 (Kafka 不可达时)
 * 3. 后台恢复 Worker (每30s扫描 + 批量重发)
 * 4. 死信队列 (积压 >24h)
 */
object FaultTolerance {

  private val logger: Logger = LoggerFactory.getLogger(this.getClass)

  @volatile private var schedulerStarted = false

  /**
   * 带重试的消息发送
   * @return true = 发送成功, false = 已进入缓冲队列
   */
  def sendWithRetry(
    producer: KafkaProducer[String, String],
    record: ProducerRecord[String, String]
  ): Boolean = {
    var attempts = 0
    while (attempts < AppConfig.KafkaRetryMaxAttempts) {
      try {
        val future: Future[RecordMetadata] = producer.send(record)
        future.get(2000, TimeUnit.MILLISECONDS)
        return true
      } catch {
        case e: Exception =>
          attempts += 1
          logger.warn(s"Kafka send retry $attempts/${AppConfig.KafkaRetryMaxAttempts} " +
            s"for topic=${record.topic()}, key=${record.key()}")

          if (attempts >= AppConfig.KafkaRetryMaxAttempts) {
            // 所有重试耗尽 -> 写入 SQLite 缓冲区
            logger.error(s"All retries exhausted, buffering to SQLite: topic=${record.topic()}")
            try {
              SQLiteBuffer.store(record.topic(), record.key(), record.value())
            } catch {
              case ex: Exception =>
                logger.error(s"Failed to buffer to SQLite: ${ex.getMessage}")
            }
            return false
          }

          // 等待后重试
          val waitMs = AppConfig.KafkaRetryIntervalsMs(
            attempts.min(AppConfig.KafkaRetryIntervalsMs.size - 1).toInt
          )
          Thread.sleep(waitMs)
      }
    }
    false
  }

  /**
   * 启动后台恢复 Worker
   * 定期扫描 SQLite 缓冲表, 重新尝试发送到 Kafka
   */
  def startRecoveryWorker(producer: KafkaProducer[String, String]): Unit = {
    if (schedulerStarted) return
    schedulerStarted = true

    val scheduler = Executors.newSingleThreadScheduledExecutor()
    scheduler.scheduleAtFixedRate(
      new Runnable {
        override def run(): Unit = {
          try {
            val pending = SQLiteBuffer.loadPending(AppConfig.MysqlBatchSize)
            if (pending.nonEmpty) {
              logger.info(s"Recovery worker: found ${pending.size} pending records")

              pending.foreach { record =>
                val producerRecord = new ProducerRecord[String, String](
                  record.topic, record.key, record.value
                )
                val success = try {
                  val future = producer.send(producerRecord)
                  future.get(2000, TimeUnit.MILLISECONDS)
                  true
                } catch {
                  case _: Exception => false
                }

                if (success) {
                  SQLiteBuffer.markSent(record.id)
                } else {
                  SQLiteBuffer.incrementAttempts(record.id)

                  // 超过24小时 -> 移入死信队列
                  if (record.age > AppConfig.DeadLetterMaxAgeMs) {
                    SQLiteBuffer.moveToDeadLetter(record.id,
                      s"Exceeded max age ${AppConfig.DeadLetterMaxAgeMs}ms")
                    logger.error(s"Record moved to dead letter: id=${record.id}, " +
                      s"topic=${record.topic}, age=${record.age}ms")
                  }
                }
              }
            }
          } catch {
            case e: Exception =>
              logger.error(s"Recovery worker error: ${e.getMessage}")
          }
        }
      },
      AppConfig.RecoveryScanIntervalMs,
      AppConfig.RecoveryScanIntervalMs,
      TimeUnit.MILLISECONDS
    )

    logger.info("Recovery worker started")
  }

  /** 获取死信队列中的记录数 */
  def deadLetterCount(): Long = SQLiteBuffer.countDeadLetters()
}

// ============================================================
// SQLite 缓冲区实现
// ============================================================
case class BufferedRecord(
  id: Long, topic: String, key: String,
  value: String, createdAt: Long, age: Long, attempts: Int
)

object SQLiteBuffer {
  private val logger: Logger = LoggerFactory.getLogger(this.getClass)

  private lazy val conn: Connection = {
    Class.forName("org.sqlite.JDBC")
    val c = DriverManager.getConnection(s"jdbc:sqlite:${AppConfig.SqliteBufferPath}")

    // 创建缓冲表
    c.createStatement().execute(
      """CREATE TABLE IF NOT EXISTS kafka_buffer (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        topic TEXT NOT NULL,
        key TEXT,
        value TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        sent INTEGER DEFAULT 0,
        attempts INTEGER DEFAULT 0
      )"""
    )

    // 创建死信表
    c.createStatement().execute(
      """CREATE TABLE IF NOT EXISTS kafka_dead_letter (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        original_id INTEGER,
        topic TEXT NOT NULL,
        value TEXT NOT NULL,
        reason TEXT,
        moved_at INTEGER NOT NULL
      )"""
    )

    // 创建索引
    c.createStatement().execute(
      "CREATE INDEX IF NOT EXISTS idx_buffer_sent ON kafka_buffer(sent, created_at)"
    )

    c
  }

  /** 存储消息到缓冲表 */
  def store(topic: String, key: String, value: String): Long = {
    val sql = "INSERT INTO kafka_buffer (topic, key, value, created_at) VALUES (?,?,?,?)"
    val ps = conn.prepareStatement(sql)
    ps.setString(1, topic)
    ps.setString(2, if (key != null) key else "")
    ps.setString(3, value)
    ps.setLong(4, System.currentTimeMillis())
    ps.executeUpdate()
    val rs = ps.getGeneratedKeys
    val id = if (rs.next()) rs.getLong(1) else -1L
    ps.close()
    id
  }

  /** 加载待发送的记录 */
  def loadPending(limit: Int): Seq[BufferedRecord] = {
    val sql =
      s"""SELECT id, topic, key, value, created_at, attempts
         FROM kafka_buffer WHERE sent = 0
         ORDER BY created_at ASC LIMIT $limit"""
    val stmt = conn.createStatement()
    val rs = stmt.executeQuery(sql)
    val records = scala.collection.mutable.ListBuffer[BufferedRecord]()
    val now = System.currentTimeMillis()
    while (rs.next()) {
      val age = now - rs.getLong("created_at")
      records += BufferedRecord(
        id = rs.getLong("id"),
        topic = rs.getString("topic"),
        key = rs.getString("key"),
        value = rs.getString("value"),
        createdAt = rs.getLong("created_at"),
        age = age,
        attempts = rs.getInt("attempts")
      )
    }
    stmt.close()
    records.toSeq
  }

  /** 标记发送成功 */
  def markSent(id: Long): Unit = {
    val sql = "UPDATE kafka_buffer SET sent = 1 WHERE id = ?"
    val ps = conn.prepareStatement(sql)
    ps.setLong(1, id)
    ps.executeUpdate()
    ps.close()
  }

  /** 增加重试次数 */
  def incrementAttempts(id: Long): Unit = {
    val sql = "UPDATE kafka_buffer SET attempts = attempts + 1 WHERE id = ?"
    val ps = conn.prepareStatement(sql)
    ps.setLong(1, id)
    ps.executeUpdate()
    ps.close()
  }

  /** 移入死信队列 */
  def moveToDeadLetter(originalId: Long, reason: String): Unit = {
    // 查询原始记录
    val selectSql = "SELECT topic, value FROM kafka_buffer WHERE id = ?"
    val selectPs = conn.prepareStatement(selectSql)
    selectPs.setLong(1, originalId)
    val rs = selectPs.executeQuery()
    if (rs.next()) {
      val topic = rs.getString("topic")
      val value = rs.getString("value")

      // 插入死信表
      val insertSql =
        "INSERT INTO kafka_dead_letter (original_id, topic, value, reason, moved_at) VALUES (?,?,?,?,?)"
      val insertPs = conn.prepareStatement(insertSql)
      insertPs.setLong(1, originalId)
      insertPs.setString(2, topic)
      insertPs.setString(3, value)
      insertPs.setString(4, reason)
      insertPs.setLong(5, System.currentTimeMillis())
      insertPs.executeUpdate()
      insertPs.close()

      // 标记原记录为已发送
      markSent(originalId)
    }
    selectPs.close()
  }

  /** 死信队列计数 */
  def countDeadLetters(): Long = {
    val rs = conn.createStatement().executeQuery("SELECT COUNT(*) FROM kafka_dead_letter")
    val count = if (rs.next()) rs.getLong(1) else 0L
    rs.close()
    count
  }

  /** 清理已发送记录 (7天前) */
  def cleanupOld(olderThanMs: Long = 604800000L): Int = {
    val cutoff = System.currentTimeMillis() - olderThanMs
    val sql = "DELETE FROM kafka_buffer WHERE sent = 1 AND created_at < ?"
    val ps = conn.prepareStatement(sql)
    ps.setLong(1, cutoff)
    val deleted = ps.executeUpdate()
    ps.close()
    deleted
  }
}
