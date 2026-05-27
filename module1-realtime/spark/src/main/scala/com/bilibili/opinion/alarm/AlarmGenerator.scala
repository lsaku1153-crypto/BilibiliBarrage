package com.bilibili.opinion.alarm

import com.bilibili.opinion.model.Alarm
import com.bilibili.opinion.util.{KafkaUtils, MySQLUtils}
import org.apache.kafka.clients.producer.KafkaProducer
import org.slf4j.{Logger, LoggerFactory}

/**
 * 报警生成与分发器
 * 对应 BRD 4.1.5.3: 报警写入 MySQL + 发布到 Kafka alarm topic
 */
object AlarmGenerator {

  private val logger: Logger = LoggerFactory.getLogger(this.getClass)

  @volatile private var kafkaProducer: KafkaProducer[String, String] = _

  /** 获取或创建 Kafka Producer (懒加载, 每个 Executor 单例) */
  private def getProducer(): KafkaProducer[String, String] = {
    if (kafkaProducer == null) {
      synchronized {
        if (kafkaProducer == null) {
          kafkaProducer = KafkaUtils.createProducer()
        }
      }
    }
    kafkaProducer
  }

  /**
   * 发布报警: 写入 MySQL + 发送到 Kafka
   * @return 是否发布成功
   */
  def publish(alarm: Alarm): Boolean = {
    try {
      // Step 1: 写入 MySQL rt_alarm_events
      val dbResult = MySQLUtils.insertAlarm(alarm)

      // Step 2: 发送到 Kafka bilibili.danmaku.alarm
      KafkaUtils.sendAlarm(getProducer(), alarm)

      // Step 3: 按严重级别记录日志
      val logMsg = f"[${alarm.severity}] ${alarm.alarm_type} | ${alarm.video_id} | ${alarm.video_title.take(30)}"
      alarm.severity match {
        case Alarm.SEV_CRITICAL => logger.error(s"CRITICAL ALARM: $logMsg")
        case Alarm.SEV_HIGH => logger.warn(s"HIGH ALARM: $logMsg")
        case _ => logger.info(s"ALARM: $logMsg")
      }

      dbResult
    } catch {
      case e: Exception =>
        logger.error(s"Failed to publish alarm ${alarm.alarm_id}: ${e.getMessage}")
        false
    }
  }

  /**
   * 批量发布报警
   */
  def publishBatch(alarms: Seq[Alarm]): Int = {
    alarms.count(publish)
  }

  /** 关闭 Producer */
  def shutdown(): Unit = {
    KafkaUtils.closeProducer(kafkaProducer)
    kafkaProducer = null
  }
}
