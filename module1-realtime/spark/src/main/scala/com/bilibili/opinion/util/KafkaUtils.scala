package com.bilibili.opinion.util

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model.{Alarm, HotWordsResult, NlpResult}
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.streaming.StreamingContext
import org.apache.spark.streaming.dstream.InputDStream
import org.apache.spark.streaming.kafka010._
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010.ConsumerStrategies.Subscribe
import java.util.Properties

/**
 * Kafka 工具类
 * - DirectStream 消费者创建
 * - Producer 创建与消息发送 (NLP结果/报警/热词)
 */
object KafkaUtils {

  /**
   * 创建 Kafka DirectStream 消费 bilibili.danmaku.raw
   * 自动处理 offset 管理 (Spark Checkpoint)
   */
  def createDanmakuStream(ssc: StreamingContext): InputDStream[ConsumerRecord[String, String]] = {
    val kafkaParams: Map[String, Object] = Map(
      "bootstrap.servers" -> AppConfig.BootstrapServers,
      "key.deserializer" -> classOf[StringDeserializer],
      "value.deserializer" -> classOf[StringDeserializer],
      "group.id" -> AppConfig.ConsumerGroupId,
      "auto.offset.reset" -> "latest",
      "enable.auto.commit" -> (false: java.lang.Boolean),
      "max.poll.records" -> (10000: java.lang.Integer),
      "session.timeout.ms" -> (30000: java.lang.Integer)
    )
    val topics = Array(AppConfig.RawTopic)

    KafkaUtils.createDirectStream[String, String](
      ssc, PreferConsistent, Subscribe[String, String](topics, kafkaParams)
    )
  }

  /** 创建 Kafka Producer 实例 */
  def createProducer(): KafkaProducer[String, String] = {
    val props = new Properties()
    props.put("bootstrap.servers", AppConfig.BootstrapServers)
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("acks", "all")
    props.put("retries", "3")
    props.put("retry.backoff.ms", "100")
    props.put("compression.type", "snappy")
    props.put("batch.size", "16384")
    props.put("linger.ms", "5")
    props.put("max.in.flight.requests.per.connection", "1")
    new KafkaProducer[String, String](props)
  }

  /**
   * 发送 NLP 结果到 bilibili.danmaku.nlp_result
   * 分区键: video_id (hash)
   */
  def sendNlpResult(producer: KafkaProducer[String, String], result: NlpResult): Unit = {
    val json = NlpResult.toJson(result)
    val record = new ProducerRecord[String, String](
      AppConfig.NlpResultTopic, result.video_id, json
    )
    producer.send(record)
  }

  /**
   * 发送报警到 bilibili.danmaku.alarm
   * 分区键: severity + "_" + video_id
   */
  def sendAlarm(producer: KafkaProducer[String, String], alarm: Alarm): Unit = {
    val key = s"${alarm.severity}_${alarm.video_id}"
    val json = Alarm.toJson(alarm)
    val record = new ProducerRecord[String, String](
      AppConfig.AlarmTopic, key, json
    )
    producer.send(record)
  }

  /**
   * 发送热词统计到 bilibili.danmaku.hotwords
   * 分区键: video_id
   */
  def sendHotwords(producer: KafkaProducer[String, String], results: Seq[HotWordsResult]): Unit = {
    results.foreach { r =>
      val json = s"""{"video_id":"${r.video_id}","keyword":"${r.keyword}",""" +
        s""""frequency":${r.frequency},"sentiment_avg":${r.sentiment_avg},""" +
        s""""is_negative_trend":${r.is_negative_trend},"window_start":${r.window_start},""" +
        s""""window_end":${r.window_end}}"""
      val record = new ProducerRecord[String, String](
        AppConfig.HotwordsTopic, r.video_id, json
      )
      producer.send(record)
    }
  }

  /** 安全关闭 Producer */
  def closeProducer(producer: KafkaProducer[String, String]): Unit = {
    try { producer.flush() } catch { case _: Exception => }
    try { producer.close() } catch { case _: Exception => }
  }
}
