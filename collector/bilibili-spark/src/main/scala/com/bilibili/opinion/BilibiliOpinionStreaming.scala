package com.bilibili.opinion

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model._
import com.bilibili.opinion.parser.DanmakuParser
import com.bilibili.opinion.preprocess.TextPreprocessor
import com.bilibili.opinion.nlp.NlpPipeline
import com.bilibili.opinion.aggregation.WindowAggregator
import com.bilibili.opinion.alarm.AlarmGenerator
import com.bilibili.opinion.fault.FaultTolerance
import com.bilibili.opinion.util.{KafkaUtils, MySQLUtils}
import org.apache.spark.SparkConf
import org.apache.spark.streaming.{Milliseconds, StreamingContext}
import org.slf4j.{Logger, LoggerFactory}

import scala.util.chaining.scalaUtilChainingOps

/**
 * B站弹幕情感分析平台 — 实时流处理主入口
 * ============================================
 * 对应 BRD 4.1 节: 数据采集与实时分析模块
 *
 * 数据流:
 *   Kafka(topic: bilibili.danmaku.raw)
 *     -> DirectStream(2s batch)
 *     -> JSON Parse (DanmakuParser)
 *     -> Text Preprocess (TextPreprocessor)
 *     -> mapPartitions: Python NLP Worker (NlpPipeline)
 *     -> EnrichedDanmaku cache()
 *     -> Fork 5 streams:
 *        A. DPM (60s/2s)              -> MySQL rt_dpm_stats
 *        B. Sentiment Dist (30s/5s)   -> MySQL rt_sentiment_dist
 *        C. Hot Words (10s/2s)        -> MySQL rt_hotwords + Kafka
 *        D. Anomaly Detection (10s/2s)-> MySQL rt_alarm_events + Kafka
 *        E. Partition+UP+Water Army   -> MySQL rt_up_sentiment_index +
 *                                        rt_water_army_suspect
 *
 * IDEA 本地运行:
 *   直接 Run "BilibiliOpinionStreaming" (读取 classpath:application.properties)
 *
 * VM spark-submit 部署:
 *   spark-submit \
 *     --class com.bilibili.opinion.BilibiliOpinionStreaming \
 *     --master yarn --deploy-mode cluster \
 *     --num-executors 5 --executor-cores 4 --executor-memory 8G \
 *     --conf spark.streaming.kafka.maxRatePerPartition=10000 \
 *     --conf spark.streaming.backpressure.enabled=true \
 *     --files "nlp_worker.py,config.py,sentiment.py,segmenter.py,preprocess.py,keywords.py,aggression.py,stopwords.txt" \
 *     --conf spark.executor.extraJavaOptions="-Dkafka.bootstrap.servers=YOUR_VM_IP:9092 -Dmysql.host=YOUR_VM_IP" \
 *     bilibili-spark-1.0.0-jar-with-dependencies.jar
 */
object BilibiliOpinionStreaming {

  private val logger: Logger = LoggerFactory.getLogger(this.getClass)

  def main(args: Array[String]): Unit = {
    logger.info("=== Bilibili Opinion Streaming Platform Starting ===")
    logger.info(s"Config: Kafka=${AppConfig.BootstrapServers}, MySQL=${AppConfig.MysqlUrl}")
    logger.info(s"Python: ${AppConfig.PythonInterpreter} ${AppConfig.PythonNlpWorkerPath}")


    // ==========================================

    // Spark Configuration
    // ==========================================
    val conf = new SparkConf()
      .setAppName("BilibiliOpinionStreaming")
      .setMaster(AppConfig.SparkMaster)
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.streaming.kafka.maxRatePerPartition",
           AppConfig.MaxRatePerPartition.toString)
      .set("spark.streaming.backpressure.enabled", "true")
      .set("spark.streaming.stopGracefullyOnShutdown", "true")
      .set("spark.sql.adaptive.enabled", "true")
      .set("spark.dynamicAllocation.enabled", "false")
      .registerKryoClasses(Array(
        classOf[Danmaku], classOf[NlpResult], classOf[EnrichedDanmaku],
        classOf[Alarm], classOf[TriggerValue],
        classOf[DpmResult], classOf[SentimentDistResult],
        classOf[HotWordsResult], classOf[UpSatisfactionResult],
        classOf[WaterArmySuspect]
      ))

    val ssc = new StreamingContext(conf, Milliseconds(AppConfig.BatchIntervalMs))
    ssc.checkpoint(AppConfig.CheckpointDir)

    logger.info(s"Batch interval: ${AppConfig.BatchIntervalMs}ms")
    logger.info(s"Checkpoint dir: ${AppConfig.CheckpointDir}")

    // ==========================================
    // Step 1: 创建 Kafka DirectStream
    // ==========================================
    logger.info(s"Creating Kafka DirectStream from ${AppConfig.RawTopic}...")
    val rawStream = KafkaUtils.createDanmakuStream(ssc)

    // ==========================================
    // Step 2: JSON 解析 -> Danmaku
    // ==========================================
    val danmakuStream = rawStream
      .map(record => record.value())
      .flatMap(json => DanmakuParser.parse(json))
      .filter(DanmakuParser.isNormalPool)

    // ==========================================
    // Step 3: 文本预处理
    // ==========================================
    val cleanedStream = danmakuStream.map { dm =>
      val cleaned = TextPreprocessor.preprocess(dm.danmaku_text)
      dm.copy(danmaku_text = cleaned)
    }.filter { dm =>
      dm.danmaku_text.nonEmpty &&
      TextPreprocessor.isMeaningful(dm.danmaku_text) &&
      !DanmakuParser.isSkipCandidate(dm.danmaku_text)
    }

    // ==========================================
    // Step 4: NLP 处理 (mapPartitions -> Python 子进程)
    // ==========================================
    logger.info("Starting NLP pipeline (Scala -> Python pipe)...")
    val enrichedStream = cleanedStream.mapPartitions { iter =>
      NlpPipeline.processPartition(iter)
    }

    enrichedStream.cache()
    enrichedStream.count().print()

    // ==========================================
    // Step 5: 发布 NLP 结果到 Kafka
    // ==========================================
    enrichedStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          val producer = KafkaUtils.createProducer()
          try {
            iter.foreach { enriched =>
              KafkaUtils.sendNlpResult(producer, enriched.nlp)
            }
          } finally {
            KafkaUtils.closeProducer(producer)
          }
        }
      }
    }

    // ==========================================
    // Step 6: 5路窗口聚合
    // ==========================================

    // --- Stream A: DPM -> MySQL rt_dpm_stats ---
    val dpmStream = WindowAggregator.streamDpm(enrichedStream)
    dpmStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          val count = MySQLUtils.batchInsertDpm(iter.toSeq)
          if (count > 0) logger.debug(s"Stream A (DPM): inserted $count rows")
        }
      }
    }

    // --- Stream B: Sentiment Distribution -> MySQL rt_sentiment_dist ---
    val sentimentStream = WindowAggregator.streamSentimentDist(enrichedStream)
    sentimentStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          val count = MySQLUtils.batchInsertSentimentDist(iter.toSeq)
          if (count > 0) logger.debug(s"Stream B (Sentiment): inserted $count rows")
        }
      }
    }

    // --- Stream C: Hot Words -> MySQL rt_hotwords + Kafka ---
    val hotwordsStream = WindowAggregator.streamHotwords(enrichedStream)
    hotwordsStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          val results = iter.toSeq
          if (results.nonEmpty) {
            MySQLUtils.batchInsertHotwords(results)
            val producer = KafkaUtils.createProducer()
            try {
              KafkaUtils.sendHotwords(producer, results)
            } finally {
              KafkaUtils.closeProducer(producer)
            }
          }
        }
      }
    }

    // --- Stream D: Anomaly Detection -> MySQL rt_alarm_events + Kafka alarm ---
    val alarmStream = WindowAggregator.streamAnomaly(enrichedStream)
    alarmStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          AlarmGenerator.publishBatch(iter.toSeq)
        }
      }
    }

    // --- Stream E: Partition + UP + Water Army ---
    val (upStream, waterArmyStream, partitionSentStream) =
      WindowAggregator.streamPartitionStats(enrichedStream)

    upStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          val count = MySQLUtils.batchInsertUpSatisfaction(iter.toSeq)
          if (count > 0) logger.debug(s"Stream E (UP): inserted $count rows")
        }
      }
    }

    waterArmyStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          val count = MySQLUtils.batchInsertWaterArmy(iter.toSeq)
          if (count > 0) logger.debug(s"Stream E (WaterArmy): inserted $count rows")
        }
      }
    }

    partitionSentStream.foreachRDD { rdd =>
      if (!rdd.isEmpty()) {
        rdd.foreachPartition { iter =>
          val count = MySQLUtils.batchInsertSentimentDist(iter.toSeq)
          if (count > 0) logger.debug(s"Stream E (Partition): inserted $count rows")
        }
      }
    }

    // ==========================================
    // Step 7: 启动容错恢复 Worker
    // ==========================================
    logger.info("Starting fault tolerance recovery worker...")
    FaultTolerance.startRecoveryWorker(KafkaUtils.createProducer())

    // ==========================================
    // 启动流处理
    // ==========================================
    logger.info("=== Bilibili Opinion Streaming Platform Started ===")
    ssc.start()
    ssc.awaitTermination()
  }
}
