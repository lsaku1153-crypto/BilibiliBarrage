package com.bilibili.opinion.generator

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model.Danmaku
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import java.security.MessageDigest
import java.time.Instant
import java.util.Properties
import scala.util.Random

/**
 * 模拟弹幕数据生成器 — 用于开发/测试
 * ======================================
 * 持续向 bilibili.danmaku.raw 主题发送真实感弹幕JSON,
 * 模拟 B站 API 采集行为。
 *
 * 用法 (IDEA 本地):
 *   run --rate 500 --duration 60
 *
 * 用法 (VM spark-submit):
 *   spark-submit --class com.bilibili.opinion.generator.DanmakuDataGenerator \
 *     bilibili-generator-1.0.0-jar-with-dependencies.jar \
 *     --bootstrap-servers 192.168.10.100:9092 \
 *     --topic bilibili.danmaku.raw \
 *     --rate 1000 --duration 3600
 *
 * 参数:
 *   --bootstrap-servers  Kafka 地址 (默认: 使用 AppConfig 配置)
 *   --topic              Kafka Topic (默认: 使用 AppConfig 配置)
 *   --rate               每秒发送弹幕数 (默认 1000)
 *   --duration           运行时长秒数 (默认无限)
 */
object DanmakuDataGenerator {

  // 模拟视频池 (video_id, 分区, 标题)
  private val videoPool = Seq(
    ("BV1xx411c7mD", "科技区", "【深度解析】2026年AI大模型技术趋势"),
    ("BV2yy522d8nE", "生活区", "周末vlog｜一个人的治愈时光"),
    ("BV3zz633e9oF", "游戏区", "【原神】新版本深渊12层满星攻略"),
    ("BV4aa744f0qG", "知识区", "30分钟搞懂量子计算基本原理"),
    ("BV5bb855g1rH", "音乐区", "【钢琴】卡农完整版 | 治愈系纯音乐"),
    ("BV6cc966h2sI", "科技区", "2026年最值得买的手机测评"),
    ("BV7dd077i3tJ", "生活区", "挑战100元吃遍成都夜市"),
    ("BV8ee188j4uK", "游戏区", "黑神话:悟空 全BOSS无伤攻略"),
    ("BV9ff299k5vL", "知识区", "5分钟读懂当前经济形势"),
    ("BV0gg300l6wM", "美食区", "米其林三星大厨家常菜教学")
  )

  // 模拟UP主
  private val upPool = Seq(
    (123456789L, "科技观察家"), (234567890L, "生活达人小林"),
    (345678901L, "游戏大师"), (456789012L, "知识分享官"),
    (567890123L, "钢琴王子"), (678901234L, "数码测评师"),
    (789012345L, "美食猎人"), (890123456L, "文化评论家")
  )

  // 弹幕文本池 (按情感分类)
  private val positiveTexts = IndexedSeq(
    "讲得太好了！", "学到了", "UP加油！", "支持！", "三连了",
    "讲得真清楚", "这个好", "优秀", "感谢分享", "已推荐给朋友",
    "太强了", "牛啊", "确实不错", "好评", "这个必须赞",
    "是我看过最好的", "太有用了", "收藏了", "良心UP", "关注了",
    "厉害", "大神", "爱了爱了", "简直完美", "经典",
    "一直在等这个", "终于更新了", "期待下期", "好看", "精彩"
  )

  private val neutralTexts = Seq(
    "第10086", "到这里打卡", "围观", "2026年考古", "路过",
    "第一个", "前排", "后排", "先赞后看", "有人吗",
    "字幕君辛苦了", "怎么没了", "什么时候更新", "坐等", "这个在哪看",
    "bgm是啥", "求BGM", "什么游戏", "什么配置", "用的什么软件",
    "66", "哈哈哈", "2333", "前方高能", "高能预警"
  )

  private val negativeTexts = Seq(
    "这也太坑了", "取关", "什么玩意", "退钱", "太失望了",
    "没意思", "浪费时间", "还不如我自己做", "就这？", "不好看",
    "太假了", "没有干货", "标题党", "广告太多了", "忽悠人",
    "这也能上热门？", "越来越水了", "以前的内容更好", "不看了", "差评"
  )

  private val aggressiveTexts = Seq(
    "傻逼UP", "脑残吧", "就这？垃圾视频", "什么狗屁内容",
    "滚出去", "恶心死了", "这水平也敢发", "太蠢了", "什么东西",
    "都什么垃圾玩意", "浪费老子时间", "这也能发出来"
  )

  private val random = new Random()
  private var totalSent = 0L
  private val startTime = System.currentTimeMillis()

  def main(args: Array[String]): Unit = {
    // 默认值 (从 AppConfig 读取, 可通过 CLI 覆盖)
    var bootstrapServers = AppConfig.BootstrapServers
    var topic = AppConfig.RawTopic
    var rate = 1000
    var durationSeconds = 0L

    // 解析命令行参数
    args.sliding(2, 2).foreach {
      case Array("--bootstrap-servers", value) => bootstrapServers = value
      case Array("--topic", value)             => topic = value
      case Array("--rate", value)              => rate = value.toInt
      case Array("--duration", value)          => durationSeconds = value.toLong
      case _ =>
    }

    println(s"=== Danmaku Data Generator ===")
    println(s"Kafka: $bootstrapServers")
    println(s"Topic: $topic")
    println(s"Target rate: $rate messages/second")
    println(s"Duration: ${if (durationSeconds > 0) s"${durationSeconds}s" else "unlimited"}")
    println()

    // 创建 Kafka Producer
    val props = new Properties()
    props.put("bootstrap.servers", bootstrapServers)
    props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
    props.put("acks", "1")
    props.put("compression.type", "snappy")
    props.put("batch.size", "16384")
    props.put("linger.ms", "5")

    val producer = new KafkaProducer[String, String](props)

    val endTime = if (durationSeconds > 0)
      System.currentTimeMillis() + durationSeconds * 1000
    else Long.MaxValue

    try {
      while (System.currentTimeMillis() < endTime) {
        val batchStart = System.currentTimeMillis()
        val targetPer100ms = rate / 10
        val actualSent = sendBatch(producer, targetPer100ms, topic)

        totalSent += actualSent

        val elapsed = (System.currentTimeMillis() - startTime) / 1000.0
        if (elapsed > 0 && totalSent % 10000 < actualSent) {
          val avgRate = totalSent / elapsed
          println(f"[Stats] Total: $totalSent | Avg: $avgRate%.0f/s | Elapsed: ${elapsed}s")
        }

        val batchElapsed = System.currentTimeMillis() - batchStart
        val sleepMs = 100 - batchElapsed
        if (sleepMs > 0) Thread.sleep(sleepMs)
      }
    } finally {
      producer.flush()
      producer.close()
      val totalElapsed = (System.currentTimeMillis() - startTime) / 1000.0
      println(f"\n=== Generator finished ===")
      println(f"Total sent: $totalSent | Duration: ${totalElapsed}s | Avg: ${totalSent / totalElapsed.max(1)}%.0f/s")
    }
  }

  /** 发送一批模拟弹幕 */
  private def sendBatch(producer: KafkaProducer[String, String], count: Int, topic: String): Int = {
    val now = Instant.now().toString

    for (i <- 1 to count) {
      val dm = generateDanmaku(now)
      val json = Danmaku.toJson(dm)
      val record = new ProducerRecord[String, String](
        topic,
        dm.video_id,
        json
      )
      producer.send(record)
    }
    count
  }

  /** 生成一条随机弹幕 */
  private def generateDanmaku(now: String): Danmaku = {
    val video = videoPool(random.nextInt(videoPool.size))
    val up = upPool(random.nextInt(upPool.size))

    val text = selectText(random.nextDouble())
    val videoTime = random.nextDouble() * 600.0

    val uid = 1000000L + random.nextInt(9000000)
    val uidHash = sha256Hash(s"bilibili_user_$uid").substring(0, 16)

    Danmaku(
      danmaku_id = s"dm_${System.currentTimeMillis()}_${random.nextInt(999999)}_test",
      video_id = video._1,
      video_title = video._3,
      video_partition = video._2,
      video_sub_partition = None,
      up_id = up._1,
      up_name = up._2,
      danmaku_text = text,
      danmaku_text_raw = text,
      danmaku_color = Some(16777215),
      danmaku_mode = if (random.nextDouble() < 0.9) 1 else Seq(4, 5)(random.nextInt(2)),
      danmaku_font_size = Some(25),
      video_time = videoTime,
      send_timestamp = now,
      sender_uid = uid,
      sender_uid_hash = uidHash,
      sender_is_vip = Some(random.nextDouble() < 0.3),
      sender_level = Some(random.nextInt(7)),
      danmaku_pool = 0,
      collect_timestamp = now
    )
  }

  /** 按概率分布选择弹幕文本 */
  private def selectText(roll: Double): String = {
    if (roll < 0.40) positiveTexts(random.nextInt(positiveTexts.size))
    else if (roll < 0.70) neutralTexts(random.nextInt(neutralTexts.size))
    else if (roll < 0.95) negativeTexts(random.nextInt(negativeTexts.size))
    else aggressiveTexts(random.nextInt(aggressiveTexts.size))
  }

  /** SHA-256 哈希 (模拟 UID 匿名化) */
  private def sha256Hash(input: String): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    digest.digest(input.getBytes("UTF-8")).map("%02x".format(_)).mkString
  }
}
