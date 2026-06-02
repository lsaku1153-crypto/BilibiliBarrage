package com.bilibili.opinion.generator

import com.bilibili.opinion.model.Danmaku
import java.io.{FileWriter, PrintWriter}
import java.security.MessageDigest
import java.time.Instant
import scala.util.Random

/**
 * 本地测试数据生成器 — 无需 Kafka，直接输出 JSON 到文件
 * ===========================================================
 * 验证 Danmaku 模型序列化 + 生成逻辑完整性
 *
 * 用法:
 *   scala -cp bilibili-generator-1.0.0-jar-with-dependencies.jar \
 *     com.bilibili.opinion.generator.LocalTestGenerator \
 *     --count 100 --output test_danmaku.json
 */
object LocalTestGenerator {

  // 模拟视频池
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

  // 弹幕文本池
  private val positiveTexts = IndexedSeq(
    "讲得太好了！", "学到了", "UP加油！", "支持！", "三连了",
    "讲得真清楚", "这个好", "优秀", "感谢分享", "已推荐给朋友",
    "太强了", "牛啊", "确实不错", "好评", "这个必须赞",
    "是我看过最好的", "太有用了", "收藏了", "良心UP", "关注了"
  )
  private val neutralTexts = Seq(
    "第10086", "到这里打卡", "围观", "2026年考古", "路过",
    "前排", "后排", "先赞后看", "有人吗", "字幕君辛苦了",
    "66", "哈哈哈", "2333", "前方高能", "高能预警"
  )
  private val negativeTexts = Seq(
    "这也太坑了", "取关", "什么玩意", "退钱", "太失望了",
    "没意思", "浪费时间", "还不如我自己做", "就这？", "不好看",
    "标题党", "广告太多了", "忽悠人", "这也能上热门？", "越来越水了"
  )
  private val aggressiveTexts = Seq(
    "傻逼UP", "脑残吧", "就这？垃圾视频", "什么狗屁内容",
    "滚出去", "恶心死了", "这水平也敢发", "太蠢了"
  )

  private val random = new Random()

  def main(args: Array[String]): Unit = {
    var count = 100
    var outputFile = "test_danmaku.jsonl"

    args.sliding(2, 2).foreach {
      case Array("--count", value)  => count = value.toInt
      case Array("--output", value) => outputFile = value
      case _ =>
    }

    println(s"=== Local Test Generator (No Kafka) ===")
    println(s"Generating $count danmaku records...")
    println(s"Output: $outputFile")
    println()

    val writer = new PrintWriter(
      new java.io.OutputStreamWriter(new java.io.FileOutputStream(outputFile), "UTF-8"))
    try {
      for (i <- 1 to count) {
        val dm = generateDanmaku()
        val json = Danmaku.toJson(dm)
        writer.println(json)

        if (i % 100 == 0) {
          println(f"  [$i/$count] generated...")
        }
      }
    } finally {
      writer.close()
    }

    println(s"\nDone! $count records written to $outputFile")

    // 打印几条样本
    println("\n=== Sample Records ===")
    val samples = scala.io.Source.fromFile(outputFile, "UTF-8").getLines().take(3).toList
    samples.foreach { json =>
      val dm = Danmaku.fromJson(json)
      dm.foreach { d =>
        println(f"  [${d.video_partition}] ${d.up_name} | ${d.danmaku_text} | mode=${d.danmaku_mode} | time=${d.video_time}%.1fs")
      }
    }
  }

  /** 生成一条随机弹幕 */
  private def generateDanmaku(): Danmaku = {
    val video = videoPool(random.nextInt(videoPool.size))
    val up = upPool(random.nextInt(upPool.size))

    val roll = random.nextDouble()
    val text = if (roll < 0.40) positiveTexts(random.nextInt(positiveTexts.size))
               else if (roll < 0.70) neutralTexts(random.nextInt(neutralTexts.size))
               else if (roll < 0.95) negativeTexts(random.nextInt(negativeTexts.size))
               else aggressiveTexts(random.nextInt(aggressiveTexts.size))

    val videoTime = random.nextDouble() * 600.0
    val uid = 1000000L + random.nextInt(9000000)
    val now = Instant.now().toString

    val uidHash = {
      val digest = MessageDigest.getInstance("SHA-256")
      digest.digest(s"bilibili_user_$uid".getBytes("UTF-8")).map("%02x".format(_)).mkString.substring(0, 16)
    }

    Danmaku(
      danmaku_id = s"dm_local_${System.currentTimeMillis()}_${random.nextInt(999999)}",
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
}
