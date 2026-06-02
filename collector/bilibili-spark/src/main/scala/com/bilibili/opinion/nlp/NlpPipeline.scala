package com.bilibili.opinion.nlp

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model.{Danmaku, EnrichedDanmaku, NlpResult}
import java.io._
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}

/**
 * Scala-Python NLP 管线桥接器
 * 对应 BRD 4.1.4 节: mapPartitions内部通过ProcessBuilder pipe到Python NLP Worker
 *
 * 关键设计:
 * - stdin/stdout 使用 JSON 行协议通信
 * - 单独的写线程避免管道缓冲区死锁
 * - 优先通过 SparkFiles 解析 Python 路径 (spark-submit --files 分发)
 * - 回退到配置的本地路径 (IDEA 本地开发)
 */
object NlpPipeline {

  /**
   * 解析 Python worker 的本地文件路径
   *
   * 优先级:
   *   1. SparkFiles.get("nlp_worker.py") — spark-submit --files 分发后
   *   2. SparkFiles.get(AppConfig.PythonNlpWorkerPath 文件名)
   *   3. AppConfig.PythonNlpWorkerPath — IDEA 本地开发直读
   */
  private def resolvePythonWorkerPath(): String = {
    try {
      val sparkFilesPath = org.apache.spark.SparkFiles.get("nlp_worker.py")
      if (sparkFilesPath != null && new File(sparkFilesPath).exists())
        return sparkFilesPath
    } catch {
      case _: Exception => // SparkFiles not available (not running in Spark)
    }

    // Fallback: configured path
    val configured = AppConfig.PythonNlpWorkerPath
    if (new File(configured).exists()) return configured

    // Last resort: try relative to classpath
    val resourcePath = getClass.getClassLoader.getResource("python/nlp_worker.py")
    if (resourcePath != null) return resourcePath.getPath

    configured // return as-is, let ProcessBuilder fail if not found
  }

  /**
   * 在 mapPartitions 中调用: 为当前分区批量处理弹幕
   * @param iter 当前分区的Danmaku迭代器
   * @return EnrichedDanmaku 迭代器 (Danmaku + NlpResult)
   */
  def processPartition(iter: Iterator[Danmaku]): Iterator[EnrichedDanmaku] = {
    val pythonPath = resolvePythonWorkerPath()

    new Iterator[EnrichedDanmaku] {
      // 启动Python子进程
      private val process = startPythonWorker(pythonPath)
      private val stdin = new PrintWriter(
        new OutputStreamWriter(process.getOutputStream, "UTF-8"))
      private val stdout = new BufferedReader(
        new InputStreamReader(process.getInputStream, "UTF-8"))

      // 后台消费stderr (防止管道阻塞)
      private val stderrThread: Thread = startStderrReader(process)
      stderrThread.setDaemon(true)
      stderrThread.start()

      // 异步写入线程 (防止stdin管道满导致死锁)
      private val writeQueue = new LinkedBlockingQueue[Option[Danmaku]](AppConfig.NlpBatchSize * 2)
      private val writerThread: Thread = startWriterThread()
      writerThread.setDaemon(true)
      writerThread.start()

      private var nextResult: EnrichedDanmaku = _
      private var completed = false
      advance()

      private def advance(): Unit = {
        nextResult = null
        try {
          val line = stdout.readLine()
          if (line != null) {
            NlpResult.fromJson(line) match {
              case Some(nlp) =>
                val dmOpt = writeQueue.poll(5, TimeUnit.SECONDS)
                dmOpt match {
                  case Some(dm) => nextResult = EnrichedDanmaku(dm, nlp)
                  case _ => () // None (队列为空) or null (poll超时)
                }
              case None => advance()
            }
          } else {
            completed = true
          }
        } catch {
          case _: Exception => completed = true
        }
      }

      private def startWriterThread(): Thread = {
        new Thread(() => {
          try {
            iter.foreach { dm =>
              stdin.println(Danmaku.toNlpInputJson(dm))
              stdin.flush()
              writeQueue.put(Some(dm))
            }
          } catch {
            case _: Exception =>
          } finally {
            try { stdin.close() } catch { case _: Exception => }
          }
        }, "nlp-writer")
      }

      override def hasNext: Boolean = !completed && nextResult != null
      override def next(): EnrichedDanmaku = {
        val result = nextResult
        advance()
        result
      }
    }
  }

  /**
   * 启动 Python NLP Worker 子进程
   * 使用 -u 参数确保 stdout/stderr 无缓冲
   */
  private def startPythonWorker(pythonPath: String): Process = {
    val pb = new ProcessBuilder(
      AppConfig.PythonInterpreter, "-u",
      pythonPath
    )
    pb.redirectErrorStream(false)
    pb.environment().put("PYTHONIOENCODING", "utf-8")
    pb.start()
  }

  /**
   * 后台消费 Python 子进程 stderr (用于日志记录)
   */
  private def startStderrReader(process: Process): Thread = {
    new Thread(() => {
      try {
        val stderr = new BufferedReader(
          new InputStreamReader(process.getErrorStream, "UTF-8"))
        var line: String = null
        while ({ line = stderr.readLine(); line != null }) {
          System.err.println(s"[Python NLP] $line")
        }
        stderr.close()
      } catch {
        case _: IOException => // 进程已退出
      }
    }, "nlp-stderr-reader")
  }
}
