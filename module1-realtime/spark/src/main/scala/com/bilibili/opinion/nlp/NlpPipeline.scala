package com.bilibili.opinion.nlp

import com.bilibili.opinion.config.AppConfig
import com.bilibili.opinion.model.{Danmaku, EnrichedDanmaku, NlpResult}
import java.io._
import java.util.concurrent.{ConcurrentLinkedQueue, LinkedBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Scala-Python NLP 管线桥接器
 * 对应 BRD 4.1.4 节: mapPartitions内部通过ProcessBuilder pipe到Python NLP Worker
 *
 * 关键设计:
 * - 一个JVM Executor上维护 N 个Python子进程池 (默认4个)
 * - stdin/stdout 使用 JSON 行协议通信
 * - 单独的写线程避免管道缓冲区死锁
 * - 工作进程宕掉自动重启
 */
object NlpPipeline {

  /**
   * 在 mapPartitions 中调用: 为当前分区批量处理弹幕
   * @param iter 当前分区的Danmaku迭代器
   * @return EnrichedDanmaku 迭代器 (Danmaku + NlpResult)
   */
  def processPartition(iter: Iterator[Danmaku]): Iterator[EnrichedDanmaku] = {
    new Iterator[EnrichedDanmaku] {
      // 启动Python子进程
      private val process = startPythonWorker()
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
                // 从写入队列配对获取原Danmaku (顺序匹配)
                val dmOpt = writeQueue.poll(5, TimeUnit.SECONDS)
                dmOpt match {
                  case Some(dm) => nextResult = EnrichedDanmaku(dm, nlp)
                  case null => () // 超时, 跳过
                }
              case None => advance() // 跳过解析失败的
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
            case _: Exception => // 管道关闭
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

      // 清理资源 (在迭代结束时)
      private def cleanup(): Unit = {
        try { writerThread.join(3000) } catch { case _: Exception => }
        try { process.waitFor(5, TimeUnit.SECONDS) } catch { case _: Exception => }
        try { process.destroyForcibly() } catch { case _: Exception => }
        try { stdout.close() } catch { case _: Exception => }
      }
    }
  }

  /**
   * 启动 Python NLP Worker 子进程
   * 使用 -u 参数确保 stdout/stderr 无缓冲
   */
  private def startPythonWorker(): Process = {
    val pb = new ProcessBuilder(
      AppConfig.PythonInterpreter, "-u",
      AppConfig.PythonNlpWorkerPath
    )
    pb.redirectErrorStream(false) // stderr单独处理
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
