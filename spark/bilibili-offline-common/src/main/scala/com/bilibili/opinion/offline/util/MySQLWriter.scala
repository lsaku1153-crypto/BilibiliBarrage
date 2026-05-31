package com.bilibili.opinion.offline.util

import com.bilibili.opinion.offline.config.OfflineConfig
import org.apache.spark.sql.{DataFrame, SaveMode}

/**
 * MySQL 写入工具类
 * 供8个离线任务统一使用
 */
object MySQLWriter {

  private val url = OfflineConfig.MysqlUrl
  private val user = OfflineConfig.MysqlUser
  private val password = OfflineConfig.MysqlPassword

  /**
   * 写入DataFrame到MySQL，按stat_date分区覆盖
   * @param df          待写入DataFrame
   * @param tableName   目标表名
   * @param statDate    统计日期 (用于DELETE旧数据)
   * @param batchSize   批量写入大小
   */
  def write(df: DataFrame, tableName: String, statDate: String, batchSize: Int = 500): Unit = {
    val conn = java.sql.DriverManager.getConnection(url, user, password)
    try {
      val stmt = conn.prepareStatement(s"DELETE FROM ${tableName} WHERE stat_date = ?")
      stmt.setString(1, statDate)
      stmt.executeUpdate()
      stmt.close()
    } finally {
      conn.close()
    }

    df.write
      .mode(SaveMode.Append)
      .format("jdbc")
      .option("url", url)
      .option("dbtable", tableName)
      .option("user", user)
      .option("password", password)
      .option("batchsize", batchSize)
      .option("rewriteBatchedStatements", "true")
      .save()
  }

  /**
   * 写入混合推荐表 (rec_date字段名不同)
   */
  def writeHybrid(df: DataFrame, statDate: String, batchSize: Int = 500): Unit = {
    val tableName = "hybrid_opinion_recommend"
    val conn = java.sql.DriverManager.getConnection(url, user, password)
    try {
      val stmt = conn.prepareStatement(s"DELETE FROM ${tableName} WHERE rec_date = ?")
      stmt.setString(1, statDate)
      stmt.executeUpdate()
      stmt.close()
    } finally {
      conn.close()
    }

    df.write
      .mode(SaveMode.Append)
      .format("jdbc")
      .option("url", url)
      .option("dbtable", tableName)
      .option("user", user)
      .option("password", password)
      .option("batchsize", batchSize)
      .option("rewriteBatchedStatements", "true")
      .save()
  }

  /**
   * 读取MySQL表为DataFrame
   */
  def read(spark: org.apache.spark.sql.SparkSession, tableName: String): org.apache.spark.sql.DataFrame = {
    spark.read
      .format("jdbc")
      .option("url", url)
      .option("dbtable", tableName)
      .option("user", user)
      .option("password", password)
      .load()
  }

  /**
   * 读取MySQL表并过滤日期
   */
  def readForDate(spark: org.apache.spark.sql.SparkSession, tableName: String, dateCol: String, statDate: String): org.apache.spark.sql.DataFrame = {
    read(spark, tableName).filter(s"${dateCol} = '${statDate}'")
  }
}
