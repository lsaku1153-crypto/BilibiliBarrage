package com.bilibili.opinion.offline.util

import com.bilibili.opinion.offline.config.OfflineConfig
import org.apache.spark.sql.{DataFrame, SaveMode}

/**
 * MySQL 鍐欏叆宸ュ叿绫?
 * 渚?涓绾夸换鍔＄粺涓€浣跨敤
 */
object MySQLWriter {

  private val url = OfflineConfig.MysqlUrl
  private val user = OfflineConfig.MysqlUser
  private val password = OfflineConfig.MysqlPassword

  /**
   * 鍐欏叆DataFrame鍒癕ySQL锛屾寜stat_date鍒嗗尯瑕嗙洊
   * @param df          寰呭啓鍏ataFrame
   * @param tableName   鐩爣琛ㄥ悕
   * @param statDate    缁熻鏃ユ湡 (鐢ㄤ簬DELETE鏃ф暟鎹?
   * @param batchSize   鎵归噺鍐欏叆澶у皬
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
   * 鍐欏叆娣峰悎鎺ㄨ崘琛?(rec_date瀛楁鍚嶄笉鍚?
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
   * 璇诲彇MySQL琛ㄤ负DataFrame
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
   * 璇诲彇MySQL琛ㄥ苟杩囨护鏃ユ湡
   */
  def readForDate(spark: org.apache.spark.sql.SparkSession, tableName: String, dateCol: String, statDate: String): org.apache.spark.sql.DataFrame = {
    read(spark, tableName).filter(s"${dateCol} = '${statDate}'")
  }
}
