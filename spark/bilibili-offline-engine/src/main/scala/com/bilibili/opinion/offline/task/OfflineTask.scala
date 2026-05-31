package com.bilibili.opinion.offline.task

import org.apache.spark.sql.SparkSession

/**
 * 离线任务抽象基类
 * 所有8个T+1任务均继承此类
 */
abstract class OfflineTask(spark: SparkSession, statDate: String) {

  /** 任务名称 */
  def name: String

  /** 任务执行入口 */
  def run(): Unit

  /** 获取昨日日期 */
  protected def yesterday: String = {
    val fmt = new java.text.SimpleDateFormat("yyyy-MM-dd")
    val cal = java.util.Calendar.getInstance()
    cal.setTime(fmt.parse(statDate))
    cal.add(java.util.Calendar.DATE, -1)
    fmt.format(cal.getTime)
  }

  /** 获取N天前日期 */
  protected def daysAgo(days: Int): String = {
    val fmt = new java.text.SimpleDateFormat("yyyy-MM-dd")
    val cal = java.util.Calendar.getInstance()
    cal.setTime(fmt.parse(statDate))
    cal.add(java.util.Calendar.DATE, -days)
    fmt.format(cal.getTime)
  }

  /** 计算健康度等级 */
  protected def healthLevel(score: Double): String = {
    if (score >= 75.0) "HEALTHY"
    else if (score >= 50.0) "NORMAL"
    else if (score >= 30.0) "RISK"
    else "CRITICAL"
  }

  /** 计算流失风险等级 */
  protected def churnRiskLevel(healthDrop: Double, dpmDrop: Double): String = {
    if (healthDrop >= 30.0 && dpmDrop >= 50.0) "CRITICAL"
    else if (healthDrop >= 20.0 && dpmDrop >= 30.0) "HIGH"
    else if (healthDrop >= 15.0 || dpmDrop >= 30.0) "MEDIUM"
    else if (healthDrop >= 10.0 || dpmDrop >= 20.0) "LOW"
    else "NONE"
  }
}
