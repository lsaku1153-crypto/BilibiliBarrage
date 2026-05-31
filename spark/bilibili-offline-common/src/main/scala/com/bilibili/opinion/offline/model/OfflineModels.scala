package com.bilibili.opinion.offline.model

/**
 * 离线分析结果数据模型
 * 对应 BRD 4.2.3 8张离线结果表
 */

/** 1. opinion_trend_history — 多视频历史情感走势对比 */
case class OpinionTrendHistory(
  statDate: String,
  videoId: String,
  videoTitle: String,
  videoPartition: String,
  upId: Long,
  upName: String,
  totalDanmaku: Int,
  positiveRatio: Double,
  neutralRatio: Double,
  negativeRatio: Double,
  sentimentIndex: Double,
  dpmDailyAvg: Double,
  dpmPeak: Int,
  trend7d: Option[Double],
  trend30d: Option[Double]
)

/** 2. up_health_daily — UP主粉丝情感健康度日报 */
case class UpHealthDaily(
  statDate: String,
  upId: Long,
  upName: String,
  totalVideos: Int,
  totalDanmaku: Int,
  avgSatisfaction: Double,
  positiveRatio: Double,
  neutralRatio: Double,
  negativeRatio: Double,
  aggressiveRatio: Double,
  dpmDailyAvg: Double,
  healthScore: Double,
  healthLevel: String,
  satisfaction7d: Option[Double],
  satisfaction30d: Option[Double],
  trend7dPct: Option[Double],
  trend30dPct: Option[Double],
  churnRiskFlag: Int
)

/** 3. wordcloud_daily — 视频弹幕高频词云日聚合 */
case class WordcloudDaily(
  statDate: String,
  targetType: String,
  targetId: String,
  targetName: Option[String],
  keyword: String,
  frequency: Int,
  tfidfScore: Double,
  sentimentLabel: Option[String],
  firstAppearHour: Option[Int],
  peakHour: Option[Int]
)

/** 4. danmaku_engagement_link — 弹幕评论联动关联性分析 */
case class DanmakuEngagementLink(
  statDate: String,
  videoId: String,
  videoTitle: String,
  videoPartition: String,
  upId: Long,
  upName: String,
  danmakuCount: Int,
  positiveRatio: Double,
  sentimentIndex: Double,
  likeCount: Int,
  coinCount: Int,
  collectCount: Int,
  shareCount: Int,
  viewCount: Int,
  likePerDanmaku: Option[Double],
  coinPerDanmaku: Option[Double],
  engagementAnomaly: Int,
  anomalyReason: Option[String]
)

/** 5. up_churn_risk — 流失高危UP主预警 */
case class UpChurnRisk(
  statDate: String,
  upId: Long,
  upName: String,
  currentHealth: Double,
  health7dAgo: Option[Double],
  healthDropPct: Double,
  currentDpmAvg: Double,
  dpm7dAgo: Option[Double],
  dpmDropPct: Double,
  negativeRatioNow: Double,
  aggressiveRatioNow: Double,
  riskLevel: String,
  riskFactors: Option[String],
  recommendedAction: Option[String],
  isNotified: Int
)

/** 6. partition_ranking_daily — 分区舆情排行榜 */
case class PartitionRankingDaily(
  statDate: String,
  videoPartition: String,
  activeVideoCount: Int,
  totalDanmaku: Int,
  avgDpm: Double,
  positiveRatio: Double,
  negativeRatio: Double,
  aggressiveRatio: Double,
  healthScore: Double,
  healthRank: Int,
  qualityScore: Double,
  dpmGrowthPct: Option[Double],
  topKeywords: Option[String],
  healthTrend: String
)

/** 7. offline_opinion_recommendation — 离线舆情相似视频推荐 */
case class OfflineOpinionRecommendation(
  statDate: String,
  seedVideoId: String,
  seedVideoTitle: String,
  recVideoId: String,
  recVideoTitle: String,
  recVideoPartition: String,
  recUpId: Long,
  recUpName: String,
  similarityScore: Double,
  sentimentCorrelation: Option[Double],
  recType: String,
  recRank: Int,
  recReason: Option[String]
)

/** 8. user_activity_profile — 用户活跃度特征画像 */
case class UserActivityProfile(
  statDate: String,
  senderUidHash: String,
  totalDanmaku: Int,
  activeVideos: Int,
  activePartitions: Option[String],
  sentimentPreference: Option[String],
  positiveRatio: Double,
  negativeRatio: Double,
  aggressiveRatio: Double,
  peakActiveHour: Option[Int],
  avgDanmakuLength: Option[Double],
  topKeywords: Option[String],
  userTag: Option[String],
  isSuspectedWaterArmy: Int
)

/** hybrid_opinion_recommend — 混合推荐最终结果 */
case class HybridOpinionRecommend(
  recDate: String,
  upId: Long,
  videoId: String,
  videoTitle: String,
  videoPartition: String,
  recScore: Double,
  alsSimilarity: Option[Double],
  dpmBoost: Option[Double],
  partitionRelevance: Option[Double],
  riskWarning: Option[String],
  recRank: Int
)
