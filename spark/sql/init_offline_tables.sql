-- ============================================================
-- B站弹幕情感分析 — 离线分析结果表建表 SQL
-- 成员B: 离线分析与推荐引擎 (SparkSQL + ALS)
-- 对应 BRD 4.2.3 章节
-- ============================================================

-- ============================================================
-- 1. 多视频历史情感走势对比表
-- 任务: 03:00 - 多视频历史情感走势对比
-- ============================================================
CREATE TABLE IF NOT EXISTS opinion_trend_history (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date       DATE            NOT NULL,
    video_id        VARCHAR(32)     NOT NULL,
    video_title     VARCHAR(256)    NOT NULL,
    video_partition VARCHAR(64)     NOT NULL,
    up_id           BIGINT          NOT NULL,
    up_name         VARCHAR(64)     NOT NULL,
    total_danmaku   INT             NOT NULL DEFAULT 0,
    positive_ratio  DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    neutral_ratio   DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio  DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    sentiment_index DECIMAL(6,2)    NOT NULL DEFAULT 50.00,
    dpm_daily_avg   DECIMAL(10,2)   NOT NULL DEFAULT 0.00 COMMENT '日平均DPM',
    dpm_peak        INT             NOT NULL DEFAULT 0 COMMENT '日DPM峰值',
    trend_7d        DECIMAL(5,2)    NULL COMMENT '7日情感趋势变化值',
    trend_30d       DECIMAL(5,2)    NULL COMMENT '30日情感趋势变化值',
    created_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_video (stat_date, video_id),
    INDEX idx_up_date (up_id, stat_date),
    INDEX idx_partition_date (video_partition, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='多视频历史情感走势对比表 - SparkSQL T+1 凌晨 03:00';

-- ============================================================
-- 2. UP主粉丝情感健康度日报表
-- 任务: 03:30 - UP主粉丝情感健康度趋势
-- ============================================================
CREATE TABLE IF NOT EXISTS up_health_daily (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    total_videos        INT             NOT NULL DEFAULT 0 COMMENT '当日活跃视频数',
    total_danmaku       INT             NOT NULL DEFAULT 0 COMMENT '当日总弹幕量',
    avg_satisfaction    DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '日均满意度指数',
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    neutral_ratio       DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio    DECIMAL(5,4)    NOT NULL DEFAULT 0.0000 COMMENT '攻击性弹幕比例',
    dpm_daily_avg       DECIMAL(10,2)   NOT NULL DEFAULT 0.00,
    health_score        DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '综合健康度评分0-100',
    health_level        VARCHAR(16)     NOT NULL DEFAULT 'NORMAL' COMMENT 'HEALTHY/NORMAL/RISK/CRITICAL',
    satisfaction_7d     DECIMAL(5,2)    NULL COMMENT '7日满意度均值',
    satisfaction_30d    DECIMAL(5,2)    NULL COMMENT '30日满意度均值',
    trend_7d_pct        DECIMAL(6,2)    NULL COMMENT '7日趋势变化百分比',
    trend_30d_pct       DECIMAL(6,2)    NULL COMMENT '30日趋势变化百分比',
    churn_risk_flag     TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '流失高危标记 0=正常 1=高危',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_up (stat_date, up_id),
    INDEX idx_health (health_level, stat_date),
    INDEX idx_churn (churn_risk_flag, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='UP主粉丝情感健康度日报表 - SparkSQL T+1 凌晨 03:30';

-- ============================================================
-- 3. 视频弹幕高频词云日聚合表
-- 任务: 04:00 - 高频词云日聚合统计
-- ============================================================
CREATE TABLE IF NOT EXISTS wordcloud_daily (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date       DATE            NOT NULL,
    target_type     VARCHAR(16)     NOT NULL COMMENT 'VIDEO/PARTITION/GLOBAL',
    target_id       VARCHAR(32)     NOT NULL COMMENT 'video_id 或 partition_name 或 GLOBAL',
    target_name     VARCHAR(256)    NULL COMMENT '视频标题或分区名',
    keyword         VARCHAR(64)     NOT NULL,
    frequency       INT             NOT NULL DEFAULT 0 COMMENT '当日出现频次',
    tfidf_score     DECIMAL(10,4)   NOT NULL DEFAULT 0.0000 COMMENT 'TF-IDF权重值',
    sentiment_label VARCHAR(16)     NULL COMMENT '关联主情感 POSITIVE/NEUTRAL/NEGATIVE',
    first_appear_hour  TINYINT      NULL COMMENT '首次出现小时(0-23)',
    peak_hour        TINYINT        NULL COMMENT '峰值出现小时(0-23)',
    created_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_date_type (stat_date, target_type),
    INDEX idx_keyword (keyword),
    INDEX idx_type_target (target_type, target_id, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='视频弹幕高频词云日聚合表 - SparkSQL T+1 凌晨 04:00';

-- ============================================================
-- 4. 弹幕评论联动关联性分析表
-- 任务: 04:30 - 弹幕评论联动关联性分析
-- ============================================================
CREATE TABLE IF NOT EXISTS danmaku_engagement_link (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    video_id            VARCHAR(32)     NOT NULL,
    video_title         VARCHAR(256)    NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    danmaku_count       INT             NOT NULL DEFAULT 0,
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    sentiment_index     DECIMAL(6,2)    NOT NULL DEFAULT 50.00,
    like_count          INT             NOT NULL DEFAULT 0 COMMENT '点赞数',
    coin_count          INT             NOT NULL DEFAULT 0 COMMENT '投币数',
    collect_count       INT             NOT NULL DEFAULT 0 COMMENT '收藏数',
    share_count         INT             NOT NULL DEFAULT 0 COMMENT '分享数',
    view_count          INT             NOT NULL DEFAULT 0 COMMENT '播放量',
    like_per_danmaku    DECIMAL(8,4)    NULL COMMENT '每弹幕点赞比',
    coin_per_danmaku    DECIMAL(8,4)    NULL COMMENT '每弹幕投币比',
    engagement_anomaly  TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '联动异常标记：弹幕好评但互动低',
    anomaly_reason      VARCHAR(256)    NULL,
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_video (stat_date, video_id),
    INDEX idx_anomaly (engagement_anomaly, stat_date),
    INDEX idx_partition (video_partition, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='弹幕评论联动关联性分析表 - SparkSQL T+1 凌晨 04:30';

-- ============================================================
-- 5. 流失高危UP主预警表
-- 任务: 05:00 - 流失高危UP主预警
-- ============================================================
CREATE TABLE IF NOT EXISTS up_churn_risk (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    current_health      DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '当前健康度',
    health_7d_ago       DECIMAL(5,2)    NULL COMMENT '7日前健康度',
    health_drop_pct     DECIMAL(6,2)    NOT NULL DEFAULT 0.00 COMMENT '健康度下降百分比',
    current_dpm_avg     DECIMAL(10,2)   NOT NULL DEFAULT 0.00 COMMENT '当前日均DPM',
    dpm_7d_ago          DECIMAL(10,2)   NULL COMMENT '7日前日均DPM',
    dpm_drop_pct        DECIMAL(6,2)    NOT NULL DEFAULT 0.00 COMMENT 'DPM下降百分比',
    negative_ratio_now  DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio_now DECIMAL(5,4)   NOT NULL DEFAULT 0.0000,
    risk_level          VARCHAR(16)     NOT NULL DEFAULT 'NONE' COMMENT 'CRITICAL/HIGH/MEDIUM/LOW/NONE',
    risk_factors        VARCHAR(512)    NULL COMMENT '风险因素描述（JSON数组）',
    recommended_action  VARCHAR(512)    NULL COMMENT '建议干预措施',
    is_notified         TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '是否已通知运营',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_date_risk (stat_date, risk_level),
    INDEX idx_up (up_id, stat_date),
    INDEX idx_notified (is_notified, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='流失高危UP主预警表 - SparkSQL T+1 凌晨 05:00';

-- ============================================================
-- 6. 分区舆情排行榜与健康度报告表
-- 任务: 05:30 - 分区舆情排行榜
-- ============================================================
CREATE TABLE IF NOT EXISTS partition_ranking_daily (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    active_video_count  INT             NOT NULL DEFAULT 0,
    total_danmaku       INT             NOT NULL DEFAULT 0,
    avg_dpm             DECIMAL(10,2)   NOT NULL DEFAULT 0.00,
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio    DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    health_score        DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '综合健康度评分',
    health_rank         INT             NOT NULL COMMENT '全平台排名',
    quality_score       DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '弹幕质量评分',
    dpm_growth_pct      DECIMAL(6,2)    NULL COMMENT 'DPM较前日增长率',
    top_keywords        VARCHAR(1024)   NULL COMMENT '分区Top热词JSON',
    health_trend        VARCHAR(16)     NOT NULL DEFAULT 'STABLE' COMMENT 'RISING/FALLING/STABLE',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_partition (stat_date, video_partition),
    INDEX idx_rank (health_rank)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='分区舆情排行榜与健康度报告表 - SparkSQL T+1 凌晨 05:30';

-- ============================================================
-- 7. 离线舆情相似视频推荐结果表
-- 任务: 06:00 - ALS相似舆情推荐训练
-- ============================================================
CREATE TABLE IF NOT EXISTS offline_opinion_recommendation (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    seed_video_id       VARCHAR(32)     NOT NULL COMMENT '源视频ID',
    seed_video_title    VARCHAR(256)    NOT NULL,
    rec_video_id        VARCHAR(32)     NOT NULL COMMENT '推荐视频ID',
    rec_video_title     VARCHAR(256)    NOT NULL,
    rec_video_partition VARCHAR(64)     NOT NULL,
    rec_up_id           BIGINT          NOT NULL,
    rec_up_name         VARCHAR(64)     NOT NULL,
    similarity_score    DECIMAL(8,6)    NOT NULL DEFAULT 0.000000 COMMENT '舆情走势余弦相似度',
    sentiment_correlation DECIMAL(6,4)  NULL COMMENT '情感相关系数',
    rec_type            VARCHAR(32)     NOT NULL COMMENT 'ALS_COLLABORATIVE / SENTIMENT_SIMILAR / TAG_RELEVANT',
    rec_rank            INT             NOT NULL COMMENT '推荐排名',
    rec_reason          VARCHAR(256)    NULL COMMENT '推荐理由',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_seed (seed_video_id, stat_date),
    INDEX idx_rec (rec_video_id, stat_date),
    INDEX idx_type_rank (rec_type, rec_rank)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='离线舆情相似视频推荐结果表 - SparkSQL T+1 凌晨 06:00';

-- ============================================================
-- 8. 用户活跃度特征画像表
-- 任务: 06:30 - 用户活跃度特征画像
-- ============================================================
CREATE TABLE IF NOT EXISTS user_activity_profile (
    id                      BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date               DATE            NOT NULL,
    sender_uid_hash         VARCHAR(64)     NOT NULL COMMENT '发送者UID哈希（匿名化）',
    total_danmaku           INT             NOT NULL DEFAULT 0 COMMENT '当日总弹幕量',
    active_videos           INT             NOT NULL DEFAULT 0 COMMENT '参与视频数',
    active_partitions       VARCHAR(512)    NULL COMMENT '活跃分区分布JSON',
    sentiment_preference    VARCHAR(32)     NULL COMMENT '情感偏好 POSITIVE_BIAS/NEUTRAL_BIAS/NEGATIVE_BIAS',
    positive_ratio          DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio          DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio        DECIMAL(5,4)    NOT NULL DEFAULT 0.0000 COMMENT '攻击性弹幕占比',
    peak_active_hour        TINYINT         NULL COMMENT '活跃高峰时段(0-23)',
    avg_danmaku_length      DECIMAL(5,2)    NULL COMMENT '平均弹幕长度',
    top_keywords            VARCHAR(1024)   NULL COMMENT '常用关键词JSON',
    user_tag                VARCHAR(64)     NULL COMMENT '用户标签：PASSIVE_VIEWER/ACTIVE_FAN/CRITIC/TROLL/UNKNOWN',
    is_suspected_water_army TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '是否疑似水军',
    created_at              DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_user (stat_date, sender_uid_hash),
    INDEX idx_tag (user_tag, stat_date),
    INDEX idx_suspect (is_suspected_water_army, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='用户活跃度特征画像表 - SparkSQL T+1 凌晨 06:30';

-- ============================================================
-- 9. 混合推荐最终结果表（供前端查询）
-- 任务: 混合推荐引擎 (依赖06:00 ALS结果)
-- ============================================================
CREATE TABLE IF NOT EXISTS hybrid_opinion_recommend (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    rec_date            DATE            NOT NULL,
    up_id               BIGINT          NOT NULL,
    video_id            VARCHAR(32)     NOT NULL,
    video_title         VARCHAR(256)    NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    rec_score           DECIMAL(8,4)    NOT NULL DEFAULT 0.0000 COMMENT '混合推荐综合评分',
    als_similarity      DECIMAL(8,6)    NULL COMMENT 'ALS相似度权重',
    dpm_boost           DECIMAL(8,4)    NULL COMMENT '实时热度增强权重',
    partition_relevance DECIMAL(8,4)    NULL COMMENT '分区相关性权重',
    risk_warning        VARCHAR(64)     NULL COMMENT '风险警示标签',
    rec_rank            INT             NOT NULL COMMENT '最终排名',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_up_date (up_id, rec_date),
    INDEX idx_rank (rec_date, rec_rank),
    UNIQUE KEY uk_date_up_video (rec_date, up_id, video_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='混合推荐最终结果表 - 离线+实时融合后写入，供Flask API查询';
