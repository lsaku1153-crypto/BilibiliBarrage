-- bilibili_opinion 数据库初始化脚本
-- 包含: 6张实时表 (模块4.1) + 9张离线表 (模块4.2)

CREATE DATABASE IF NOT EXISTS bilibili_opinion
  DEFAULT CHARSET utf8mb4
  DEFAULT COLLATE utf8mb4_unicode_ci;

USE bilibili_opinion;

-- ════════════════════════════════════════════════════════════
-- 实时表 (6张) — 模块4.1 写入，DDL来自模块AB接口文档
-- ════════════════════════════════════════════════════════════

-- B-1: rt_dpm_stats
CREATE TABLE IF NOT EXISTS rt_dpm_stats (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id        VARCHAR(32) NOT NULL,
    video_title     VARCHAR(256) NOT NULL,
    video_partition VARCHAR(64) NOT NULL,
    up_id           BIGINT NOT NULL,
    up_name         VARCHAR(64) NOT NULL,
    dpm             INT NOT NULL,
    unique_senders  INT NOT NULL DEFAULT 0,
    avg_video_time  DECIMAL(8,2) NOT NULL DEFAULT 0.00,
    window_start    DATETIME(3) NOT NULL,
    window_end      DATETIME(3) NOT NULL,
    created_at      DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_partition_window (video_partition, window_end),
    INDEX idx_dpm (dpm DESC)
) ENGINE=InnoDB;

-- B-2: rt_sentiment_dist
CREATE TABLE IF NOT EXISTS rt_sentiment_dist (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id        VARCHAR(32) NOT NULL,
    video_title     VARCHAR(256) NOT NULL,
    video_partition VARCHAR(64) NOT NULL,
    up_id           BIGINT NOT NULL,
    up_name         VARCHAR(64) NOT NULL,
    total_danmaku   INT NOT NULL DEFAULT 0,
    positive_count   INT NOT NULL DEFAULT 0,
    neutral_count    INT NOT NULL DEFAULT 0,
    negative_count   INT NOT NULL DEFAULT 0,
    positive_ratio   DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    neutral_ratio    DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    negative_ratio   DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    sentiment_index  DECIMAL(6,2) NOT NULL DEFAULT 50.00,
    aggressive_count INT NOT NULL DEFAULT 0,
    aggressive_ratio DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    video_time_start DECIMAL(8,2) NULL,
    video_time_end   DECIMAL(8,2) NULL,
    window_start     DATETIME(3) NOT NULL,
    window_end       DATETIME(3) NOT NULL,
    window_type      VARCHAR(16) NOT NULL,
    created_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_up_window (up_id, window_end),
    INDEX idx_negative_ratio (negative_ratio DESC),
    INDEX idx_sentiment_index (sentiment_index)
) ENGINE=InnoDB;

-- B-3: rt_hotwords
CREATE TABLE IF NOT EXISTS rt_hotwords (
    id               BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id         VARCHAR(32) NOT NULL,
    video_partition  VARCHAR(64) NOT NULL DEFAULT 'ALL',
    keyword          VARCHAR(64) NOT NULL,
    frequency        INT NOT NULL DEFAULT 0,
    sentiment_avg    DECIMAL(5,4) NOT NULL DEFAULT 0.5000,
    is_negative_trend TINYINT(1) NOT NULL DEFAULT 0,
    window_start     DATETIME(3) NOT NULL,
    window_end       DATETIME(3) NOT NULL,
    created_at       DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_keyword_freq (keyword, frequency DESC),
    INDEX idx_partition_window (video_partition, window_end)
) ENGINE=InnoDB;

-- B-4: rt_alarm_events
CREATE TABLE IF NOT EXISTS rt_alarm_events (
    id                   BIGINT AUTO_INCREMENT PRIMARY KEY,
    alarm_id             VARCHAR(64) NOT NULL UNIQUE,
    alarm_type           VARCHAR(32) NOT NULL,
    video_id             VARCHAR(32) NOT NULL,
    video_title          VARCHAR(256) NOT NULL,
    video_partition      VARCHAR(64) NOT NULL,
    up_id                BIGINT NOT NULL,
    up_name              VARCHAR(64) NOT NULL,
    severity             VARCHAR(16) NOT NULL,
    alarm_time           DATETIME(3) NOT NULL,
    trigger_condition    VARCHAR(256) NOT NULL,
    trigger_value_json   TEXT NOT NULL,
    video_time_start     DECIMAL(8,2) NULL,
    video_time_end       DECIMAL(8,2) NULL,
    sample_danmaku_json  TEXT NULL,
    top_keywords_json    TEXT NULL,
    estimated_audience   INT NULL,
    is_notified          TINYINT(1) NOT NULL DEFAULT 0,
    is_handled            TINYINT(1) NOT NULL DEFAULT 0,
    handled_by            VARCHAR(64) NULL,
    handled_at            DATETIME(3) NULL,
    handle_note           TEXT NULL,
    created_at            DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video (video_id),
    INDEX idx_up (up_id),
    INDEX idx_severity_time (severity, alarm_time),
    INDEX idx_handled (is_handled, alarm_time)
) ENGINE=InnoDB;

-- B-5: rt_up_sentiment_index
CREATE TABLE IF NOT EXISTS rt_up_sentiment_index (
    id                BIGINT AUTO_INCREMENT PRIMARY KEY,
    up_id             BIGINT NOT NULL,
    up_name           VARCHAR(64) NOT NULL,
    video_count       INT NOT NULL DEFAULT 1,
    total_danmaku     INT NOT NULL DEFAULT 0,
    satisfaction_score DECIMAL(5,2) NOT NULL DEFAULT 50.00,
    positive_ratio     DECIMAL(5,4) NOT NULL DEFAULT 0.5000,
    negative_ratio     DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    aggressive_ratio   DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    trend_direction    VARCHAR(8) NOT NULL DEFAULT 'STABLE',
    window_start       DATETIME(3) NOT NULL,
    window_end         DATETIME(3) NOT NULL,
    created_at         DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_up_window (up_id, window_end),
    INDEX idx_satisfaction (satisfaction_score DESC)
) ENGINE=InnoDB;

-- B-6: rt_water_army_suspect
CREATE TABLE IF NOT EXISTS rt_water_army_suspect (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id            VARCHAR(32) NOT NULL,
    video_title         VARCHAR(256) NOT NULL,
    up_id               BIGINT NOT NULL,
    up_name             VARCHAR(64) NOT NULL,
    total_danmaku       INT NOT NULL,
    unique_text_count   INT NOT NULL,
    duplicate_ratio     DECIMAL(5,4) NOT NULL,
    unique_sender_count INT NOT NULL,
    sender_dedup_ratio  DECIMAL(5,4) NOT NULL,
    suspect_level       VARCHAR(16) NOT NULL,
    suspect_reason      VARCHAR(256) NULL,
    window_start        DATETIME(3) NOT NULL,
    window_end          DATETIME(3) NOT NULL,
    created_at          DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_suspect_level (suspect_level, window_end)
) ENGINE=InnoDB;

-- ════════════════════════════════════════════════════════════
-- 离线表 (9张) — 模块4.2 写入，DDL来自模块BC接口文档
-- ════════════════════════════════════════════════════════════

-- O1: opinion_trend_history
CREATE TABLE IF NOT EXISTS opinion_trend_history (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date       DATE NOT NULL,
    video_id        VARCHAR(32) NOT NULL,
    video_title     VARCHAR(256) NOT NULL,
    video_partition VARCHAR(64) NOT NULL,
    up_id           BIGINT NOT NULL,
    up_name         VARCHAR(64) NOT NULL,
    total_danmaku   INT NOT NULL DEFAULT 0,
    positive_ratio  DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    neutral_ratio   DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    negative_ratio  DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    sentiment_index DECIMAL(6,2) NOT NULL DEFAULT 50.00,
    dpm_daily_avg   DECIMAL(10,2) NOT NULL DEFAULT 0.00,
    dpm_peak        INT NOT NULL DEFAULT 0,
    trend_7d        DECIMAL(5,2) NULL,
    trend_30d       DECIMAL(5,2) NULL,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_video (stat_date, video_id),
    INDEX idx_up_date (up_id, stat_date),
    INDEX idx_partition_date (video_partition, stat_date)
) ENGINE=InnoDB;

-- O2: up_health_daily
CREATE TABLE IF NOT EXISTS up_health_daily (
    id                BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date         DATE NOT NULL,
    up_id             BIGINT NOT NULL,
    up_name           VARCHAR(64) NOT NULL,
    total_videos       INT NOT NULL DEFAULT 0,
    total_danmaku      INT NOT NULL DEFAULT 0,
    avg_satisfaction   DECIMAL(5,2) NOT NULL DEFAULT 50.00,
    positive_ratio     DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    neutral_ratio      DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    negative_ratio     DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    aggressive_ratio   DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    dpm_daily_avg      DECIMAL(10,2) NOT NULL DEFAULT 0.00,
    health_score       DECIMAL(5,2) NOT NULL DEFAULT 50.00,
    health_level       VARCHAR(16) NOT NULL DEFAULT 'NORMAL',
    satisfaction_7d    DECIMAL(5,2) NULL,
    satisfaction_30d   DECIMAL(5,2) NULL,
    trend_7d_pct       DECIMAL(6,2) NULL,
    trend_30d_pct      DECIMAL(6,2) NULL,
    churn_risk_flag    TINYINT(1) NOT NULL DEFAULT 0,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_up (stat_date, up_id),
    INDEX idx_health (health_level, stat_date),
    INDEX idx_churn (churn_risk_flag, stat_date)
) ENGINE=InnoDB;

-- O3: wordcloud_daily
CREATE TABLE IF NOT EXISTS wordcloud_daily (
    id               BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date        DATE NOT NULL,
    target_type      VARCHAR(16) NOT NULL,
    target_id        VARCHAR(32) NOT NULL,
    target_name      VARCHAR(256) NULL,
    keyword          VARCHAR(64) NOT NULL,
    frequency        INT NOT NULL DEFAULT 0,
    tfidf_score      DECIMAL(10,4) NOT NULL DEFAULT 0.0000,
    sentiment_label  VARCHAR(16) NULL,
    first_appear_hour TINYINT NULL,
    peak_hour        TINYINT NULL,
    created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_date_type (stat_date, target_type),
    INDEX idx_keyword (keyword),
    INDEX idx_type_target (target_type, target_id, stat_date)
) ENGINE=InnoDB;

-- O4: danmaku_engagement_link
CREATE TABLE IF NOT EXISTS danmaku_engagement_link (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE NOT NULL,
    video_id            VARCHAR(32) NOT NULL,
    video_title         VARCHAR(256) NOT NULL,
    video_partition     VARCHAR(64) NOT NULL,
    up_id               BIGINT NOT NULL,
    up_name             VARCHAR(64) NOT NULL,
    danmaku_count       INT NOT NULL DEFAULT 0,
    positive_ratio      DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    sentiment_index     DECIMAL(6,2) NOT NULL DEFAULT 50.00,
    like_count          INT NOT NULL DEFAULT 0,
    coin_count          INT NOT NULL DEFAULT 0,
    collect_count       INT NOT NULL DEFAULT 0,
    share_count         INT NOT NULL DEFAULT 0,
    view_count          INT NOT NULL DEFAULT 0,
    like_per_danmaku    DECIMAL(8,4) NULL,
    coin_per_danmaku    DECIMAL(8,4) NULL,
    engagement_anomaly  TINYINT(1) NOT NULL DEFAULT 0,
    anomaly_reason      VARCHAR(256) NULL,
    created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_video (stat_date, video_id),
    INDEX idx_anomaly (engagement_anomaly, stat_date),
    INDEX idx_partition (video_partition, stat_date)
) ENGINE=InnoDB;

-- O5: up_churn_risk
CREATE TABLE IF NOT EXISTS up_churn_risk (
    id                 BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date          DATE NOT NULL,
    up_id              BIGINT NOT NULL,
    up_name            VARCHAR(64) NOT NULL,
    current_health     DECIMAL(5,2) NOT NULL DEFAULT 50.00,
    health_7d_ago      DECIMAL(5,2) NULL,
    health_drop_pct    DECIMAL(6,2) NOT NULL DEFAULT 0.00,
    current_dpm_avg    DECIMAL(10,2) NOT NULL DEFAULT 0.00,
    dpm_7d_ago         DECIMAL(10,2) NULL,
    dpm_drop_pct       DECIMAL(6,2) NOT NULL DEFAULT 0.00,
    negative_ratio_now  DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    aggressive_ratio_now DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    risk_level         VARCHAR(16) NOT NULL DEFAULT 'NONE',
    risk_factors       VARCHAR(512) NULL,
    recommended_action VARCHAR(512) NULL,
    is_notified        TINYINT(1) NOT NULL DEFAULT 0,
    created_at         DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_date_risk (stat_date, risk_level),
    INDEX idx_up (up_id, stat_date),
    INDEX idx_notified (is_notified, stat_date)
) ENGINE=InnoDB;

-- O6: partition_ranking_daily
CREATE TABLE IF NOT EXISTS partition_ranking_daily (
    id                 BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date          DATE NOT NULL,
    video_partition    VARCHAR(64) NOT NULL,
    active_video_count  INT NOT NULL DEFAULT 0,
    total_danmaku       INT NOT NULL DEFAULT 0,
    avg_dpm             DECIMAL(10,2) NOT NULL DEFAULT 0.00,
    positive_ratio      DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    negative_ratio      DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    aggressive_ratio    DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    health_score        DECIMAL(5,2) NOT NULL DEFAULT 50.00,
    health_rank         INT NOT NULL,
    quality_score       DECIMAL(5,2) NOT NULL DEFAULT 50.00,
    dpm_growth_pct      DECIMAL(6,2) NULL,
    top_keywords        VARCHAR(1024) NULL,
    health_trend        VARCHAR(16) NOT NULL DEFAULT 'STABLE',
    created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_partition (stat_date, video_partition),
    INDEX idx_rank (health_rank)
) ENGINE=InnoDB;

-- O7: offline_opinion_recommendation
CREATE TABLE IF NOT EXISTS offline_opinion_recommendation (
    id                    BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date             DATE NOT NULL,
    seed_video_id         VARCHAR(32) NOT NULL,
    seed_video_title      VARCHAR(256) NOT NULL,
    rec_video_id          VARCHAR(32) NOT NULL,
    rec_video_title       VARCHAR(256) NOT NULL,
    rec_video_partition   VARCHAR(64) NOT NULL,
    rec_up_id             BIGINT NOT NULL,
    rec_up_name           VARCHAR(64) NOT NULL,
    similarity_score      DECIMAL(8,6) NOT NULL DEFAULT 0.000000,
    sentiment_correlation DECIMAL(6,4) NULL,
    rec_type              VARCHAR(32) NOT NULL,
    rec_rank              INT NOT NULL,
    rec_reason            VARCHAR(256) NULL,
    created_at            DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_seed (seed_video_id, stat_date),
    INDEX idx_rec (rec_video_id, stat_date),
    INDEX idx_type_rank (rec_type, rec_rank)
) ENGINE=InnoDB;

-- O8: hybrid_opinion_recommend
CREATE TABLE IF NOT EXISTS hybrid_opinion_recommend (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    rec_date            DATE NOT NULL,
    up_id               BIGINT NOT NULL,
    video_id            VARCHAR(32) NOT NULL,
    video_title         VARCHAR(256) NOT NULL,
    video_partition     VARCHAR(64) NOT NULL,
    rec_score           DECIMAL(8,4) NOT NULL DEFAULT 0.0000,
    als_similarity      DECIMAL(8,6) NULL,
    dpm_boost           DECIMAL(8,4) NULL,
    partition_relevance DECIMAL(8,4) NULL,
    risk_warning        VARCHAR(64) NULL,
    rec_rank            INT NOT NULL,
    created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_up_video (rec_date, up_id, video_id),
    INDEX idx_up_date (up_id, rec_date),
    INDEX idx_rank (rec_date, rec_rank)
) ENGINE=InnoDB;

-- O9: user_activity_profile
CREATE TABLE IF NOT EXISTS user_activity_profile (
    id                    BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date             DATE NOT NULL,
    sender_uid_hash       VARCHAR(64) NOT NULL,
    total_danmaku         INT NOT NULL DEFAULT 0,
    active_videos          INT NOT NULL DEFAULT 0,
    active_partitions      VARCHAR(512) NULL,
    sentiment_preference   VARCHAR(32) NULL,
    positive_ratio         DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    negative_ratio         DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    aggressive_ratio       DECIMAL(5,4) NOT NULL DEFAULT 0.0000,
    peak_active_hour       TINYINT NULL,
    avg_danmaku_length     DECIMAL(5,2) NULL,
    top_keywords           VARCHAR(1024) NULL,
    user_tag               VARCHAR(64) NULL,
    is_suspected_water_army TINYINT(1) NOT NULL DEFAULT 0,
    created_at             DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_user (stat_date, sender_uid_hash),
    INDEX idx_tag (user_tag, stat_date),
    INDEX idx_suspect (is_suspected_water_army, stat_date)
) ENGINE=InnoDB;

-- ════════════════════════════════════════════════════════════
