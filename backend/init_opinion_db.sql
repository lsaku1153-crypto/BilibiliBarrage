-- bilibili_opinion 数据库初始化脚本
-- 包含: 6张实时表 (模块4.1) + 9张离线表 (模块4.2) + Mock测试数据
-- 用于模块4.3 Flask API 本地测试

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
-- Mock 测试数据 — 确保每个 API 端点都能返回数据
-- ════════════════════════════════════════════════════════════

-- 测试用的 UP 主和视频
-- up_id=1001: 科技观察家 (UP角色测试: username=saku_up, 绑此up_id)
-- up_id=1002: 游戏达人
-- up_id=1003: 动漫评论家

-- ── 实时表 Mock 数据 ──

-- rt_dpm_stats: DPM实时统计
INSERT INTO rt_dpm_stats (video_id, video_title, video_partition, up_id, up_name, dpm, unique_senders, avg_video_time, window_start, window_end) VALUES
('BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 1250, 890, 342.50, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 1180, 850, 340.00, DATE_SUB(NOW(), INTERVAL 70 SECOND), DATE_SUB(NOW(), INTERVAL 10 SECOND)),
('BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 8500, 3200, 185.00, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('BV1zz933e9fF', '2026年度游戏大作盘点', '游戏区', 1002, '游戏达人', 3200, 2100, 520.00, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('BV1aa044f0gG', '新番吐槽：四月是你的谎言', '动漫区', 1003, '动漫评论家', 2100, 1500, 200.00, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('BV1bb155g1hH', 'Python入门教程-从零到一', '科技区', 1001, '科技观察家', 980, 750, 120.00, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW());

-- rt_sentiment_dist: 情感分布
INSERT INTO rt_sentiment_dist (video_id, video_title, video_partition, up_id, up_name, total_danmaku, positive_count, neutral_count, negative_count, positive_ratio, neutral_ratio, negative_ratio, sentiment_index, aggressive_count, aggressive_ratio, video_time_start, video_time_end, window_start, window_end, window_type) VALUES
('BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 450, 320, 80, 50, 0.7111, 0.1778, 0.1111, 78.50, 12, 0.0267, 0.00, 60.00, DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW(), '30s'),
('BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 1200, 150, 90, 960, 0.1250, 0.0750, 0.8000, 25.30, 250, 0.2083, 180.00, 190.00, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW(), '10s'),
('BV1zz933e9fF', '2026年度游戏大作盘点', '游戏区', 1002, '游戏达人', 680, 420, 180, 80, 0.6176, 0.2647, 0.1176, 72.10, 30, 0.0441, 500.00, 530.00, DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW(), '30s'),
('BV1aa044f0gG', '新番吐槽：四月是你的谎言', '动漫区', 1003, '动漫评论家', 520, 350, 100, 70, 0.6731, 0.1923, 0.1346, 74.80, 18, 0.0346, 180.00, 210.00, DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW(), '30s'),
('BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 380, 280, 60, 40, 0.7368, 0.1579, 0.1053, 80.20, 8, 0.0211, 60.00, 120.00, DATE_SUB(NOW(), INTERVAL 60 SECOND), DATE_SUB(NOW(), INTERVAL 30 SECOND), '30s'),
('BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 1050, 130, 70, 850, 0.1238, 0.0667, 0.8095, 24.10, 220, 0.2095, 180.00, 190.00, DATE_SUB(NOW(), INTERVAL 40 SECOND), DATE_SUB(NOW(), INTERVAL 10 SECOND), '10s');

-- rt_hotwords: 高频词
INSERT INTO rt_hotwords (video_id, video_partition, keyword, frequency, sentiment_avg, is_negative_trend, window_start, window_end) VALUES
('ALL', 'ALL', 'AI', 520, 0.7500, 0, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('ALL', 'ALL', '太好', 480, 0.8900, 0, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('ALL', 'ALL', '退钱', 350, 0.1200, 1, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('ALL', 'ALL', '取关', 200, 0.1000, 1, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('BV1yy822d8nE', '科技区', '退钱', 280, 0.0800, 1, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('BV1yy822d8nE', '科技区', '恶心', 150, 0.0500, 1, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('BV1xx411c7mD', '科技区', '讲得好', 320, 0.9200, 0, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('ALL', 'ALL', '神作', 180, 0.8500, 0, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('ALL', 'ALL', '太坑', 120, 0.1500, 1, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW()),
('ALL', 'ALL', '点赞', 300, 0.7000, 0, DATE_SUB(NOW(), INTERVAL 10 SECOND), NOW());

-- rt_alarm_events: 报警事件
INSERT INTO rt_alarm_events (alarm_id, alarm_type, video_id, video_title, video_partition, up_id, up_name, severity, alarm_time, trigger_condition, trigger_value_json, video_time_start, video_time_end, sample_danmaku_json, top_keywords_json, estimated_audience, is_notified, is_handled) VALUES
('alarm_20260602_001', 'SENTIMENT_CRASH', 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 'CRITICAL', DATE_SUB(NOW(), INTERVAL 30 SECOND), 'negative_ratio > 0.6 within 10s window', '{"negative_ratio":0.80,"positive_ratio":0.12,"dpm":8500,"baseline_dpm":1200}', 180.00, 190.00, '["这也太坑了吧！！","品牌方出来解释！","退钱退钱！！！"]', '["退钱","取关","太坑","恶心"]', 25000, 0, 0),
('alarm_20260602_002', 'DPM_SPIKE', 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 'HIGH', DATE_SUB(NOW(), INTERVAL 60 SECOND), 'dpm > 5x baseline', '{"dpm":8500,"baseline_dpm":1200,"multiplier":7.08}', 180.00, 190.00, '["什么情况？？","弹幕突然好多"]', '["什么情况","弹幕"]', 20000, 0, 0),
('alarm_20260602_003', 'AGGRESSIVE_SURGE', 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 'HIGH', DATE_SUB(NOW(), INTERVAL 45 SECOND), 'aggressive_ratio > 0.30', '{"aggressive_ratio":0.35,"threshold":0.30}', 185.00, 195.00, '["垃圾品牌滚出B站！","骗子！！"]', '["垃圾","骗子"]', 15000, 1, 0),
('alarm_20260601_001', 'WATER_ARMY', 'BV1aa044f0gG', '新番吐槽：四月是你的谎言', '动漫区', 1003, '动漫评论家', 'MEDIUM', DATE_SUB(NOW(), INTERVAL 3600 SECOND), 'duplicate_ratio > 0.40', '{"duplicate_ratio":0.52,"sender_dedup_ratio":0.15}', 200.00, 210.00, '["神作！","神作！","神作！"]', '["神作"]', 5000, 1, 1);

-- rt_up_sentiment_index: UP主满意度
INSERT INTO rt_up_sentiment_index (up_id, up_name, video_count, total_danmaku, satisfaction_score, positive_ratio, negative_ratio, aggressive_ratio, trend_direction, window_start, window_end) VALUES
(1001, '科技观察家', 5, 15000, 68.50, 0.6500, 0.1800, 0.0520, 'FALLING', DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW()),
(1002, '游戏达人', 3, 22000, 82.30, 0.7800, 0.0800, 0.0250, 'RISING', DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW()),
(1003, '动漫评论家', 4, 18000, 75.20, 0.7200, 0.1200, 0.0350, 'STABLE', DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW());

-- rt_water_army_suspect: 水军嫌疑
INSERT INTO rt_water_army_suspect (video_id, video_title, up_id, up_name, total_danmaku, unique_text_count, duplicate_ratio, unique_sender_count, sender_dedup_ratio, suspect_level, suspect_reason, window_start, window_end) VALUES
('BV1aa044f0gG', '新番吐槽：四月是你的谎言', 1003, '动漫评论家', 520, 280, 0.4615, 85, 0.1635, 'HIGH', '文本重复率46%+发送者去重率仅16%', DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW()),
('BV1yy822d8nE', '【争议】某品牌产品实测翻车', 1001, '科技观察家', 1200, 900, 0.2500, 600, 0.5000, 'MEDIUM', '短时间内大量相似内容', DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW()),
('BV1zz933e9fF', '2026年度游戏大作盘点', 1002, '游戏达人', 680, 580, 0.1471, 420, 0.6176, 'LOW', '轻微刷屏现象', DATE_SUB(NOW(), INTERVAL 30 SECOND), NOW());

-- ── 离线表 Mock 数据 ──

-- opinion_trend_history: 历史趋势 (最近7天)
INSERT INTO opinion_trend_history (stat_date, video_id, video_title, video_partition, up_id, up_name, total_danmaku, positive_ratio, neutral_ratio, negative_ratio, sentiment_index, dpm_daily_avg, dpm_peak, trend_7d, trend_30d) VALUES
(DATE_SUB(CURDATE(), INTERVAL 0 DAY), 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 12500, 0.7200, 0.1680, 0.1120, 78.50, 1250.50, 3200, 3.20, 8.50),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 11800, 0.7100, 0.1750, 0.1150, 77.80, 1180.00, 2900, 2.80, 7.90),
(DATE_SUB(CURDATE(), INTERVAL 2 DAY), 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 13200, 0.7350, 0.1600, 0.1050, 79.20, 1320.00, 3500, 4.50, 9.10),
(DATE_SUB(CURDATE(), INTERVAL 0 DAY), 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 45000, 0.1500, 0.0800, 0.7700, 28.30, 4500.00, 9800, -15.50, -22.30),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 38000, 0.1800, 0.0900, 0.7300, 32.10, 3800.00, 8500, -12.00, -18.50),
(DATE_SUB(CURDATE(), INTERVAL 0 DAY), 'BV1zz933e9fF', '2026年度游戏大作盘点', '游戏区', 1002, '游戏达人', 28000, 0.6500, 0.2300, 0.1200, 74.50, 2800.00, 5200, 5.20, 10.30),
(DATE_SUB(CURDATE(), INTERVAL 0 DAY), 'BV1aa044f0gG', '新番吐槽：四月是你的谎言', '动漫区', 1003, '动漫评论家', 22000, 0.6800, 0.1900, 0.1300, 75.80, 2200.00, 4800, 1.50, 3.20);

-- up_health_daily: UP主健康度
INSERT INTO up_health_daily (stat_date, up_id, up_name, total_videos, total_danmaku, avg_satisfaction, positive_ratio, neutral_ratio, negative_ratio, aggressive_ratio, dpm_daily_avg, health_score, health_level, satisfaction_7d, satisfaction_30d, trend_7d_pct, trend_30d_pct, churn_risk_flag) VALUES
(DATE_SUB(CURDATE(), INTERVAL 0 DAY), 1001, '科技观察家', 5, 85000, 65.20, 0.6200, 0.1800, 0.2000, 0.0580, 2850.00, 62.50, 'NORMAL', 68.50, 72.30, -4.80, -8.20, 0),
(DATE_SUB(CURDATE(), INTERVAL 0 DAY), 1002, '游戏达人', 3, 52000, 82.50, 0.7800, 0.1400, 0.0800, 0.0280, 3600.00, 85.20, 'HEALTHY', 80.00, 78.50, 3.10, 5.20, 0),
(DATE_SUB(CURDATE(), INTERVAL 0 DAY), 1003, '动漫评论家', 4, 48000, 74.80, 0.7200, 0.1500, 0.1300, 0.0380, 2400.00, 76.50, 'HEALTHY', 73.50, 71.20, 1.80, 3.50, 0),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1001, '科技观察家', 5, 78000, 68.50, 0.6500, 0.1700, 0.1800, 0.0520, 2600.00, 68.00, 'NORMAL', 70.00, 73.00, -2.50, -5.80, 0),
(DATE_SUB(CURDATE(), INTERVAL 7 DAY), 1001, '科技观察家', 4, 65000, 75.00, 0.7200, 0.1500, 0.1300, 0.0350, 2200.00, 78.00, 'HEALTHY', 76.00, 75.00, 1.00, 2.00, 0);

-- wordcloud_daily: 词云
INSERT INTO wordcloud_daily (stat_date, target_type, target_id, target_name, keyword, frequency, tfidf_score, sentiment_label, first_appear_hour, peak_hour) VALUES
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'VIDEO', 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', 'AI', 520, 8.5230, 'POSITIVE', 8, 20),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'VIDEO', 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '讲得好', 380, 7.1250, 'POSITIVE', 9, 21),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'VIDEO', 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '技术', 280, 5.8320, 'NEUTRAL', 8, 19),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'VIDEO', 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '退钱', 560, 9.2150, 'NEGATIVE', 10, 22),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'VIDEO', 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '垃圾', 320, 6.4500, 'NEGATIVE', 10, 22),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'VIDEO', 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '取关', 280, 5.9800, 'NEGATIVE', 10, 23),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'GLOBAL', 'GLOBAL', '全平台', 'AI', 850, 10.5200, 'POSITIVE', 7, 21),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'PARTITION', '科技区', '科技区', 'AI', 620, 9.8500, 'POSITIVE', 8, 20);

-- danmaku_engagement_link: 弹幕评论联动
INSERT INTO danmaku_engagement_link (stat_date, video_id, video_title, video_partition, up_id, up_name, danmaku_count, positive_ratio, sentiment_index, like_count, coin_count, collect_count, share_count, view_count, like_per_danmaku, coin_per_danmaku, engagement_anomaly, anomaly_reason) VALUES
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', '科技区', 1001, '科技观察家', 12500, 0.7200, 78.50, 8500, 3200, 1500, 800, 120000, 0.6800, 0.2560, 0, NULL),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', '科技区', 1001, '科技观察家', 45000, 0.1500, 28.30, 25000, 8000, 3500, 5000, 350000, 0.5556, 0.1778, 0, NULL),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1zz933e9fF', '2026年度游戏大作盘点', '游戏区', 1002, '游戏达人', 28000, 0.6500, 74.50, 22000, 9500, 4200, 1800, 280000, 0.7857, 0.3393, 0, NULL),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1aa044f0gG', '新番吐槽：四月是你的谎言', '动漫区', 1003, '动漫评论家', 22000, 0.6800, 75.80, 18000, 7200, 3800, 1200, 200000, 0.8182, 0.3273, 0, NULL),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1cc266h2iI', '某UP主争议言论剪辑', '科技区', 1001, '科技观察家', 32000, 0.8500, 88.20, 1200, 180, 90, 320, 85000, 0.0375, 0.0056, 1, '弹幕高正向但点赞/投币异常偏低，疑似机器刷弹幕');

-- up_churn_risk: 流失风险预警
INSERT INTO up_churn_risk (stat_date, up_id, up_name, current_health, health_7d_ago, health_drop_pct, current_dpm_avg, dpm_7d_ago, dpm_drop_pct, negative_ratio_now, aggressive_ratio_now, risk_level, risk_factors, recommended_action, is_notified) VALUES
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1001, '科技观察家', 62.50, 78.00, 19.87, 2850.00, 2200.00, -29.55, 0.2000, 0.0580, 'HIGH', '["健康度7日下降19.87%","争议视频导致负面激增","DPM虽然上升但情感崩塌"]', '建议UP主发布澄清视频，降低负面情绪；运营团队持续监控舆情走向', 0),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1003, '动漫评论家', 76.50, 79.00, 3.16, 2400.00, 2350.00, -2.13, 0.1300, 0.0380, 'LOW', '["健康度小幅下降3.16%"]', '关注新番评论区风向，及时调整内容策略', 0),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1002, '游戏达人', 85.20, 83.00, -2.65, 3600.00, 3400.00, -5.88, 0.0800, 0.0280, 'NONE', NULL, NULL, 0);

-- partition_ranking_daily: 分区排行榜
INSERT INTO partition_ranking_daily (stat_date, video_partition, active_video_count, total_danmaku, avg_dpm, positive_ratio, negative_ratio, aggressive_ratio, health_score, health_rank, quality_score, dpm_growth_pct, top_keywords, health_trend) VALUES
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), '游戏区', 3200, 5200000, 2800.50, 0.6800, 0.1500, 0.0350, 82.50, 1, 78.00, 12.50, '["大作","神优化","画质"]', 'RISING'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), '科技区', 2500, 4800000, 2500.00, 0.6200, 0.2000, 0.0520, 68.00, 2, 65.00, -5.20, '["AI","芯片","评测"]', 'FALLING'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), '动漫区', 2800, 4200000, 2100.00, 0.7200, 0.1200, 0.0300, 78.50, 3, 75.00, 8.30, '["新番","四月","神作"]', 'RISING'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), '生活区', 1800, 3800000, 1900.00, 0.6500, 0.1600, 0.0400, 72.00, 4, 68.00, 3.10, '["美食","旅游","日常"]', 'STABLE'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), '知识区', 1200, 2500000, 1500.00, 0.7500, 0.1000, 0.0250, 80.00, 5, 82.00, 15.80, '["科普","历史","数学"]', 'RISING');

-- offline_opinion_recommendation: ALS相似舆情推荐
INSERT INTO offline_opinion_recommendation (stat_date, seed_video_id, seed_video_title, rec_video_id, rec_video_title, rec_video_partition, rec_up_id, rec_up_name, similarity_score, sentiment_correlation, rec_type, rec_rank, rec_reason) VALUES
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', 'BV1dd377i3jJ', 'AI时代：程序员的未来在哪里', '科技区', 1001, '科技观察家', 0.892500, 0.7850, 'ALS_COLLABORATIVE', 1, '舆情走势高度相似，受众重叠度85%'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', 'BV1ee488j4kK', 'ChatGPT vs 文心一言：实测对比', '科技区', 1001, '科技观察家', 0.823000, 0.7200, 'SENTIMENT_SIMILAR', 2, '情感曲线相似度82%，弹幕情绪分布接近'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1xx411c7mD', '【深度解析】2026年AI大模型技术趋势', 'BV1ff599k5lL', '大模型开源生态全景解读', '知识区', 1005, '知识科普君', 0.751200, 0.6500, 'ALS_COLLABORATIVE', 3, 'ALS协同过滤推荐，受众偏好匹配'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1yy822d8nE', '【争议】某品牌产品实测翻车', 'BV1gg600l6mM', '品牌翻车大盘点：2026上半年', '科技区', 1001, '科技观察家', 0.915000, 0.8800, 'SENTIMENT_SIMILAR', 1, '负面舆情走势几乎一致，用户情绪高度相关'),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'BV1zz933e9fF', '2026年度游戏大作盘点', 'BV1hh711m7nN', '年度最受期待游戏TOP10', '游戏区', 1002, '游戏达人', 0.845000, 0.7800, 'ALS_COLLABORATIVE', 1, '游戏区热门内容，受众重合度90%');

-- hybrid_opinion_recommend: 混合推荐
INSERT INTO hybrid_opinion_recommend (rec_date, up_id, video_id, video_title, video_partition, rec_score, als_similarity, dpm_boost, partition_relevance, risk_warning, rec_rank) VALUES
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1001, 'BV1dd377i3jJ', 'AI时代：程序员的未来在哪里', '科技区', 0.8750, 0.892500, 0.7500, 1.0000, NULL, 1),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1001, 'BV1ee488j4kK', 'ChatGPT vs 文心一言：实测对比', '科技区', 0.8120, 0.823000, 0.6800, 1.0000, NULL, 2),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1001, 'BV1ff599k5lL', '大模型开源生态全景解读', '知识区', 0.7230, 0.751200, 0.5200, 0.5000, '跨分区推荐，可能受众偏差', 3),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1002, 'BV1hh711m7nN', '年度最受期待游戏TOP10', '游戏区', 0.8900, 0.845000, 0.8200, 1.0000, NULL, 1),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 1002, 'BV1ii822n8oO', '独立游戏推荐：隐藏的宝藏', '游戏区', 0.7650, 0.780000, 0.5500, 1.0000, NULL, 2);

-- user_activity_profile: 用户画像
INSERT INTO user_activity_profile (stat_date, sender_uid_hash, total_danmaku, active_videos, active_partitions, sentiment_preference, positive_ratio, negative_ratio, aggressive_ratio, peak_active_hour, avg_danmaku_length, top_keywords, user_tag, is_suspected_water_army) VALUES
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'a1b2c3d4e5f6', 150, 8, '["科技区","知识区","游戏区"]', 'POSITIVE_BIAS', 0.7500, 0.1000, 0.0200, 20, 18.50, '["支持","点赞","讲得好"]', 'ACTIVE_FAN', 0),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'b2c3d4e5f6a1', 3, 2, '["生活区"]', 'NEUTRAL_BIAS', 0.5000, 0.1500, 0.0500, 12, 8.00, '["哈哈","可以"]', 'PASSIVE_VIEWER', 0),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'c3d4e5f6a1b2', 80, 5, '["科技区"]', 'NEGATIVE_BIAS', 0.1500, 0.6500, 0.1000, 22, 12.00, '["垃圾","骗子","退钱"]', 'CRITIC', 0),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'd4e5f6a1b2c3', 250, 1, '["动漫区"]', 'NEGATIVE_BIAS', 0.1000, 0.3000, 0.3500, 23, 6.50, '["垃圾","烂番"]', 'TROLL', 0),
(DATE_SUB(CURDATE(), INTERVAL 1 DAY), 'e5f6a1b2c3d4', 120, 1, '["动漫区"]', 'POSITIVE_BIAS', 0.8000, 0.0800, 0.0100, 21, 5.20, '["神作","神作","神作"]', 'ACTIVE_FAN', 1);
