-- ============================================================
-- B站弹幕情感分析平台 - 实时监控模块建表脚本
-- 对应 BRD 4.1.6 节
-- MySQL 8.0+
-- ============================================================

CREATE DATABASE IF NOT EXISTS bilibili_opinion
  DEFAULT CHARSET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE bilibili_opinion;

-- ============================================================
-- 1. 实时弹幕发送速率统计表 (DPM)
-- ============================================================
CREATE TABLE IF NOT EXISTS rt_dpm_stats (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id        VARCHAR(32)     NOT NULL COMMENT 'B站视频ID',
    video_title     VARCHAR(256)    NOT NULL COMMENT '视频标题',
    video_partition VARCHAR(64)     NOT NULL COMMENT '视频分区',
    up_id           BIGINT          NOT NULL COMMENT 'UP主ID',
    up_name         VARCHAR(64)     NOT NULL COMMENT 'UP主昵称',
    dpm             INT             NOT NULL COMMENT '每分钟弹幕数',
    unique_senders  INT             NOT NULL DEFAULT 0 COMMENT '去重发送者数',
    avg_video_time  DECIMAL(8,2)    NOT NULL DEFAULT 0.00 COMMENT '窗口内平均video_time',
    window_start    DATETIME(3)     NOT NULL COMMENT '窗口起始',
    window_end      DATETIME(3)     NOT NULL COMMENT '窗口结束',
    created_at      DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_partition_window (video_partition, window_end),
    INDEX idx_dpm (dpm DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='实时弹幕发送速率统计表 - Spark Streaming 每2秒更新';

-- ============================================================
-- 2. 实时情感极性分布统计表
-- ============================================================
CREATE TABLE IF NOT EXISTS rt_sentiment_dist (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id            VARCHAR(32)     NOT NULL,
    video_title         VARCHAR(256)    NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    total_danmaku       INT             NOT NULL DEFAULT 0,
    positive_count      INT             NOT NULL DEFAULT 0,
    neutral_count       INT             NOT NULL DEFAULT 0,
    negative_count      INT             NOT NULL DEFAULT 0,
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    neutral_ratio       DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    sentiment_index     DECIMAL(6,2)    NOT NULL DEFAULT 50.00 COMMENT '综合情感指数0-100',
    aggressive_count    INT             NOT NULL DEFAULT 0,
    aggressive_ratio    DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    video_time_start    DECIMAL(8,2)    NULL,
    video_time_end      DECIMAL(8,2)    NULL,
    window_start        DATETIME(3)     NOT NULL,
    window_end          DATETIME(3)     NOT NULL,
    window_type         VARCHAR(16)     NOT NULL COMMENT '10s/30s/5min/1hour',
    created_at          DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_up_window (up_id, window_end),
    INDEX idx_negative_ratio (negative_ratio DESC),
    INDEX idx_sentiment_index (sentiment_index)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='实时情感极性分布统计表 - Spark Streaming 每5秒更新';

-- ============================================================
-- 3. 实时高频词统计表 (词云数据源)
-- ============================================================
CREATE TABLE IF NOT EXISTS rt_hotwords (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id        VARCHAR(32)     NOT NULL COMMENT '视频ID (ALL=全平台)',
    video_partition VARCHAR(64)     NOT NULL DEFAULT 'ALL',
    keyword         VARCHAR(64)     NOT NULL,
    frequency       INT             NOT NULL DEFAULT 0,
    sentiment_avg   DECIMAL(5,4)    NOT NULL DEFAULT 0.5000 COMMENT '含该词弹幕的平均正向概率',
    is_negative_trend TINYINT(1)    NOT NULL DEFAULT 0,
    window_start    DATETIME(3)     NOT NULL,
    window_end      DATETIME(3)     NOT NULL,
    created_at      DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_keyword_freq (keyword, frequency DESC),
    INDEX idx_partition_window (video_partition, window_end)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='实时高频词统计表 - Spark Streaming 每2秒更新';

-- ============================================================
-- 4. 舆情异常报警事件表
-- ============================================================
CREATE TABLE IF NOT EXISTS rt_alarm_events (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    alarm_id            VARCHAR(64)     NOT NULL UNIQUE,
    alarm_type          VARCHAR(32)     NOT NULL COMMENT 'SENTIMENT_CRASH/DPM_SPIKE/AGGRESSIVE_SURGE/SENSITIVE_CLUSTER/WATER_ARMY',
    video_id            VARCHAR(32)     NOT NULL,
    video_title         VARCHAR(256)    NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    severity            VARCHAR(16)     NOT NULL COMMENT 'CRITICAL/HIGH/MEDIUM/LOW',
    alarm_time          DATETIME(3)     NOT NULL,
    trigger_condition   VARCHAR(256)    NOT NULL,
    trigger_value_json  TEXT            NOT NULL,
    video_time_start    DECIMAL(8,2)    NULL,
    video_time_end      DECIMAL(8,2)    NULL,
    sample_danmaku_json TEXT            NULL,
    top_keywords_json   TEXT            NULL,
    estimated_audience  INT             NULL,
    is_notified         TINYINT(1)      NOT NULL DEFAULT 0,
    is_handled          TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '0=未处理 1=处理中 2=已处理',
    handled_by          VARCHAR(64)     NULL,
    handled_at          DATETIME(3)     NULL,
    handle_note         TEXT            NULL,
    created_at          DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video (video_id),
    INDEX idx_up (up_id),
    INDEX idx_severity_time (severity, alarm_time),
    INDEX idx_handled (is_handled, alarm_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='舆情异常报警事件表 - Spark Streaming 实时写入';

-- ============================================================
-- 5. UP主实时粉丝情感满意度指数表
-- ============================================================
CREATE TABLE IF NOT EXISTS rt_up_sentiment_index (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    video_count         INT             NOT NULL DEFAULT 1,
    total_danmaku       INT             NOT NULL DEFAULT 0,
    satisfaction_score  DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '粉丝满意度指数0-100',
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.5000,
    negative_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio    DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    trend_direction     VARCHAR(8)      NOT NULL DEFAULT 'STABLE' COMMENT 'RISING/FALLING/STABLE',
    window_start        DATETIME(3)     NOT NULL,
    window_end          DATETIME(3)     NOT NULL,
    created_at          DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_up_window (up_id, window_end),
    INDEX idx_satisfaction (satisfaction_score DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='UP主实时粉丝情感满意度指数表 - Spark Streaming 每30秒更新';

-- ============================================================
-- 6. 实时水军/刷屏嫌疑检测表
-- ============================================================
CREATE TABLE IF NOT EXISTS rt_water_army_suspect (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id            VARCHAR(32)     NOT NULL,
    video_title         VARCHAR(256)    NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    total_danmaku       INT             NOT NULL,
    unique_text_count   INT             NOT NULL,
    duplicate_ratio     DECIMAL(5,4)    NOT NULL COMMENT '文本重复率',
    unique_sender_count INT             NOT NULL,
    sender_dedup_ratio  DECIMAL(5,4)    NOT NULL COMMENT '发送者去重率',
    suspect_level       VARCHAR(16)     NOT NULL COMMENT 'HIGH/MEDIUM/LOW/NONE',
    suspect_reason      VARCHAR(256)    NULL,
    window_start        DATETIME(3)     NOT NULL,
    window_end          DATETIME(3)     NOT NULL,
    created_at          DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_video_window (video_id, window_end),
    INDEX idx_suspect_level (suspect_level, window_end)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='实时水军/刷屏嫌疑检测表 - Spark Streaming 每10秒更新';
