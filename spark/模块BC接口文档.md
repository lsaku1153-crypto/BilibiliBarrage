# 模块BC接口文档

## 模块4.2（Spark离线分析）对接下游模块4.3/4.4的完整接口规范

---

## 1. 文档概述

### 1.1 文档信息

| 属性 | 内容 |
|---|---|
| **文档名称** | 模块BC接口文档 — 模块4.2（Spark离线分析）→ 下游模块4.3/4.4 接口规范 |
| **文档版本** | V1.0 |
| **创建日期** | 2026-05-31 |
| **前置文档** | B站弹幕情感分析与舆情监控平台_BRD_V1.0.md、模块AB接口文档.md |
| **适用范围** | 模块4.3（Flask API后端）、模块4.4（Vue前端大屏）的全体开发人员 |

### 1.2 文档目的

本文档定义**模块4.2（Spark离线分析与推荐引擎）**已产出的全部离线数据资产，以及下游模块4.3/4.4需要消费的接口规范和数据契约。

阅读本文档后，模块4.3/4.4的开发人员无需深入阅读模块4.2的Spark源码即可完成对接。

### 1.3 BRD模块编号对照

| BRD编号 | BRD章节 | 项目/模块 | 状态 | 本文档角色 |
|---|---|---|---|---|
| **4.1** | 数据采集与实时分析模块 | `collector`（成员A） | **已完成** | 上游数据源 |
| **4.2** | 离线分析与关联推荐模块 | `spark`（成员B） | **已完成** | 接口**提供方** |
| **4.3** | 后端管理与API模块 | `backend`（成员C） | 待开发 | 接口**消费方** #1 |
| **4.4** | 前端展示与舆情大屏模块 | `frontend`（成员D） | 待开发 | 接口**消费方** #2 |

---

## 2. 系统整体架构与模块间数据流

### 2.1 四模块全链路数据流

```
                       模块4.1 (collector) — 成员A已完成
═══════════════════════════════════════════════════════════════
  Kafka: bilibili.danmaku.raw → NLP处理 → MySQL rt_* 实时表
  
  实时表资产:
    ├── rt_dpm_stats          (DPM实时统计)
    ├── rt_sentiment_dist     (情感分布, window_type=10s/30s/5min)
    ├── rt_hotwords           (高频词Top20)
    ├── rt_up_sentiment_index (UP主满意度)
    └── rt_alarm_events       (异常报警)

═══════════════════════════════════════════════════════════════
                       模块4.2 (Spark离线) — 成员B已完成
═══════════════════════════════════════════════════════════════
  
  T+1 离线任务调度 (每日凌晨 03:00 → 06:30)
  
  03:00 ──→ OpinionTrendTask      ──→ MySQL: opinion_trend_history
  03:30 ──→ UpHealthTask          ──→ MySQL: up_health_daily
  04:00 ──→ WordcloudTask         ──→ MySQL: wordcloud_daily
  04:30 ──→ EngagementLinkTask    ──→ MySQL: danmaku_engagement_link
  05:00 ──→ ChurnRiskTask         ──→ MySQL: up_churn_risk
  05:30 ──→ PartitionRankingTask  ──→ MySQL: partition_ranking_daily
  06:00 ──→ AlsRecommendationTask ──→ MySQL: offline_opinion_recommendation
  06:15 ──→ HybridRecommendTask   ──→ MySQL: hybrid_opinion_recommend
  06:30 ──→ UserProfileTask       ──→ MySQL: user_activity_profile

═══════════════════════════════════════════════════════════════
         │                      │
         ▼                      ▼
    模块4.3                 模块4.4
  (Flask API)            (Vue 前端)
```

### 2.2 模块间接口类型总览

| 接口方向 | 类型 | 传递方式 | 包含内容 |
|---|---|---|---|
| **4.1 → 4.2** | 历史数据读取 | MySQL rt_* 表 + Kafka nlp_result Topic | 离线任务数据源 |
| **4.2 → 4.3** | 离线数据读取 | MySQL offline_* 表 | REST API查询的离线数据源 |
| **4.3 → 4.4** | HTTP API | RESTful JSON | 前端所有数据请求 |

### 2.3 数据库与Topic命名空间

| 基础设施 | 地址/名称 | 配置覆盖方式 |
|---|---|---|
| **Kafka集群** | `node1:9092` | 环境变量 `KAFKA_BOOTSTRAP_SERVERS` |
| **MySQL数据库** | `node1:3306 / bilibili_opinion` | 环境变量 `MYSQL_HOST` / `MYSQL_PORT` / `MYSQL_DATABASE` |
| **MySQL字符集** | `utf8mb4` / `utf8mb4_unicode_ci` | — |
| **时间约定** | 所有时间字段统一UTC存储，ISO 8601传输 | — |

---

## 3. 模块4.2（Spark离线）数据资产总览

### 3.1 离线结果表清单

| 表名 | 任务时间 | 数据来源 | 用途 | 下游消费者 |
|---|---|---|---|---|
| `opinion_trend_history` | 03:00 | rt_sentiment_dist + rt_dpm_stats | 多视频历史情感走势 | API: 趋势对比/拐点识别 |
| `up_health_daily` | 03:30 | rt_up_sentiment_index + rt_dpm_stats | UP主健康度日报 | API: UP主健康度查询 |
| `wordcloud_daily` | 04:00 | rt_hotwords | 词云日聚合+TF-IDF | API: 词云展示 |
| `danmaku_engagement_link` | 04:30 | rt_sentiment_dist + 视频元数据 | 弹幕评论联动分析 | API: 联动异常检测 |
| `up_churn_risk` | 05:00 | up_health_daily (前置依赖) | 流失高危UP主预警 | API: 运营预警列表 |
| `partition_ranking_daily` | 05:30 | opinion_trend_history (前置依赖) | 分区舆情排行榜 | API: 分区健康度排行 |
| `offline_opinion_recommendation` | 06:00 | opinion_trend_history (前置依赖) | ALS相似舆情推荐 | HybridRecommendTask |
| `hybrid_opinion_recommend` | 06:15 | offline_opinion_recommendation + rt_dpm_stats | 混合推荐结果 | API: 推荐视频列表 |
| `user_activity_profile` | 06:30 | Kafka nlp_result / rt_sentiment_dist | 用户活跃度画像 | API: 用户画像查询 |

### 3.2 任务依赖关系图

```
rt_sentiment_dist ──┬──→ opinion_trend_history ──┬──→ partition_ranking_daily
                    │                            ├──→ offline_opinion_recommendation
                    │                            │         └──→ hybrid_opinion_recommend
                    │                            └──→ (trend_7d/30d 跨日计算)
                    ├──→ danmaku_engagement_link
                    └──→ user_activity_profile (fallback)

rt_dpm_stats ───────┬──→ opinion_trend_history
                    ├──→ up_health_daily
                    ├──→ danmaku_engagement_link
                    └──→ hybrid_opinion_recommend

rt_up_sentiment_index ──→ up_health_daily ──→ up_churn_risk

rt_hotwords ────────────→ wordcloud_daily

Kafka nlp_result ───────→ user_activity_profile (primary)
```

---

## 4. 离线结果表详细规范

### 4.1 表O1: opinion_trend_history — 多视频历史情感走势对比

| 属性 | 值 |
|---|---|
| **数据来源** | rt_sentiment_dist (window_type='30s') + rt_dpm_stats |
| **写入周期** | T+1 凌晨 03:00 |
| **用途** | API: `GET /api/v1/opinion/offline/trend-history` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | 统计日期 |
| `video_id` | VARCHAR(32) NOT NULL | B站视频ID |
| `video_title` | VARCHAR(256) NOT NULL | 视频标题 |
| `video_partition` | VARCHAR(64) NOT NULL | 视频分区 |
| `up_id` | BIGINT NOT NULL | UP主ID |
| `up_name` | VARCHAR(64) NOT NULL | UP主昵称 |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | 当日总弹幕量 |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | 正向比例 |
| `neutral_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | 中性比例 |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | 负向比例 |
| `sentiment_index` | DECIMAL(6,2) NOT NULL DEFAULT 50.00 | 综合情感指数 |
| `dpm_daily_avg` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | 日平均DPM |
| `dpm_peak` | INT NOT NULL DEFAULT 0 | 日DPM峰值 |
| `trend_7d` | DECIMAL(5,2) NULL | 7日情感趋势变化值 |
| `trend_30d` | DECIMAL(5,2) NULL | 30日情感趋势变化值 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_video (stat_date, video_id)`
**索引**: `idx_up_date (up_id, stat_date)`, `idx_partition_date (video_partition, stat_date)`

**SparkSQL聚合逻辑要点**:
```sql
-- 从 rt_sentiment_dist 按日聚合 (仅取 window_type='30s')
INSERT INTO opinion_trend_history (stat_date, video_id, ...)
SELECT DATE(window_start) AS stat_date,
       video_id, MAX(video_title), MAX(video_partition),
       MAX(up_id), MAX(up_name),
       SUM(total_danmaku), AVG(positive_ratio), AVG(neutral_ratio), AVG(negative_ratio),
       AVG(sentiment_index), AVG(aggressive_ratio),
       AVG(dpm) AS dpm_daily_avg, MAX(dpm) AS dpm_peak
FROM rt_sentiment_dist
WHERE window_type = '30s'
  AND DATE(window_start) = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
GROUP BY DATE(window_start), video_id;
```

---

### 4.2 表O2: up_health_daily — UP主粉丝情感健康度日报

| 属性 | 值 |
|---|---|
| **数据来源** | rt_up_sentiment_index（按stat_date聚合）+ rt_dpm_stats |
| **写入周期** | T+1 凌晨 03:30 |
| **用途** | API: `GET /api/v1/opinion/offline/up-health` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `total_videos` | INT NOT NULL DEFAULT 0 | 当日活跃视频数 |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | |
| `avg_satisfaction` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 日均满意度 |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `neutral_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | 攻击性弹幕比例 |
| `dpm_daily_avg` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | |
| `health_score` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 综合健康度(0-100) |
| `health_level` | VARCHAR(16) NOT NULL DEFAULT 'NORMAL' | HEALTHY/NORMAL/RISK/CRITICAL |
| `satisfaction_7d` | DECIMAL(5,2) NULL | 7日满意度均值 |
| `satisfaction_30d` | DECIMAL(5,2) NULL | 30日满意度均值 |
| `trend_7d_pct` | DECIMAL(6,2) NULL | 7日趋势变化百分比 |
| `trend_30d_pct` | DECIMAL(6,2) NULL | 30日趋势变化百分比 |
| `churn_risk_flag` | TINYINT(1) NOT NULL DEFAULT 0 | 流失高危标记 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_up (stat_date, up_id)`
**索引**: `idx_health (health_level, stat_date)`, `idx_churn (churn_risk_flag, stat_date)`

**健康度评分公式**:
```
health_score = avg_satisfaction × 0.4 + (1 - negative_ratio) × 30 + (1 - aggressive_ratio) × 20 + dpm_bonus

dpm_bonus = IF(dpm_daily_avg > 1000, 10, dpm_daily_avg / 100)
```

---

### 4.3 表O3: wordcloud_daily — 视频弹幕高频词云日聚合

| 属性 | 值 |
|---|---|
| **数据来源** | rt_hotwords |
| **写入周期** | T+1 凌晨 04:00 |
| **用途** | API: `GET /api/v1/opinion/offline/wordcloud` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `target_type` | VARCHAR(16) NOT NULL | VIDEO / PARTITION / GLOBAL |
| `target_id` | VARCHAR(32) NOT NULL | video_id 或 partition_name 或 GLOBAL |
| `target_name` | VARCHAR(256) NULL | 视频标题或分区名 |
| `keyword` | VARCHAR(64) NOT NULL | |
| `frequency` | INT NOT NULL DEFAULT 0 | 当日出现频次 |
| `tfidf_score` | DECIMAL(10,4) NOT NULL DEFAULT 0.0000 | TF-IDF权重值 |
| `sentiment_label` | VARCHAR(16) NULL | POSITIVE/NEUTRAL/NEGATIVE |
| `first_appear_hour` | TINYINT NULL | 首次出现小时(0-23) |
| `peak_hour` | TINYINT NULL | 峰值出现小时(0-23) |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**索引**: `idx_date_type (stat_date, target_type)`, `idx_keyword (keyword)`, `idx_type_target (target_type, target_id, stat_date)`

**TF-IDF计算逻辑**:
```
tf = frequency (词在目标中的出现次数)
idf = log( (total_docs + 1) / (doc_count + 1) ) + 1
tfidf_score = tf × idf
```

---

### 4.4 表O4: danmaku_engagement_link — 弹幕评论联动关联性分析

| 属性 | 值 |
|---|---|
| **数据来源** | rt_sentiment_dist (window_type='30s') + 视频元数据 |
| **写入周期** | T+1 凌晨 04:30 |
| **用途** | API: `GET /api/v1/opinion/offline/engagement-link` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `video_id` | VARCHAR(32) NOT NULL | |
| `video_title` | VARCHAR(256) NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `danmaku_count` | INT NOT NULL DEFAULT 0 | |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `sentiment_index` | DECIMAL(6,2) NOT NULL DEFAULT 50.00 | |
| `like_count` | INT NOT NULL DEFAULT 0 | 点赞数 |
| `coin_count` | INT NOT NULL DEFAULT 0 | 投币数 |
| `collect_count` | INT NOT NULL DEFAULT 0 | 收藏数 |
| `share_count` | INT NOT NULL DEFAULT 0 | 分享数 |
| `view_count` | INT NOT NULL DEFAULT 0 | 播放量 |
| `like_per_danmaku` | DECIMAL(8,4) NULL | 每弹幕点赞比 |
| `coin_per_danmaku` | DECIMAL(8,4) NULL | 每弹幕投币比 |
| `engagement_anomaly` | TINYINT(1) NOT NULL DEFAULT 0 | 联动异常标记 |
| `anomaly_reason` | VARCHAR(256) NULL | 异常原因描述 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_video (stat_date, video_id)`
**索引**: `idx_anomaly (engagement_anomaly, stat_date)`, `idx_partition (video_partition, stat_date)`

**异常检测规则**:
```
IF positive_ratio > 0.60 AND like_per_danmaku < 0.10 → anomaly = 1
IF positive_ratio > 0.60 AND coin_per_danmaku < 0.01 → anomaly = 1
```

---

### 4.5 表O5: up_churn_risk — 流失高危UP主预警

| 属性 | 值 |
|---|---|
| **数据来源** | up_health_daily (本任务前置依赖) |
| **写入周期** | T+1 凌晨 05:00 |
| **用途** | API: `GET /api/v1/opinion/offline/churn-risk` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `current_health` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 当前健康度 |
| `health_7d_ago` | DECIMAL(5,2) NULL | 7日前健康度 |
| `health_drop_pct` | DECIMAL(6,2) NOT NULL DEFAULT 0.00 | 健康度下降百分比 |
| `current_dpm_avg` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | 当前日均DPM |
| `dpm_7d_ago` | DECIMAL(10,2) NULL | 7日前日均DPM |
| `dpm_drop_pct` | DECIMAL(6,2) NOT NULL DEFAULT 0.00 | DPM下降百分比 |
| `negative_ratio_now` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio_now` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `risk_level` | VARCHAR(16) NOT NULL DEFAULT 'NONE' | CRITICAL/HIGH/MEDIUM/LOW/NONE |
| `risk_factors` | VARCHAR(512) NULL | 风险因素描述（JSON数组） |
| `recommended_action` | VARCHAR(512) NULL | 建议干预措施 |
| `is_notified` | TINYINT(1) NOT NULL DEFAULT 0 | 是否已通知运营 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**索引**: `idx_date_risk (stat_date, risk_level)`, `idx_up (up_id, stat_date)`, `idx_notified (is_notified, stat_date)`

**风险等级判定规则**:
```
CRITICAL: health_drop >= 30% AND dpm_drop >= 50%
HIGH:     health_drop >= 20% AND dpm_drop >= 30%
MEDIUM:   health_drop >= 15% OR dpm_drop >= 30%
LOW:      health_drop >= 10% OR dpm_drop >= 20%
NONE:     其他情况
```

---

### 4.6 表O6: partition_ranking_daily — 分区舆情排行榜

| 属性 | 值 |
|---|---|
| **数据来源** | opinion_trend_history (前置依赖) |
| **写入周期** | T+1 凌晨 05:30 |
| **用途** | API: `GET /api/v1/opinion/offline/partition-ranking` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `active_video_count` | INT NOT NULL DEFAULT 0 | 活跃视频数 |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | |
| `avg_dpm` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | 平均DPM |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `health_score` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 综合健康度评分 |
| `health_rank` | INT NOT NULL | 全平台排名 |
| `quality_score` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 弹幕质量评分 |
| `dpm_growth_pct` | DECIMAL(6,2) NULL | DPM较前日增长率 |
| `top_keywords` | VARCHAR(1024) NULL | 分区Top热词JSON |
| `health_trend` | VARCHAR(16) NOT NULL DEFAULT 'STABLE' | RISING/FALLING/STABLE |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_partition (stat_date, video_partition)`
**索引**: `idx_rank (health_rank)`

**健康度加权公式**:
```
health_score = avg_satisfaction × 0.4 + dpm_growth_normalized × 0.3 + quality_score × 0.3

dpm_growth_normalized = CLAMP(dpm_growth_pct, -100, 100)
quality_score = positive_ratio × 50 + (1 - negative_ratio) × 30 + avg_satisfaction × 0.2
```

---

### 4.7 表O7: offline_opinion_recommendation — ALS离线舆情相似视频推荐

| 属性 | 值 |
|---|---|
| **数据来源** | opinion_trend_history + ALS协同过滤 + 余弦相似度 |
| **写入周期** | T+1 凌晨 06:00 |
| **用途** | HybridRecommendTask输入 / API: `GET /api/v1/opinion/recommend/similar-opinion` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `seed_video_id` | VARCHAR(32) NOT NULL | 源视频ID |
| `seed_video_title` | VARCHAR(256) NOT NULL | |
| `rec_video_id` | VARCHAR(32) NOT NULL | 推荐视频ID |
| `rec_video_title` | VARCHAR(256) NOT NULL | |
| `rec_video_partition` | VARCHAR(64) NOT NULL | |
| `rec_up_id` | BIGINT NOT NULL | 推荐视频UP主ID |
| `rec_up_name` | VARCHAR(64) NOT NULL | |
| `similarity_score` | DECIMAL(8,6) NOT NULL DEFAULT 0.000000 | 舆情走势余弦相似度 |
| `sentiment_correlation` | DECIMAL(6,4) NULL | 情感相关系数 |
| `rec_type` | VARCHAR(32) NOT NULL | ALS_COLLABORATIVE / SENTIMENT_SIMILAR |
| `rec_rank` | INT NOT NULL | 推荐排名 |
| `rec_reason` | VARCHAR(256) NULL | 推荐理由 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**索引**: `idx_seed (seed_video_id, stat_date)`, `idx_rec (rec_video_id, stat_date)`, `idx_type_rank (rec_type, rec_rank)`

**算法参数**:
```
ALS: rank=50, iterations=20, lambda=0.01
Top-N: 每个视频生成Top 50相似视频
```

---

### 4.8 表O8: hybrid_opinion_recommend — 混合推荐最终结果

| 属性 | 值 |
|---|---|
| **数据来源** | offline_opinion_recommendation + rt_dpm_stats |
| **写入周期** | T+1 凌晨 06:15 |
| **用途** | API: `GET /api/v1/opinion/recommend/hybrid` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `rec_date` | DATE NOT NULL | |
| `up_id` | BIGINT NOT NULL | 推荐视频UP主ID |
| `video_id` | VARCHAR(32) NOT NULL | 推荐视频ID |
| `video_title` | VARCHAR(256) NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `rec_score` | DECIMAL(8,4) NOT NULL DEFAULT 0.0000 | 混合推荐综合评分 |
| `als_similarity` | DECIMAL(8,6) NULL | ALS相似度权重 |
| `dpm_boost` | DECIMAL(8,4) NULL | 实时热度增强权重 |
| `partition_relevance` | DECIMAL(8,4) NULL | 分区相关性权重 |
| `risk_warning` | VARCHAR(64) NULL | 风险警示标签 |
| `rec_rank` | INT NOT NULL | 最终排名 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_up_video (rec_date, up_id, video_id)`
**索引**: `idx_up_date (up_id, rec_date)`, `idx_rank (rec_date, rec_rank)`

**混合评分公式**:
```
rec_score = α × als_similarity + β × dpm_boost + γ × partition_relevance

默认权重: α=0.5, β=0.3, γ=0.2
dpm_boost = dpm_peak / dpm_max (归一化到0-1)
partition_relevance = 1.0 (同分区) / 0.5 (不同分区)

MMR多样性打散:
mmr_score = rec_score × 0.5 - partition_count × 0.5
```

---

### 4.9 表O9: user_activity_profile — 用户活跃度特征画像

| 属性 | 值 |
|---|---|
| **数据来源** | Kafka bilibili.danmaku.nlp_result (primary) / rt_sentiment_dist (fallback) |
| **写入周期** | T+1 凌晨 06:30 |
| **用途** | API: `GET /api/v1/opinion/offline/user-profile` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `sender_uid_hash` | VARCHAR(64) NOT NULL | 发送者UID哈希（匿名化） |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | 当日总弹幕量 |
| `active_videos` | INT NOT NULL DEFAULT 0 | 参与视频数 |
| `active_partitions` | VARCHAR(512) NULL | 活跃分区分布JSON |
| `sentiment_preference` | VARCHAR(32) NULL | POSITIVE_BIAS/NEUTRAL_BIAS/NEGATIVE_BIAS |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | 攻击性弹幕占比 |
| `peak_active_hour` | TINYINT NULL | 活跃高峰时段(0-23) |
| `avg_danmaku_length` | DECIMAL(5,2) NULL | 平均弹幕长度 |
| `top_keywords` | VARCHAR(1024) NULL | 常用关键词JSON |
| `user_tag` | VARCHAR(64) NULL | PASSIVE_VIEWER/ACTIVE_FAN/CRITIC/TROLL/UNKNOWN |
| `is_suspected_water_army` | TINYINT(1) NOT NULL DEFAULT 0 | 是否疑似水军 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_user (stat_date, sender_uid_hash)`
**索引**: `idx_tag (user_tag, stat_date)`, `idx_suspect (is_suspected_water_army, stat_date)`

**用户标签判定规则**:
```
PASSIVE_VIEWER: total_danmaku <= 5
TROLL:          aggressive_ratio > 0.3
CRITIC:         negative_ratio > 0.5 AND total_danmaku > 20
ACTIVE_FAN:     total_danmaku > 50
UNKNOWN:        其他情况

水军嫌疑判定:
total_danmaku > 100 AND active_videos == 1 AND avg_danmaku_length < 10
```

---

## 5. 模块4.2 → 模块4.3 接口规范

### 5.1 数据读取方式

模块4.3（Flask后端）通过以下方式读取模块4.2产出的离线数据：

| 方式 | 说明 | 使用场景 |
|---|---|---|
| **MySQL直连** | 使用PyMySQL/SQLAlchemy连接MySQL查询 | 所有离线报表API |
| **Spark JDBC** | 通过Spark SQL读取MySQL表 | 复杂聚合分析（可选） |

### 5.2 推荐API数据查询示例

#### 5.2.1 混合推荐查询

```sql
-- 查询某UP主的混合推荐Top10
SELECT video_id, video_title, video_partition, rec_score, 
       als_similarity, dpm_boost, partition_relevance, risk_warning
FROM hybrid_opinion_recommend
WHERE up_id = %s AND rec_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
ORDER BY rec_rank ASC
LIMIT 10;
```

#### 5.2.2 舆情相似视频查询

```sql
-- 查询某视频的相似舆情视频
SELECT rec_video_id, rec_video_title, rec_video_partition, 
       rec_up_name, similarity_score, rec_reason
FROM offline_opinion_recommendation
WHERE seed_video_id = %s 
  AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
  AND rec_type = 'ALS_COLLABORATIVE'
ORDER BY rec_rank ASC
LIMIT 10;
```

#### 5.2.3 分区排行榜查询

```sql
-- 查询昨日分区健康度排行Top10
SELECT video_partition, active_video_count, total_danmaku, 
       health_score, health_rank, health_trend, dpm_growth_pct
FROM partition_ranking_daily
WHERE stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
ORDER BY health_rank ASC
LIMIT 10;
```

#### 5.2.4 UP主健康度查询

```sql
-- 查询某UP主最近7天健康度趋势
SELECT stat_date, health_score, health_level, avg_satisfaction,
       positive_ratio, negative_ratio, aggressive_ratio, dpm_daily_avg
FROM up_health_daily
WHERE up_id = %s
ORDER BY stat_date DESC
LIMIT 7;
```

#### 5.2.5 流失风险预警查询

```sql
-- 查询今日高危UP主列表
SELECT up_id, up_name, risk_level, health_drop_pct, dpm_drop_pct,
       risk_factors, recommended_action
FROM up_churn_risk
WHERE stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
  AND risk_level IN ('CRITICAL', 'HIGH')
ORDER BY health_drop_pct DESC;
```

#### 5.2.6 词云数据查询

```sql
-- 查询某视频的词云Top50
SELECT keyword, frequency, tfidf_score, sentiment_label
FROM wordcloud_daily
WHERE target_type = 'VIDEO' 
  AND target_id = %s
  AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
ORDER BY tfidf_score DESC
LIMIT 50;
```

#### 5.2.7 用户画像查询

```sql
-- 查询某用户的活跃度画像
SELECT total_danmaku, active_videos, sentiment_preference,
       user_tag, peak_active_hour, avg_danmaku_length,
       active_partitions, top_keywords
FROM user_activity_profile
WHERE sender_uid_hash = %s
  AND stat_date = DATE_SUB(CURDATE(), INTERVAL 1 DAY);
```

---

## 6. 模块4.2 → 模块4.4 前端数据契约

### 6.1 前端直接消费的数据格式

模块4.4（Vue前端）通过模块4.3的REST API间接消费模块4.2的数据。以下是关键API返回的JSON格式约定：

#### 6.1.1 情感走势对比数据

```json
{
  "code": 200,
  "data": {
    "stat_date": "2026-05-30",
    "videos": [
      {
        "video_id": "BV1xx411c7mD",
        "video_title": "某视频标题",
        "positive_ratio": 0.7234,
        "negative_ratio": 0.1234,
        "sentiment_index": 78.50,
        "dpm_daily_avg": 1250.50,
        "trend_7d": 5.20,
        "trend_30d": -2.10
      }
    ]
  }
}
```

#### 6.1.2 分区排行榜数据

```json
{
  "code": 200,
  "data": {
    "ranking": [
      {
        "rank": 1,
        "video_partition": "动画",
        "health_score": 85.60,
        "health_trend": "RISING",
        "active_video_count": 1250,
        "total_danmaku": 5200000,
        "dpm_growth_pct": 15.20
      }
    ]
  }
}
```

#### 6.1.3 混合推荐数据

```json
{
  "code": 200,
  "data": {
    "recommendations": [
      {
        "rec_rank": 1,
        "video_id": "BV1yy411c7nE",
        "video_title": "推荐视频标题",
        "video_partition": "游戏",
        "rec_score": 0.8750,
        "als_similarity": 0.920000,
        "dpm_boost": 0.7500,
        "partition_relevance": 0.5000,
        "risk_warning": null
      }
    ]
  }
}
```

---

## 7. 技术实现细节

### 7.1 Spark任务调度

```scala
// BilibiliOfflineScheduler.scala
val tasks = Seq(
  ("03:00", new OpinionTrendTask(spark, statDate)),      // 情感走势
  ("03:30", new UpHealthTask(spark, statDate)),          // UP健康度
  ("04:00", new WordcloudTask(spark, statDate)),         // 词云
  ("04:30", new EngagementLinkTask(spark, statDate)),    // 联动分析
  ("05:00", new ChurnRiskTask(spark, statDate)),         // 流失预警
  ("05:30", new PartitionRankingTask(spark, statDate)),  // 分区排行
  ("06:00", new AlsRecommendationTask(spark, statDate)), // ALS推荐
  ("06:15", new HybridRecommendTask(spark, statDate)),   // 混合推荐
  ("06:30", new UserProfileTask(spark, statDate))        // 用户画像
)
```

### 7.2 关键配置参数

```scala
// OfflineConfig.scala
object OfflineConfig {
  val SparkAppName = "BilibiliOpinionOffline"
  val SparkMaster = "local[*]"  // 生产环境改为 yarn
  val BootstrapServers = "node1:9092"
  val NlpResultTopic = "bilibili.danmaku.nlp_result"
  
  // 健康度阈值
  val HealthHealthyThreshold = 75.0
  val HealthNormalThreshold = 50.0
  val HealthRiskThreshold = 30.0
  
  // 流失预警阈值
  val ChurnHealthDropPct = 15.0
  val ChurnDpmDropPct = 30.0
  
  // 分区健康度权重
  val PartitionWeightSatisfaction = 0.4
  val PartitionWeightDpmGrowth = 0.3
  val PartitionWeightQuality = 0.3
  
  // ALS参数
  val AlsRank = 50
  val AlsIterations = 20
  val AlsLambda = 0.01
  val AlsTopN = 50
  
  // 混合推荐权重
  val AlsAlpha = 0.5
  val AlsBeta = 0.3
  val AlsGamma = 0.2
  val HybridTopN = 20
  
  // 用户画像阈值
  val UserAggressiveThreshold = 0.3
  val UserWaterArmyDpmThreshold = 100
}
```

### 7.3 Kafka Schema (NLP结果Topic)

```json
{
  "sender_uid_hash": "string",
  "video_id": "string",
  "video_partition": "string",
  "danmaku_text": "string",
  "sentiment_positive_score": "double",
  "sentiment_negative_score": "double",
  "is_aggressive": "boolean",
  "keywords": ["string"],
  "send_timestamp": "string (ISO 8601)"
}
```

---

## 8. 注意事项与最佳实践

### 8.1 数据一致性

1. **T+1延迟**: 所有离线数据均为前一日统计，当日实时数据请查询模块4.1的rt_*表
2. **时区处理**: 所有日期按UTC处理，前端展示需转换为本地时区
3. **空值处理**: trend_7d/trend_30d等跨日计算字段在数据不足时可能为NULL

### 8.2 性能优化

1. **索引使用**: 所有查询应利用uk_date_video、idx_up_date等索引
2. **分页查询**: 推荐列表查询建议LIMIT 20-50，避免全表扫描
3. **缓存策略**: Flask后端建议对分区排行榜等低频变化数据做Redis缓存

### 8.3 异常处理

1. **任务失败**: 若某日凌晨任务失败，数据将缺失当日统计，需手动重跑或等待次日
2. **数据回刷**: 支持指定日期参数重跑历史任务: `spark-submit ... 2026-05-20`
3. **Kafka不可用**: UserProfileTask会自动fallback到rt_sentiment_dist，但数据精度下降

---

## 9. 附录

### 9.1 表结构变更记录

| 版本 | 日期 | 变更内容 | 影响范围 |
|---|---|---|---|
| V1.0 | 2026-05-31 | 初始版本 | 全部 |

### 9.2 联系人

| 角色 | 负责模块 | 联系方式 |
|---|---|---|
| 成员A | collector实时采集 | - |
| 成员B | Spark离线分析 | - |
| 成员C | Flask后端API | - |
| 成员D | Vue前端大屏 | - |

---

**文档结束**
