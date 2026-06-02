# 模块AB接口文档

## 模块4.1+4.2（collector数据采集与实时分析）对接下游模块4.2/4.3/4.4的完整接口规范

---

## 1. 文档概述

### 1.1 文档信息

| 属性 | 内容 |
|---|---|
| **文档名称** | 模块AB接口文档 — 模块4.1+4.2（collector数据采集与实时分析）→ 下游模块4.2/4.3/4.4 接口规范 |
| **文档版本** | V2.1 |
| **创建日期** | 2026-05-29 |
| **最后更新** | 2026-06-02 |
| **前置文档** | B站弹幕情感分析与舆情监控平台_BRD_V1.0.md |
| **适用范围** | 模块4.2（离线SparkSQL分析）、模块4.3（Flask API后端）、模块4.4（Vue前端大屏）的全体开发人员 |

### 1.2 文档目的

本文档定义**模块4.1（collector项目，即实时弹幕采集与NLP分析模块）**已产出的全部数据资产，以及下游三个模块各自需要消费的接口规范和需要产出的数据契约。

阅读本文档后，模块4.2/4.3/4.4的开发人员无需深入阅读模块4.1的Scala/Spark源码即可完成对接。

### 1.3 BRD模块编号对照

| BRD编号 | BRD章节 | 项目/模块 | 状态 | 本文档角色 |
|---|---|---|---|---|
| **4.1+4.2** | 数据采集与实时分析模块 | `collector`（bilibili_crawler + bilibili-common + bilibili-spark + bilibili-generator） | **已完成** | 接口**提供方** |
| **4.2** | 离线分析与关联推荐模块 | 待开发（SparkSQL离线任务） | 待开发 | 接口**消费方** #1 |
| **4.3** | 后端管理与API模块 | `backend/`（Python Flask） | **部分完成** | 接口**消费方** #2 |
| **4.4** | 前端展示与舆情大屏模块 | 待开发（Vue 3 + ECharts） | 待开发 | 接口**消费方** #3 |

---

## 2. 系统整体架构与模块间数据流

### 2.1 四模块全链路数据流

```
                  模块4.1+4.2 (collector) — 数据采集与实时分析
═══════════════════════════════════════════════════════════════════

  B站弹幕API (Web XML)
      │
      ▼  bilibili_crawler (Python)
      │  限速/UA轮换/指数退避重试
      │
  ┌─────────────────────────────────────────────────────────┐
  │  Kafka: bilibili.danmaku.raw  (64分区, 2副本)           │
  └─────────────────────────────────────────────────────────┘
      │
      ▼  Spark Streaming DStream (batch=2s)
  ┌─────────────────────────────────────────────────────────┐
  │  JSON解析 → 文本预处理 → NLP管线(Python子进程)           │
  │  → Kafka: bilibili.danmaku.nlp_result                   │
  └─────────────────────────────────────────────────────────┘
      │
      ├──→ Stream A: DPM聚合           → MySQL: rt_dpm_stats
      ├──→ Stream B: 情感分布          → MySQL: rt_sentiment_dist
      ├──→ Stream C: 高频词Top20       → MySQL: rt_hotwords
      ├──→ Stream D: 异常检测5种报警    → MySQL: rt_alarm_events + Kafka alarm
      └──→ Stream E: UP满意度/水军/分区 → MySQL: rt_up_sentiment_index
                                          MySQL: rt_water_army_suspect
                                          MySQL: rt_sentiment_dist (partition)
      │
      ▼  Kafka输出（供下游消费）
  ┌─────────────────────────────────────────────────────────┐
  │  bilibili.danmaku.nlp_result   (NLP结果)                │
  │  bilibili.danmaku.alarm        (报警事件)                │
  │  bilibili.danmaku.hotwords     (热词统计)                │
  │  bilibili.video.meta           (视频元数据)              │
  └─────────────────────────────────────────────────────────┘

═══════════════════════════════════════════════════════════════
         │                      │                      │
         ▼                      ▼                      ▼
    模块4.2                 模块4.3                 模块4.4
  (离线SparkSQL)          (Flask API)            (Vue 前端)
```

### 2.2 模块间接口类型总览

| 接口方向 | 类型 | 传递方式 | 包含内容 |
|---|---|---|---|
| **4.1 → 4.2** | 历史数据读取 | MySQL rt_* 表 + Kafka nlp_result Topic | 为离线聚合提供原始数据源 |
| **4.1 → 4.3** | 实时数据读取 | MySQL rt_* 表 | REST API查询的数据源 |
| **4.1 → 4.3** | 事件推送 | Kafka alarm Topic | WebSocket实时报警推送 |
| **4.2 → 4.3** | 离线数据读取 | MySQL offline_* 表 | 离线报表/推荐API的数据源 |
| **4.3 → 4.4** | HTTP API | RESTful JSON | 前端所有数据请求 |
| **4.3 → 4.4** | WebSocket | SocketIO | 实时报警弹窗 + 数据推送 |

### 2.3 数据库与Topic命名空间

所有数据库表、Kafka Topic均属于同一个逻辑平台，共享以下基础设施：

| 基础设施 | 地址/名称 | 配置覆盖方式 |
|---|---|---|
| **Kafka集群** | `node1:9092` | 环境变量 `KAFKA_BOOTSTRAP_SERVERS` |
| **MySQL数据库** | `node1:3306 / bilibili_opinion` + `bilibili_mgmt` | 环境变量 `MYSQL_HOST` / `MYSQL_PORT` / `MYSQL_DATABASE` |
| **MySQL字符集** | `utf8mb4` / `utf8mb4_unicode_ci` | — |
| **时间约定** | 所有时间字段统一UTC存储，ISO 8601传输 | — |

---

## 3. 模块4.1+4.2（collector）已实现的全部产出物

> **说明**：本章列出模块4.1+4.2已经完成并正在运行的全部数据产出。下游模块开发人员应将本章内容视为"已就绪的基础设施"。
>
> **数据来源**：弹幕数据由 `bilibili_crawler`（Python 爬虫）从 B站 API 拉取并写入 Kafka，或由 `bilibili-generator`（Scala 模拟生成器）直接写入 Kafka 用于测试。Spark Streaming 从 Kafka 消费后进行实时 NLP 分析和窗口聚合。

### 3.1 Kafka Topic清单（5个）

| # | Topic名称 | 分区 | 副本 | 吞吐量 | 分区键 | 4.2需消费 | 4.3需消费 |
|---|---|---|---|---|---|---|---|
| 1 | `bilibili.danmaku.raw` | 64 | 2 | 5~20万/s | video_id hash | 否 | 否 |
| 2 | `bilibili.danmaku.nlp_result` | 32 | 2 | 5~20万/s | video_id | **是** | 可选 |
| 3 | `bilibili.danmaku.alarm` | 8 | 3 | 10~500/s | severity+video_id | 否 | **是** |
| 4 | `bilibili.danmaku.hotwords` | 16 | 1 | 50~200/s | video_id | 可选 | 可选 |
| 5 | `bilibili.video.meta` | 4 | 2 | 10~100/s | — | 可选 | 可选 |

### 3.2 MySQL实时表清单（6张）

所有表均位于数据库 `bilibili_opinion`，建表脚本位于 `collector/sql/init_realtime_tables.sql`。

| # | 表名 | 写入频率 | 写入方 | 数据用途 |
|---|---|---|---|---|
| 1 | `rt_dpm_stats` | 每2秒 | Stream A | DPM趋势图、热点视频排行 |
| 2 | `rt_sentiment_dist` | 每5秒 / 每30秒 | Stream B + E | 情感环形图、热力图、UP主满意度 |
| 3 | `rt_hotwords` | 每2秒 | Stream C | 高频词云图 |
| 4 | `rt_alarm_events` | 事件触发 | Stream D | 实时报警列表、报警弹窗 |
| 5 | `rt_up_sentiment_index` | 每30秒 | Stream E | UP主粉丝满意度指数 |
| 6 | `rt_water_army_suspect` | 每30秒 | Stream E | 水军/刷屏嫌疑检测 |

### 3.3 关键配置参数速查

| 配置项 | 默认值 | 说明 |
|---|---|---|
| Spark Batch Interval | 2000ms | DStream微批间隔 |
| DPM窗口 | 60s / slide 2s | Stream A |
| 情感分布窗口 | 30s / slide 5s | Stream B |
| 高频词窗口 | 10s / slide 2s | Stream C |
| 异常检测窗口 | 10s / slide 2s | Stream D |
| 分区/UP/水军窗口 | 300s / slide 30s | Stream E |
| NLP批处理大小 | 200条/批 | Python子进程 |
| MySQL批写入大小 | 500条/批 | 批量INSERT |
| 情感崩溃报警阈值 | negative_ratio > 0.60 | SENTIMENT_CRASH |
| DPM飙升阈值 | 5× 基线DPM | DPM_SPIKE |
| 攻击性激增阈值 | aggressive_ratio > 0.30 | AGGRESSIVE_SURGE |
| 水军检测-文本重复 | duplicate_ratio > 0.40 | WATER_ARMY |
| 水军检测-去重率 | sender_dedup_ratio < 0.20 | WATER_ARMY |

---

## 4. 模块4.2（离线SparkSQL分析）接口规范

### 4.1 模块4.2概述

模块4.2是一组**T+1离线SparkSQL任务**，每天凌晨依次执行，从模块4.1的实时表中读取历史数据做长周期聚合分析。技术栈与模块4.1一致：Scala 2.13.10 / Spark 3.3.1 / SparkSQL。

### 4.2 模块4.2需要消费的输入（来自模块4.1）

| 序号 | 数据源 | 类型 | 用途 | 涉及离线任务 |
|---|---|---|---|---|
| I-1 | `rt_sentiment_dist` | MySQL表 | 历史情感分布数据（日粒度聚合源） | 任务1、4、6 |
| I-2 | `rt_up_sentiment_index` | MySQL表 | UP主满意度历史数据 | 任务2、5 |
| I-3 | `rt_hotwords` | MySQL表 | 实时高频词基础数据 | 任务3 |
| I-4 | `bilibili.danmaku.nlp_result` | Kafka Topic | 逐条NLP结果（TF-IDF计算源、用户画像源） | 任务3、8 |
| I-5 | `rt_dpm_stats` | MySQL表 | DPM历史数据 | 任务5 |
| I-6 | `rt_water_army_suspect` | MySQL表 | 水军嫌疑历史 | 任务6（辅助） |

### 4.3 离线任务执行时序与依赖

```
调度器触发 (每日凌晨)
│
├── 03:00  任务1: 多视频历史情感走势对比
│          输入: rt_sentiment_dist (T-1日全量)
│          输出: opinion_trend_history
│
├── 03:30  任务2: UP主粉丝情感健康度趋势
│          输入: rt_up_sentiment_index (T-1日全量)
│          输出: up_health_daily
│
├── 04:00  任务3: 高频词云日聚合统计 (TF-IDF)
│          输入: rt_hotwords + bilibili.danmaku.nlp_result (T-1日全量)
│          输出: wordcloud_daily
│
├── 04:30  任务4: 弹幕评论联动关联性分析
│          输入: rt_sentiment_dist + 视频元数据（外部）
│          输出: danmaku_engagement_link
│
├── 05:00  任务5: 流失高危UP主预警
│          输入: rt_up_sentiment_index + rt_dpm_stats (T-1~T-7日)
│          输出: up_churn_risk
│
├── 05:30  任务6: 分区舆情排行榜
│          输入: rt_sentiment_dist + rt_dpm_stats (T-1日聚合)
│          输出: partition_ranking_daily
│
├── 06:00  任务7: ALS相似舆情推荐
│          输入: rt_sentiment_dist (构建情感走势向量)
│          输出: offline_opinion_recommendation
│
└── 06:30  任务8: 用户活跃度特征画像
           输入: bilibili.danmaku.nlp_result (T-1日全量)
           输出: user_activity_profile
```

> 任务间是串行依赖（前一个完成才触发下一个），但每个任务内部使用SparkSQL并行计算。

### 4.4 模块4.2需要产出的离线表（10张）

模块4.2负责创建以下MySQL表并写入T+1结果。这些表的DDL定义来自BRD 4.2.3节，**建表脚本需由模块4.2开发人员编写并执行**。

---

#### 表4.2-O1: opinion_trend_history — 多视频历史情感走势对比

| 属性 | 值 |
|---|---|
| **数据来源** | rt_sentiment_dist（按stat_date聚合） |
| **写入周期** | T+1 凌晨 03:00 |
| **用途** | API: `GET /api/v1/opinion/offline/trend` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | 统计日期 |
| `video_id` | VARCHAR(32) NOT NULL | |
| `video_title` | VARCHAR(256) NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `neutral_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `sentiment_index` | DECIMAL(6,2) NOT NULL DEFAULT 50.00 | |
| `dpm_daily_avg` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | 日平均DPM |
| `dpm_peak` | INT NOT NULL DEFAULT 0 | 日DPM峰值 |
| `trend_7d` | DECIMAL(5,2) NULL | 7日情感趋势变化值 |
| `trend_30d` | DECIMAL(5,2) NULL | 30日情感趋势变化值 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_video (stat_date, video_id)`
**索引**: `idx_up_date (up_id, stat_date)`, `idx_partition_date (video_partition, stat_date)`

**SparkSQL聚合逻辑要点**:
```sql
-- 从 rt_sentiment_dist 按日聚合
INSERT INTO opinion_trend_history (stat_date, video_id, ...)
SELECT DATE(window_end) AS stat_date,
       video_id, MAX(video_title), MAX(video_partition),
       MAX(up_id), MAX(up_name),
       SUM(total_danmaku), AVG(positive_ratio), AVG(neutral_ratio), AVG(negative_ratio),
       AVG(sentiment_index),
       AVG(total_danmaku) / 1440.0 * 60 AS dpm_daily_avg,  -- 全天均值换算
       MAX(total_danmaku) * 30 AS dpm_peak,                  -- 窗口极值换算为DPM
       NULL, NULL  -- trend_7d/30d 需跨日计算
FROM rt_sentiment_dist
WHERE window_type = '30s'
  AND DATE(window_end) = DATE_SUB(CURDATE(), INTERVAL 1 DAY)
GROUP BY DATE(window_end), video_id;
```

---

#### 表4.2-O2: up_health_daily — UP主粉丝情感健康度日报

| 属性 | 值 |
|---|---|
| **数据来源** | rt_up_sentiment_index（按stat_date聚合） |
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
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `dpm_daily_avg` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | |
| `health_score` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 综合健康度(0-100) |
| `health_level` | VARCHAR(16) NOT NULL DEFAULT 'NORMAL' | HEALTHY/NORMAL/RISK/CRITICAL |
| `satisfaction_7d` | DECIMAL(5,2) NULL | 7日均值 |
| `satisfaction_30d` | DECIMAL(5,2) NULL | 30日均值 |
| `trend_7d_pct` | DECIMAL(6,2) NULL | 7日变化% |
| `trend_30d_pct` | DECIMAL(6,2) NULL | 30日变化% |
| `churn_risk_flag` | TINYINT(1) NOT NULL DEFAULT 0 | |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_up (stat_date, up_id)`

**健康度等级判定规则**:
```
health_score >= 75                              → HEALTHY
health_score >= 50 AND < 75                     → NORMAL
health_score >= 30 AND < 50                     → RISK
health_score < 30                               → CRITICAL
```

---

#### 表4.2-O3: wordcloud_daily — 视频弹幕高频词云日聚合

| 属性 | 值 |
|---|---|
| **数据来源** | rt_hotwords + bilibili.danmaku.nlp_result（TF-IDF计算） |
| **写入周期** | T+1 凌晨 04:00 |
| **用途** | API: `GET /api/v1/opinion/offline/wordcloud` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `target_type` | VARCHAR(16) NOT NULL | VIDEO / PARTITION / GLOBAL |
| `target_id` | VARCHAR(32) NOT NULL | video_id 或 partition_name 或 'GLOBAL' |
| `target_name` | VARCHAR(256) NULL | 视频标题或分区名 |
| `keyword` | VARCHAR(64) NOT NULL | |
| `frequency` | INT NOT NULL DEFAULT 0 | |
| `tfidf_score` | DECIMAL(10,4) NOT NULL DEFAULT 0.0000 | |
| `sentiment_label` | VARCHAR(16) NULL | POSITIVE/NEUTRAL/NEGATIVE |
| `first_appear_hour` | TINYINT NULL | 首次出现小时(0-23) |
| `peak_hour` | TINYINT NULL | 峰值小时(0-23) |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**索引**: `idx_date_type (stat_date, target_type)`, `idx_keyword (keyword)`, `idx_type_target (target_type, target_id, stat_date)`

---

#### 表4.2-O4: danmaku_engagement_link — 弹幕评论联动关联性分析

| 属性 | 值 |
|---|---|
| **数据来源** | rt_sentiment_dist + 视频互动数据（点赞/投币/收藏，来自外部数据源） |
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
| `like_count` | INT NOT NULL DEFAULT 0 | |
| `coin_count` | INT NOT NULL DEFAULT 0 | |
| `collect_count` | INT NOT NULL DEFAULT 0 | |
| `share_count` | INT NOT NULL DEFAULT 0 | |
| `view_count` | INT NOT NULL DEFAULT 0 | |
| `like_per_danmaku` | DECIMAL(8,4) NULL | 每弹幕点赞比 |
| `coin_per_danmaku` | DECIMAL(8,4) NULL | 每弹幕投币比 |
| `engagement_anomaly` | TINYINT(1) NOT NULL DEFAULT 0 | 联动异常标记 |
| `anomaly_reason` | VARCHAR(256) NULL | |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_video (stat_date, video_id)`

> **注意**：视频互动数据（like_count/coin_count/collect_count/share_count/view_count）不属于模块4.1的产出，需从B站API或外部数据管道获取。如果暂时无法获取，这些字段可先置为0，仅计算弹幕侧指标。

---

#### 表4.2-O5: up_churn_risk — 流失高危UP主预警

| 属性 | 值 |
|---|---|
| **数据来源** | rt_up_sentiment_index + rt_dpm_stats（跨7日对比） |
| **写入周期** | T+1 凌晨 05:00 |
| **用途** | API: `GET /api/v1/opinion/offline/churn-risk` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `current_health` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | |
| `health_7d_ago` | DECIMAL(5,2) NULL | 7日前健康度 |
| `health_drop_pct` | DECIMAL(6,2) NOT NULL DEFAULT 0.00 | 健康度下降% |
| `current_dpm_avg` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | |
| `dpm_7d_ago` | DECIMAL(10,2) NULL | |
| `dpm_drop_pct` | DECIMAL(6,2) NOT NULL DEFAULT 0.00 | |
| `negative_ratio_now` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio_now` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `risk_level` | VARCHAR(16) NOT NULL DEFAULT 'NONE' | CRITICAL/HIGH/MEDIUM/LOW/NONE |
| `risk_factors` | VARCHAR(512) NULL | 风险因素JSON数组 |
| `recommended_action` | VARCHAR(512) NULL | 建议干预措施 |
| `is_notified` | TINYINT(1) NOT NULL DEFAULT 0 | |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**索引**: `idx_date_risk (stat_date, risk_level)`, `idx_up (up_id, stat_date)`, `idx_notified (is_notified, stat_date)`

**流失风险判定逻辑**:
```
health_drop_pct > 15% AND dpm_drop_pct > 15%  → CRITICAL
health_drop_pct > 15% OR  dpm_drop_pct > 15%  → HIGH
health_drop_pct > 10%                          → MEDIUM
health_drop_pct > 5%                           → LOW
其他                                            → NONE
```

---

#### 表4.2-O6: partition_ranking_daily — 分区舆情排行榜

| 属性 | 值 |
|---|---|
| **数据来源** | rt_sentiment_dist (window_type='5min') + rt_dpm_stats |
| **写入周期** | T+1 凌晨 05:30 |
| **用途** | API: `GET /api/v1/opinion/offline/partition-ranking` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `active_video_count` | INT NOT NULL DEFAULT 0 | |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | |
| `avg_dpm` | DECIMAL(10,2) NOT NULL DEFAULT 0.00 | |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `health_score` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 综合健康度 |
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
health_score = satisfaction_score × 0.4 + DPM_growth_normalized × 0.3 + quality_score × 0.3
```

---

#### 表4.2-O7: offline_opinion_recommendation — ALS离线舆情相似视频推荐

| 属性 | 值 |
|---|---|
| **数据来源** | 视频情感走势向量（从rt_sentiment_dist构建）+ ALS协同过滤 |
| **写入周期** | T+1 凌晨 06:00 |
| **用途** | API: `GET /api/v1/opinion/recommend/similar-opinion` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `stat_date` | DATE NOT NULL | |
| `seed_video_id` | VARCHAR(32) NOT NULL | 源视频ID |
| `seed_video_title` | VARCHAR(256) NOT NULL | |
| `rec_video_id` | VARCHAR(32) NOT NULL | 推荐视频ID |
| `rec_video_title` | VARCHAR(256) NOT NULL | |
| `rec_video_partition` | VARCHAR(64) NOT NULL | |
| `rec_up_id` | BIGINT NOT NULL | |
| `rec_up_name` | VARCHAR(64) NOT NULL | |
| `similarity_score` | DECIMAL(8,6) NOT NULL DEFAULT 0.000000 | 余弦相似度 |
| `sentiment_correlation` | DECIMAL(6,4) NULL | 情感相关系数 |
| `rec_type` | VARCHAR(32) NOT NULL | ALS_COLLABORATIVE / SENTIMENT_SIMILAR / TAG_RELEVANT |
| `rec_rank` | INT NOT NULL | 推荐排名 |
| `rec_reason` | VARCHAR(256) NULL | 推荐理由 |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**索引**: `idx_seed (seed_video_id, stat_date)`, `idx_rec (rec_video_id, stat_date)`, `idx_type_rank (rec_type, rec_rank)`

**ALS协同过滤实现要点**:
```
1. 构建视频×UP主评分矩阵: rating = sentiment_index (0-100)
2. 训练ALS模型 (rank=20, iterations=10, lambda=0.1)
3. 为每个UP主生成Top 30候选视频
4. 计算视频间情感走势向量的余弦相似度
5. 合并ALS结果与相似度结果，按加权排序
```

---

#### 表4.2-O8: user_activity_profile — 用户活跃度特征画像

| 属性 | 值 |
|---|---|
| **数据来源** | bilibili.danmaku.nlp_result Kafka Topic（T-1日全量回放） |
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
| `sentiment_preference` | VARCHAR(32) NULL | POSITIVE_BIAS / NEUTRAL_BIAS / NEGATIVE_BIAS |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `peak_active_hour` | TINYINT NULL | 活跃高峰(0-23) |
| `avg_danmaku_length` | DECIMAL(5,2) NULL | 平均弹幕长度 |
| `top_keywords` | VARCHAR(1024) NULL | 常用关键词JSON |
| `user_tag` | VARCHAR(64) NULL | PASSIVE_VIEWER / ACTIVE_FAN / CRITIC / TROLL / UNKNOWN |
| `is_suspected_water_army` | TINYINT(1) NOT NULL DEFAULT 0 | |
| `created_at` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**唯一约束**: `UNIQUE KEY uk_date_user (stat_date, sender_uid_hash)`

**用户标签判定规则**:
```
aggressive_ratio > 0.30                         → TROLL
negative_ratio > 0.50                           → CRITIC
total_danmaku >= 50 AND positive_ratio > 0.60   → ACTIVE_FAN
total_danmaku < 5                               → PASSIVE_VIEWER
其他                                             → UNKNOWN
```

---

#### 表4.2-O9: hybrid_opinion_recommend — 混合推荐最终结果

| 属性 | 值 |
|---|---|
| **数据来源** | offline_opinion_recommendation + 实时DPM热度数据 |
| **写入周期** | T+1 凌晨 06:00后（依赖任务7） |
| **用途** | API: `GET /api/v1/opinion/recommend/videos` |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `rec_date` | DATE NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `video_id` | VARCHAR(32) NOT NULL | |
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

**混合推荐加权公式**:
```
rec_score = α × ALS相似度 + β × DPM热度归一化值 + γ × 分区相关性
默认: α=0.5, β=0.3, γ=0.2
```

---

#### 表4.2-O10: ops_intervention_log — 运营干预记录

| 属性 | 值 |
|---|---|
| **数据来源** | Flask API写入（模块4.3负责） |
| **写入方式** | 运营人员在前端操作时通过API实时写入 |
| **用途** | 记录所有人工干预操作，用于审计和改进推荐效果 |

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `video_id` | VARCHAR(32) NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `alarm_id` | VARCHAR(64) NULL | 关联报警ID |
| `intervention_type` | VARCHAR(32) NOT NULL | MARK_REVIEWED / CONTACT_UP / ESCALATE / RESOLVE / IGNORE |
| `operator_id` | INT NOT NULL | |
| `operator_name` | VARCHAR(64) NOT NULL | |
| `intervention_note` | TEXT NULL | |
| `before_status` | VARCHAR(32) NULL | |
| `after_status` | VARCHAR(32) NULL | |
| `intervention_time` | DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP | |

**索引**: `idx_video (video_id)`, `idx_alarm (alarm_id)`, `idx_operator (operator_id, intervention_time)`

> **注意**：`ops_intervention_log` 表由模块4.3的Flask API直接写入，而非模块4.2的SparkSQL任务写入。将此表建表脚本放在模块4.2的离线表DDL中一起执行即可。

---

### 4.5 模块4.2开发清单小结

| 工作项 | 说明 |
|---|---|
| 编写离线表DDL脚本 | 将4.4节10张表的CREATE TABLE语句写入 `sql/init_offline_tables.sql` 并执行 |
| 实现8个SparkSQL任务 | 每个任务一个独立SparkSQL应用，由调度器（Cron/Azkaban）串行触发 |
| 历史数据回填 | 首次运行时，从rt_*表中回填过去N天的历史数据 |
| 异常处理 | 任一任务失败时应记录日志并跳过（不阻塞后续任务），次日自动重试 |

---

## 5. 模块4.3（Flask API后端）接口规范

### 5.1 模块4.3概述

模块4.3基于 **Python 3.12 + Flask 2.3** 构建RESTful API服务，作为前端（4.4）与数据层（4.1+4.2）之间的中间层。核心职责：JWT认证鉴权、RBAC权限控制、MySQL数据查询与聚合、WebSocket报警推送。

**当前进度**（2026-06-02）：Flask 工厂、JWT 认证、RBAC 鉴权、管理库 DDL、用户管理 API 已完成。实时/离线/推荐查询 API 为占位状态，等队友B提供 rt_* 和 opinion_* 表 DDL 后补全 SQL。详见附录 D。

### 5.2 模块4.3需要消费的数据源

#### 5.2.1 MySQL数据源总览

模块4.3需要连接同一MySQL实例 `node1:3306`，读取以下所有表。其中管理库 `bilibili_mgmt` 完全由模块4.3掌控（不依赖队友），`bilibili_opinion` 库由模块4.1+4.2写入：

```
数据库 bilibili_mgmt (模块4.3自管理)
│
├── [模块4.3 — RBAC表] ──────────────────────────────
│   ├── users
│   ├── roles
│   ├── user_roles
│   ├── permissions
│   ├── role_permissions
│   └── audit_logs
│
└── [模块4.3 — 运营表] ──────────────────────────────
    └── ops_intervention_log

数据库 bilibili_opinion (模块4.1+4.2写入)
│
├── [模块4.1写入 — 实时表] ──────────────────────────
│   ├── rt_dpm_stats               (每2秒写入)
│   ├── rt_sentiment_dist          (每5秒/30秒写入)
│   ├── rt_hotwords                (每2秒写入)
│   ├── rt_alarm_events            (事件触发写入)
│   ├── rt_up_sentiment_index      (每30秒写入)
│   └── rt_water_army_suspect      (每30秒写入)
│
├── [模块4.2写入 — 离线表] ──────────────────────────
│   ├── opinion_trend_history      (每日03:00)
│   ├── up_health_daily            (每日03:30)
│   ├── wordcloud_daily            (每日04:00)
│   ├── danmaku_engagement_link    (每日04:30)
│   ├── up_churn_risk              (每日05:00)
│   ├── partition_ranking_daily    (每日05:30)
│   ├── offline_opinion_recommendation (每日06:00)
│   ├── user_activity_profile      (每日06:30)
│   └── hybrid_opinion_recommend   (每日06:00后)
│
```

#### 5.2.2 Python Flask连接配置

模块4.3使用 DBUtils 连接池管理三个数据库连接：`bilibili_mgmt`（管理库）、`bilibili_opinion`（实时+离线库）。

```python
# config.py
import os

# 管理库（模块4.3自管理）
MGMT_DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "node1"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "user": os.getenv("MYSQL_USER", "root"),
    "password": os.getenv("MYSQL_PASSWORD", ""),
    "database": "bilibili_mgmt",
    "charset": "utf8mb4",
}

# 舆情库（模块4.1+4.2 写入）
OPINION_DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "node1"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "user": os.getenv("MYSQL_USER", "root"),
    "password": os.getenv("MYSQL_PASSWORD", ""),
    "database": os.getenv("MYSQL_DATABASE", "bilibili_opinion"),
    "charset": "utf8mb4",
}
```

#### 5.2.3 Kafka消费配置（WebSocket报警推送）

```python
# 消费者配置 (kafka-python)
from kafka import KafkaConsumer
import json, os

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "node1:9092")

def create_alarm_consumer():
    return KafkaConsumer(
        "bilibili.danmaku.alarm",
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="bilibili-opinion-flask-api",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        key_deserializer=lambda m: m.decode("utf-8") if m else None,
        consumer_timeout_ms=1000,
    )
```

### 5.3 API端点 → 数据源映射

#### 5.3.1 认证接口

| 方法 | 路径 | 数据源 | 说明 |
|---|---|---|---|
| POST | `/api/v1/auth/login` | `users` + `roles` + `permissions` | 验证密码，生成JWT |
| POST | `/api/v1/auth/refresh` | `users` | 刷新access_token |
| POST | `/api/v1/auth/logout` | — | 前端清除token |
| GET | `/api/v1/auth/me` | `users` + `roles` | 返回当前用户信息 |

#### 5.3.2 实时舆情数据接口

| 方法 | 路径 | 主数据源 | 辅助数据源 | 权限 |
|---|---|---|---|---|
| GET | `/api/v1/opinion/realtime/sentiment` | B-2: rt_sentiment_dist | — | sentiment:view_own / sentiment:view_all |
| GET | `/api/v1/opinion/realtime/dpm` | B-1: rt_dpm_stats | — | video:view_own / video:view_all |
| GET | `/api/v1/opinion/realtime/hotwords` | B-3: rt_hotwords | A-4: Kafka hotwords (可选) | video:view_own / video:view_all |
| GET | `/api/v1/opinion/realtime/alarms` | B-4: rt_alarm_events | A-3: Kafka alarm (WebSocket) | alarm:receive_own / alarm:receive_all |
| GET | `/api/v1/opinion/realtime/up-satisfaction` | B-5: rt_up_sentiment_index | — | video:view_own / video:view_all |
| GET | `/api/v1/opinion/realtime/hot-videos` | B-1: rt_dpm_stats | B-2: rt_sentiment_dist | video:view_all |
| GET | `/api/v1/opinion/realtime/water-army` | B-6: rt_water_army_suspect | — | video:view_all |

#### 5.3.3 离线分析与报表接口

| 方法 | 路径 | 主数据源 | 权限 |
|---|---|---|---|
| GET | `/api/v1/opinion/offline/trend` | O1: opinion_trend_history | report:view_own / report:view_all |
| GET | `/api/v1/opinion/offline/up-health` | O2: up_health_daily | report:view_own / report:view_all |
| GET | `/api/v1/opinion/offline/wordcloud` | O3: wordcloud_daily | report:view_own / report:view_all |
| GET | `/api/v1/opinion/offline/engagement-link` | O4: danmaku_engagement_link | report:view_all |
| GET | `/api/v1/opinion/offline/churn-risk` | O5: up_churn_risk | report:view_all |
| GET | `/api/v1/opinion/offline/partition-ranking` | O6: partition_ranking_daily | report:view_all |
| GET | `/api/v1/opinion/offline/user-profile` | O8: user_activity_profile | report:view_all |

#### 5.3.4 推荐引擎接口

| 方法 | 路径 | 主数据源 | 权限 |
|---|---|---|---|
| GET | `/api/v1/opinion/recommend/videos` | O9: hybrid_opinion_recommend | recommend:view_own / recommend:view_all |
| GET | `/api/v1/opinion/recommend/similar-opinion` | O7: offline_opinion_recommendation | recommend:view_own / recommend:view_all |

#### 5.3.5 管理配置接口

| 方法 | 路径 | 数据源 | 权限 |
|---|---|---|---|
| GET/POST/PUT/DELETE | `/api/v1/admin/users` | `users` + `user_roles` | user:manage |
| GET | `/api/v1/admin/roles` | `roles` + `role_permissions` + `permissions` | role:manage |
| GET/PUT | `/api/v1/admin/config/alarm-rules` | 配置表或配置文件 | system:config |
| GET | `/api/v1/admin/audit-logs` | `audit_logs` | audit_log:view |

### 5.4 实时表查询模板（模块4.3开发参考）

以下SQL模板直接对应模块4.1 MySQL表结构（完整字段定义见第6章附录），可直接用于Flask API开发。

#### 5.4.1 实时DPM趋势 — rt_dpm_stats

```sql
-- 单视频最近5分钟DPM
SELECT dpm, unique_senders, avg_video_time, window_end
FROM rt_dpm_stats
WHERE video_id = %s
  AND window_end >= DATE_SUB(NOW(), INTERVAL 5 MINUTE)
ORDER BY window_end ASC;

-- 全站DPM排行 (最近1分钟峰值)
SELECT video_id, video_title, video_partition, up_name,
       MAX(dpm) AS peak_dpm
FROM rt_dpm_stats
WHERE window_end >= DATE_SUB(NOW(), INTERVAL 1 MINUTE)
GROUP BY video_id, video_title, video_partition, up_name
ORDER BY peak_dpm DESC
LIMIT 20;
```

#### 5.4.2 实时情感分布 — rt_sentiment_dist

```sql
-- 单视频最新情感分布 (30s窗口)
SELECT total_danmaku, positive_count, neutral_count, negative_count,
       positive_ratio, neutral_ratio, negative_ratio, sentiment_index,
       aggressive_count, aggressive_ratio, window_end
FROM rt_sentiment_dist
WHERE video_id = %s AND window_type = '30s'
ORDER BY window_end DESC LIMIT 100;

-- 视频时间轴热力图数据 (按video_time分桶)
SELECT video_time_start, video_time_end,
       positive_ratio, neutral_ratio, negative_ratio,
       sentiment_index, total_danmaku
FROM rt_sentiment_dist
WHERE video_id = %s
  AND video_time_start IS NOT NULL
ORDER BY video_time_start ASC;

-- UP主最新满意度
SELECT satisfaction_score, positive_ratio, negative_ratio,
       aggressive_ratio, trend_direction, window_end
FROM rt_up_sentiment_index
WHERE up_id = %s
ORDER BY window_end DESC LIMIT 1;
```

#### 5.4.3 实时高频词 — rt_hotwords

```sql
-- 单视频词云Top20 (最近10秒)
SELECT keyword, frequency, sentiment_avg, is_negative_trend
FROM rt_hotwords
WHERE video_id = %s
  AND window_end >= DATE_SUB(NOW(), INTERVAL 10 SECOND)
ORDER BY frequency DESC LIMIT 20;
```

#### 5.4.4 实时报警 — rt_alarm_events

```sql
-- 未推送CRITICAL/HIGH报警 (WebSocket轮询, 每2秒)
SELECT alarm_id, alarm_type, video_id, video_title, video_partition,
       up_id, up_name, severity, alarm_time, trigger_condition,
       trigger_value_json, video_time_start, video_time_end,
       sample_danmaku_json, top_keywords_json, estimated_audience
FROM rt_alarm_events
WHERE is_notified = 0 AND severity IN ('CRITICAL', 'HIGH')
ORDER BY FIELD(severity, 'CRITICAL', 'HIGH'), alarm_time DESC;

-- 标记已推送
UPDATE rt_alarm_events SET is_notified = 1 WHERE alarm_id = %s;

-- 报警处置
UPDATE rt_alarm_events
SET is_handled = %s, handled_by = %s, handled_at = NOW(), handle_note = %s
WHERE alarm_id = %s;
```

### 5.5 RBAC权限表（模块4.3负责 — 数据库 `bilibili_mgmt`）

模块4.3已创建以下RBAC相关表（DDL 见 `backend/init_mgmt_db.sql`）：

| 表名 | 说明 |
|---|---|
| `users` | 平台用户（username, password_hash/bcrypt, up_id绑定） |
| `roles` | 角色定义（ADMIN/AUDITOR/UP/OPERATOR，预置4条） |
| `user_roles` | 用户-角色多对多关联 |
| `permissions` | 权限项定义（16条预置权限） |
| `role_permissions` | 角色-权限多对多关联 |
| `audit_logs` | 操作审计日志 |

**预置角色与数据隔离规则**:

| 角色 | 数据隔离SQL条件 |
|---|---|
| ADMIN | 无限制 |
| AUDITOR | 无限制（全平台查看） |
| UP | `AND up_id = :current_user_bound_up_id` |
| OPERATOR | 无限制（可查看旗下所有UP主） |

> UP角色数据隔离是安全关键点。Flask API中必须在Service层（不仅是装饰器层）强制附加 `up_id` 过滤条件，防止越权。

### 5.6 模块4.3开发清单小结

| 工作项 | 说明 | 状态 |
|---|---|---|
| 执行RBAC表DDL | `users/roles/user_roles/permissions/role_permissions/audit_logs` 共6张表 | ✅ 完成 |
| Flask项目初始化 | Flask 2.3.x + PyMySQL + Flask-SocketIO + Flask-CORS + PyJWT | ✅ 完成 |
| JWT认证中间件 | `@require_auth` 装饰器，支持token过期自动刷新 | ✅ 完成 |
| RBAC权限中间件 | `@require_permission(perm_code)` 装饰器 | ✅ 完成 |
| 认证API | `POST /login`, `/refresh`, `GET /me` | ✅ 完成 |
| 管理API | 用户CRUD + 角色列表 + 审计日志 | ✅ 完成 |
| 实时API实现 | 7个端点（sentiment/dpm/hotwords/alarms/up-satisfaction/hot-videos/water-army） | 🔸 占位（等rt_*表DDL） |
| 离线API实现 | 7个端点（trend/up-health/wordcloud/engagement-link/churn-risk/partition-ranking/user-profile） | 🔸 占位（等offline_*表DDL） |
| 推荐API实现 | 2个端点（recommend/videos, recommend/similar-opinion） | 🔸 占位（等推荐表DDL） |
| WebSocket服务 | Flask-SocketIO + Kafka alarm消费 + MySQL轮询兜底 | 🔸 待实现 |
| 审计日志记录 | `@after_request` 钩子自动记录所有API调用 | ✅ 完成 |
| 数据导出 | CSV/Excel 导出功能 | 🔸 待实现 |

---

## 6. 模块4.4（Vue前端大屏）接口规范

### 6.1 模块4.4概述

模块4.4基于 **Vue 3 + ECharts 5.x** 构建，分为两大应用：
- **舆情监控大屏**（Dashboard）：实时数据可视化，暗黑科技风，投屏/值班使用
- **管理后台**（Admin Panel）：数据查询、报表查看、用户管理

### 6.2 HTTP API通用契约

#### 6.2.1 请求规范

```
Base URL: http://{host}:5000/api/v1
Authentication: Authorization: Bearer <jwt_access_token>
Content-Type: application/json
```

#### 6.2.2 通用查询参数

| 参数名 | 类型 | 说明 | 示例 |
|---|---|---|---|
| `video_id` | String | 视频ID筛选 | `?video_id=BV1xx411c7mD` |
| `video_partition` | String | 分区筛选 | `?video_partition=科技区` |
| `up_id` | Integer | UP主ID筛选 | `?up_id=123456789` |
| `severity` | String | 报警等级筛选 | `?severity=CRITICAL` |
| `date_from` | String | 起始日期 | `?date_from=2026-05-15` |
| `date_to` | String | 截止日期 | `?date_to=2026-05-22` |
| `page` | Integer | 页码（从1开始） | `?page=1` |
| `page_size` | Integer | 每页条数（默认20，最大100） | `?page_size=50` |
| `sort_by` | String | 排序字段（白名单校验） | `?sort_by=window_end` |
| `sort_order` | String | asc / desc | `?sort_order=desc` |

#### 6.2.3 标准成功响应格式

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "items": [],
    "pagination": {
      "page": 1,
      "page_size": 20,
      "total": 1234,
      "total_pages": 62
    }
  },
  "timestamp": "2026-05-22T16:45:32.500Z"
}
```

#### 6.2.4 标准错误响应格式

```json
{
  "code": 401,
  "message": "Token已过期，请刷新",
  "error": "TOKEN_EXPIRED",
  "timestamp": "2026-05-22T16:45:32.500Z"
}
```

**HTTP状态码规范**:

| Code | 含义 | 前端处理 |
|---|---|---|
| 200 | 成功 | — |
| 400 | 请求参数错误 | 提示用户修正输入 |
| 401 | Token过期/无效 | 自动调用refresh接口，失败则跳转登录页 |
| 403 | 权限不足 | 提示"无权限访问" |
| 404 | 资源不存在 | 提示"数据不存在" |
| 429 | 请求频率超限 | 等待后自动重试 |
| 500 | 服务器内部错误 | 提示"服务异常，请稍后重试" |

### 6.3 WebSocket事件契约

#### 6.3.1 连接与订阅

```
连接地址: ws://{host}:5000/ws/opinion
协议: SocketIO (Flask-SocketIO)
```

**客户端 → 服务端事件**:

| 事件名 | Payload | 说明 |
|---|---|---|
| `subscribe` | `{"channel": "alarm_global"}` | 订阅全局报警 |
| `subscribe` | `{"channel": "alarm_video", "video_id": "BVxx"}` | 订阅指定视频报警 |
| `subscribe` | `{"channel": "alarm_up", "up_id": 123}` | 订阅指定UP主报警 |
| `unsubscribe` | `{"channel": "alarm_global"}` | 取消订阅 |

**服务端 → 客户端事件**:

| 事件名 | Payload | 触发条件 |
|---|---|---|
| `connected` | `{"type": "CONNECTED", "client_id": "..."}` | WebSocket连接建立 |
| `subscribed` | `{"type": "SUBSCRIBED", "channel": "..."}` | 订阅确认 |
| `alarm` | 完整的Alarm JSON对象（见第6章附录A-3） | 新报警产生 |
| `heartbeat` | `{"type": "PONG", "server_time": "..."}` | 心跳响应 |

#### 6.3.2 前端接收报警后的处理流程

```
收到 alarm 事件
  ├── severity == 'CRITICAL'
  │     → 红色闪烁弹窗 (右上角固定)
  │     → 浏览器Notification API (需授权)
  │     → 声音提示 (可选)
  │
  ├── severity == 'HIGH'
  │     → 橙色弹窗 + 声音提示
  │
  ├── severity == 'MEDIUM'
  │     → 黄色通知条
  │
  └── severity == 'LOW'
        → 蓝色信息条
```

### 6.4 前端页面 → API端点映射

#### 6.4.1 舆情监控大屏（Dashboard）

| 大屏区域 | 图表组件 | API调用 | 刷新频率 |
|---|---|---|---|
| 全站DPM实时趋势 | DpmLineChart | `GET /api/v1/opinion/realtime/dpm` | 2秒 |
| 全站情感极性分布 | SentimentPieChart | `GET /api/v1/opinion/realtime/sentiment` | 5秒 |
| 突发热点视频Top10 | HotVideoList | `GET /api/v1/opinion/realtime/hot-videos` | 30秒 |
| 全站实时高频词云 | WordCloudChart | `GET /api/v1/opinion/realtime/hotwords` | 2秒 |
| 指定视频情感热力图 | SentimentHeatmap | `GET /api/v1/opinion/realtime/sentiment?group_by=video_time` | 5秒 |
| 实时报警弹窗 | AlarmPanel | WebSocket `alarm` 事件 | 实时推送 |
| 分区舆情排行榜 | PartitionBarChart | `GET /api/v1/opinion/offline/partition-ranking` | 每次打开页面 |
| UP主满意度趋势 | UpSatisfactionLine | `GET /api/v1/opinion/realtime/up-satisfaction` | 30秒 |

#### 6.4.2 管理后台页面

| 页面 | API调用 |
|---|---|
| 登录页 | `POST /api/v1/auth/login` |
| 视频舆情详情页 | sentiment + dpm + hotwords + alarms (该视频) + recommend/similar-opinion |
| 离线报表中心 | trend / up-health / wordcloud / engagement-link / churn-risk / partition-ranking |
| 推荐视频列表 | `GET /api/v1/opinion/recommend/videos` |
| 条件组合查询 | 对应实时/离线API + 查询参数组合 |
| 用户管理 | `GET/POST/PUT/DELETE /api/v1/admin/users` |
| 报警规则配置 | `GET/PUT /api/v1/admin/config/alarm-rules` |
| 审计日志 | `GET /api/v1/admin/audit-logs` |

### 6.5 前端开发建议

| 关注点 | 建议 |
|---|---|
| Token管理 | 存储在localStorage，axios拦截器自动附加`Authorization`头，401时自动refresh |
| 大屏刷新 | 使用`setInterval`轮询，离开页面时清除定时器；数据增量更新而非全量替换 |
| WebSocket重连 | 断线后指数退避重连（1s→2s→4s→8s→最大30s），重连后重新订阅 |
| 图表性能 | ECharts使用Canvas渲染器，`notMerge: true`避免数据累积，5分钟后降频至5秒 |
| 权限路由 | Vue Router `beforeEach` 守卫检查用户角色，无权限页面隐藏导航项 |
| 时区处理 | 所有API时间字段为UTC ISO 8601，前端使用`dayjs`或`moment.js`转换本地时区展示 |

---

## 7. 附录

### 附录A: 模块4.1 Kafka消息完整Schema

#### A-1: bilibili.danmaku.raw（原始弹幕）

```json
{
  "danmaku_id": "dm_20260522_164532_001_abc123",
  "video_id": "BV1xx411c7mD",
  "video_title": "【深度解析】2026年AI大模型技术趋势",
  "video_partition": "科技区",
  "video_sub_partition": "计算机技术",
  "up_id": 123456789,
  "up_name": "科技观察家",
  "danmaku_text": "这一段讲得太好了！",
  "danmaku_text_raw": "这一段讲得太好了！",
  "danmaku_color": 16777215,
  "danmaku_mode": 1,
  "danmaku_font_size": 25,
  "video_time": 342.56,
  "send_timestamp": "2026-05-22T16:45:32.456Z",
  "sender_uid": 9876543210,
  "sender_uid_hash": "a1b2c3d4e5f6",
  "sender_is_vip": true,
  "sender_level": 5,
  "danmaku_pool": 0,
  "collect_timestamp": "2026-05-22T16:45:33.100Z"
}
```

#### A-2: bilibili.danmaku.nlp_result（NLP结果）

```json
{
  "danmaku_id": "dm_20260522_164532_001_abc123",
  "video_id": "BV1xx411c7mD",
  "video_partition": "科技区",
  "up_id": 123456789,
  "up_name": "科技观察家",
  "danmaku_text": "这一段讲得太好了！",
  "video_time": 342.56,
  "send_timestamp": "2026-05-22T16:45:32.456Z",
  "sender_uid_hash": "a1b2c3d4e5f6",
  "nlp_timestamp": "2026-05-22T16:45:33.500Z",
  "nlp_latency_ms": 44,
  "segmented_text": ["这一段", "讲得", "太好了"],
  "sentiment_label": "POSITIVE",
  "sentiment_positive_score": 0.8921,
  "sentiment_neutral_score": 0.0872,
  "sentiment_negative_score": 0.0207,
  "emotion_category": "赞扬",
  "keywords": ["讲得", "太好"],
  "is_aggressive": false,
  "is_spam": false,
  "contains_sensitive": false,
  "sensitive_categories": []
}
```

**模块4.2关键消费字段**: `sender_uid_hash`, `sentiment_label`, `keywords`, `is_aggressive`, `send_timestamp`（用于按日分桶和用户画像聚合）

#### A-3: bilibili.danmaku.alarm（报警事件）

```json
{
  "alarm_id": "alarm_20260522_164532_001",
  "alarm_type": "SENTIMENT_CRASH",
  "video_id": "BV1xx411c7mD",
  "video_title": "【争议】某品牌产品实测翻车",
  "video_partition": "科技区",
  "up_id": 987654321,
  "up_name": "科技观察家",
  "severity": "CRITICAL",
  "alarm_time": "2026-05-22T16:45:32.500Z",
  "trigger_condition": "negative_ratio > 0.6 within 10s window",
  "trigger_value": {
    "negative_ratio": 0.73,
    "positive_ratio": 0.12,
    "dpm": 8500,
    "baseline_dpm": 1200
  },
  "video_time_start": 180.00,
  "video_time_end": 190.00,
  "sample_danmaku": ["这也太坑了吧！！", "品牌方出来解释！", "退钱退钱！！！"],
  "top_keywords": ["退钱", "取关", "太坑", "恶心"],
  "estimated_affected_viewers": 25000
}
```

**报警类型枚举**:

| alarm_type | 含义 | 默认severity |
|---|---|---|
| `SENTIMENT_CRASH` | 情感瞬间逆转 | CRITICAL |
| `DPM_SPIKE` | DPM瞬时飙升 | HIGH |
| `AGGRESSIVE_SURGE` | 攻击性弹幕激增 | HIGH |
| `SENSITIVE_CLUSTER` | 敏感关键词集群 | MEDIUM |
| `WATER_ARMY` | 水军/刷屏嫌疑 | MEDIUM |

**严重级别枚举**:

| severity | 前端弹窗样式 |
|---|---|
| `CRITICAL` | 红色闪烁边框 + 声音 + Browser Notification |
| `HIGH` | 橙色弹窗 + 声音 |
| `MEDIUM` | 黄色通知条 |
| `LOW` | 蓝色信息条 |

#### A-4: bilibili.danmaku.hotwords（热词统计）

```json
{
  "video_id": "BV1xx411c7mD",
  "keyword": "退钱",
  "frequency": 156,
  "sentiment_avg": 0.1234,
  "is_negative_trend": true,
  "window_start": 1716396332000,
  "window_end": 1716396342000
}
```

> 时间字段为epoch毫秒（Long类型），前端展示需转换为本地时间。

### 附录B: 模块4.1 MySQL实时表完整Schema

> 以下6张表的DDL位于 `collector/sql/init_realtime_tables.sql`，已在模块4.1中创建完成。

#### B-1: rt_dpm_stats

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `video_id` | VARCHAR(32) NOT NULL | |
| `video_title` | VARCHAR(256) NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `dpm` | INT NOT NULL | 每分钟弹幕数 |
| `unique_senders` | INT NOT NULL DEFAULT 0 | 去重发送者数 |
| `avg_video_time` | DECIMAL(8,2) NOT NULL DEFAULT 0.00 | |
| `window_start` | DATETIME(3) NOT NULL | |
| `window_end` | DATETIME(3) NOT NULL | |
| `created_at` | DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) | |

索引: `idx_video_window (video_id, window_end)`, `idx_partition_window (video_partition, window_end)`, `idx_dpm (dpm DESC)`

#### B-2: rt_sentiment_dist

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `video_id` | VARCHAR(32) NOT NULL | |
| `video_title` | VARCHAR(256) NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | |
| `positive_count` | INT NOT NULL DEFAULT 0 | |
| `neutral_count` | INT NOT NULL DEFAULT 0 | |
| `negative_count` | INT NOT NULL DEFAULT 0 | |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `neutral_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `sentiment_index` | DECIMAL(6,2) NOT NULL DEFAULT 50.00 | 综合情感指数0-100 |
| `aggressive_count` | INT NOT NULL DEFAULT 0 | |
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `video_time_start` | DECIMAL(8,2) NULL | |
| `video_time_end` | DECIMAL(8,2) NULL | |
| `window_start` | DATETIME(3) NOT NULL | |
| `window_end` | DATETIME(3) NOT NULL | |
| `window_type` | VARCHAR(16) NOT NULL | 10s / 30s / 5min |
| `created_at` | DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) | |

索引: `idx_video_window (video_id, window_end)`, `idx_up_window (up_id, window_end)`, `idx_negative_ratio (negative_ratio DESC)`, `idx_sentiment_index (sentiment_index)`

#### B-3: rt_hotwords

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `video_id` | VARCHAR(32) NOT NULL | ALL=全平台 |
| `video_partition` | VARCHAR(64) NOT NULL DEFAULT 'ALL' | |
| `keyword` | VARCHAR(64) NOT NULL | |
| `frequency` | INT NOT NULL DEFAULT 0 | |
| `sentiment_avg` | DECIMAL(5,4) NOT NULL DEFAULT 0.5000 | |
| `is_negative_trend` | TINYINT(1) NOT NULL DEFAULT 0 | |
| `window_start` | DATETIME(3) NOT NULL | |
| `window_end` | DATETIME(3) NOT NULL | |
| `created_at` | DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) | |

索引: `idx_video_window (video_id, window_end)`, `idx_keyword_freq (keyword, frequency DESC)`, `idx_partition_window (video_partition, window_end)`

#### B-4: rt_alarm_events

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `alarm_id` | VARCHAR(64) NOT NULL UNIQUE | |
| `alarm_type` | VARCHAR(32) NOT NULL | SENTIMENT_CRASH/DPM_SPIKE/AGGRESSIVE_SURGE/SENSITIVE_CLUSTER/WATER_ARMY |
| `video_id` | VARCHAR(32) NOT NULL | |
| `video_title` | VARCHAR(256) NOT NULL | |
| `video_partition` | VARCHAR(64) NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `severity` | VARCHAR(16) NOT NULL | CRITICAL/HIGH/MEDIUM/LOW |
| `alarm_time` | DATETIME(3) NOT NULL | |
| `trigger_condition` | VARCHAR(256) NOT NULL | |
| `trigger_value_json` | TEXT NOT NULL | JSON: {negative_ratio, positive_ratio, dpm, baseline_dpm} |
| `video_time_start` | DECIMAL(8,2) NULL | |
| `video_time_end` | DECIMAL(8,2) NULL | |
| `sample_danmaku_json` | TEXT NULL | JSON数组 |
| `top_keywords_json` | TEXT NULL | JSON数组 |
| `estimated_audience` | INT NULL | |
| `is_notified` | TINYINT(1) NOT NULL DEFAULT 0 | |
| `is_handled` | TINYINT(1) NOT NULL DEFAULT 0 | 0=未处理 1=处理中 2=已处理 |
| `handled_by` | VARCHAR(64) NULL | |
| `handled_at` | DATETIME(3) NULL | |
| `handle_note` | TEXT NULL | |
| `created_at` | DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) | |

索引: `idx_video (video_id)`, `idx_up (up_id)`, `idx_severity_time (severity, alarm_time)`, `idx_handled (is_handled, alarm_time)`

#### B-5: rt_up_sentiment_index

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `video_count` | INT NOT NULL DEFAULT 1 | |
| `total_danmaku` | INT NOT NULL DEFAULT 0 | |
| `satisfaction_score` | DECIMAL(5,2) NOT NULL DEFAULT 50.00 | 0-100 |
| `positive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.5000 | |
| `negative_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `aggressive_ratio` | DECIMAL(5,4) NOT NULL DEFAULT 0.0000 | |
| `trend_direction` | VARCHAR(8) NOT NULL DEFAULT 'STABLE' | RISING/FALLING/STABLE |
| `window_start` | DATETIME(3) NOT NULL | |
| `window_end` | DATETIME(3) NOT NULL | |
| `created_at` | DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) | |

索引: `idx_up_window (up_id, window_end)`, `idx_satisfaction (satisfaction_score DESC)`

#### B-6: rt_water_army_suspect

| 列名 | 类型 | 说明 |
|---|---|---|
| `id` | BIGINT AUTO_INCREMENT PK | |
| `video_id` | VARCHAR(32) NOT NULL | |
| `video_title` | VARCHAR(256) NOT NULL | |
| `up_id` | BIGINT NOT NULL | |
| `up_name` | VARCHAR(64) NOT NULL | |
| `total_danmaku` | INT NOT NULL | |
| `unique_text_count` | INT NOT NULL | |
| `duplicate_ratio` | DECIMAL(5,4) NOT NULL | |
| `unique_sender_count` | INT NOT NULL | |
| `sender_dedup_ratio` | DECIMAL(5,4) NOT NULL | |
| `suspect_level` | VARCHAR(16) NOT NULL | HIGH/MEDIUM/LOW/NONE |
| `suspect_reason` | VARCHAR(256) NULL | |
| `window_start` | DATETIME(3) NOT NULL | |
| `window_end` | DATETIME(3) NOT NULL | |
| `created_at` | DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) | |

索引: `idx_video_window (video_id, window_end)`, `idx_suspect_level (suspect_level, window_end)`

### 附录C: 模块4.1+4.2源码文件索引

| 文件路径 (collector/) | 说明 |
|---|---|
| `bilibili_crawler/main.py` | Python 爬虫 CLI 入口（--bv / --bv-list / --partition） |
| `bilibili_crawler/danmaku.py` | 弹幕 XML 拉取 + JSON 序列化 |
| `bilibili_crawler/kafka_writer.py` | Kafka 生产者封装 |
| `bilibili_crawler/api_client.py` | HTTP 客户端（限速/UA轮换/重试） |
| `bilibili-common/.../model/Danmaku.scala` | 原始弹幕数据模型（18字段） |
| `bilibili-common/.../model/NlpResult.scala` | NLP结果 + EnrichedDanmaku模型 |
| `bilibili-common/.../model/Alarm.scala` | 报警模型 + TriggerValue + 类型常量 |
| `bilibili-common/.../model/WindowResult.scala` | 6种窗口聚合结果模型 |
| `bilibili-common/.../config/AppConfig.scala` | 全局配置（Kafka/MySQL/窗口/报警阈值） |
| `bilibili-common/.../parser/DanmakuParser.scala` | JSON解析 + 弹幕池过滤 |
| `bilibili-common/.../preprocess/TextPreprocessor.scala` | 文本预处理（全半角/表情/去噪） |
| `bilibili-spark/.../BilibiliOpinionStreaming.scala` | Spark Streaming主入口（5路流分叉） |
| `bilibili-spark/.../nlp/NlpPipeline.scala` | Scala→Python NLP管线 |
| `bilibili-spark/.../aggregation/WindowAggregator.scala` | 5路窗口聚合器 |
| `bilibili-spark/.../aggregation/MetricsCalculator.scala` | 指标计算逻辑 |
| `bilibili-spark/.../alarm/AnomalyDetector.scala` | 5种异常检测算法 |
| `bilibili-spark/.../alarm/AlarmGenerator.scala` | 报警生成→MySQL+Kafka |
| `bilibili-spark/.../util/KafkaUtils.scala` | Kafka消费者/生产者工具 |
| `bilibili-spark/.../util/MySQLUtils.scala` | MySQL 6表批量写入工具 |
| `bilibili-spark/.../fault/FaultTolerance.scala` | 容错恢复Worker |
| `bilibili-spark/.../python/nlp_worker.py` | Python NLP Worker入口 |
| `bilibili-spark/.../python/sentiment.py` | 情感三分类模型 |
| `bilibili-spark/.../python/segmenter.py` | jieba分词 |
| `bilibili-spark/.../python/keywords.py` | 关键词提取 |
| `bilibili-spark/.../python/aggression.py` | 攻击性检测 |
| `bilibili-generator/.../generator/DanmakuDataGenerator.scala` | 模拟弹幕数据生成器 — Kafka 模式（开发测试用） |
| `bilibili-generator/.../generator/LocalTestGenerator.scala` | 模拟弹幕数据生成器 — 本地文件模式（无需 Kafka） |
| `sql/init_realtime_tables.sql` | 6张实时表DDL |
| `kafka/config/` | Kafka集群配置 |
| `kafka/scripts/` | Kafka运维脚本 |

### 附录D: 模块4.3 Flask项目结构（实际实现）

```
backend/
├── app.py                          # Flask应用工厂 + 蓝图注册 + CORS/JWT/SocketIO
├── config.py                       # 三库配置 + JWT + 限流 + 缓存
├── db.py                           # DBUtils 连接池 (bilibili_mgmt/rt/offline 三库)
├── decorators.py                   # @require_auth (JWT) + @require_permission (RBAC)
├── init_mgmt_db.sql                # 管理库完整 DDL + 初始数据
├── requirements.txt                # Flask 2.3 + gevent + DBUtils + bcrypt
├── blueprints/
│   ├── auth.py                     # POST /login, /refresh, GET /me  ✅
│   ├── realtime.py                 # /api/v1/opinion/realtime/*      🔸 占位
│   ├── offline.py                  # /api/v1/opinion/offline/*       🔸 占位
│   ├── recommend.py                # /api/v1/opinion/recommend/*     🔸 占位
│   └── admin.py                    # 用户CRUD + 角色列表 + 审计日志   ✅
└── services/
    ├── auth_service.py             # bcrypt + JWT 生成/刷新 + 用户创建 ✅
    └── opinion_service.py          # UP 数据隔离 + 短缓存结构          🔸 占位
```

> **说明**：蓝色打印 ✅ 的文件已完成并可用；🔸 占位的文件等队友B提供 rt_* 和 opinion_* 表 DDL 后补全 SQL 查询。
>
> 默认 ADMIN 账号: `admin` / `admin123`
> 管理库 `bilibili_mgmt` 完全由模块4.3掌控，不依赖队友模块。

---

> **文档结束** — 本文档基于BRD V1.0和collector项目实际代码整理，版本 V2.1。
>
> 模块4.1+4.2源码位置: `collector/` (bilibili_crawler + bilibili-common + bilibili-spark + bilibili-generator)
> 模块4.3源码位置: `backend/` (Flask API)
>
> 如有疑问请联系项目技术负责人。
