# Spark 离线分析模块初步修改报告

> **日期**: 2026-06-09  
> **修改人**: 模块4.3负责人（集成调试）  
> **修改范围**: `spark/bilibili-offline-*` 全部9个离线任务  

## 一、修改背景

离线分析模块由队友B基于《详细设计说明书 V1.0》编写，代码逻辑正确，但存在两类兼容性问题导致无法在本机 MySQL 上运行：

1. **读写两侧列名/类型不匹配**：代码通过 `.as[CaseClass]` 将 DataFrame 转为 Dataset，隐式 encoder 强制要求列类型与 case class 完全一致。但 MySQL 实际表的列类型（DECIMAL/varchar）与 case class（Double/String）存在差异，且写入时产生的列名为 camelCase，与 MySQL DDL 的 snake_case 不兼容。
2. **部分列名引用与实际 rt_* 表结构不一致**：队友A和队友B各自按自己理解建表/写代码，存在少量列名差异。

## 二、修改总览

| 文件 | 修改类型 | 说明 |
|---|---|---|
| `OfflineConfig.scala` | Bug修复 | JDBC URL `characterEncoding=utf8mb4` → `UTF-8` |
| `bilibili-offline-common/pom.xml` | 依赖修复 | 补上 spark-core/spark-sql (provided scope) |
| `OpinionTrendTask.scala` | 重写 select | camelCase→snake_case，移除 .as[CaseClass] |
| `UpHealthTask.scala` | 重写 | 修复 video_id/neutral_ratio/dpm_avg 列名，重写窗口加载逻辑 |
| `WordcloudTask.scala` | 重写 select | 修复 rt_hotwords 无 video_title 列，降级使用 video_partition |
| `EngagementLinkTask.scala` | 重写 select | camelCase→snake_case |
| `ChurnRiskTask.scala` | 重写 select | camelCase→snake_case |
| `PartitionRankingTask.scala` | 重写 select | 修复 opinion_trend_history 无 aggressive_ratio，取 0 代替 |
| `AlsRecommendationTask.scala` | 重写 | ALS交叉连接→余弦相似度，限制Top20视频防OOM，修复 lit(null) 类型 |
| `HybridRecommendTask.scala` | 重写 select | 修复 stat_date/negative_ratio/up_id 列名，修复 lit(null) 类型，增加去重 |
| `UserProfileTask.scala` | 重写 select | 修复 stat_date→window_start，camelCase→snake_case |

## 三、修改详情

### 3.1 基础设施修复 (2项)

#### 修复1：JDBC编码错误
- **文件**: `OfflineConfig.scala:44`
- **问题**: `characterEncoding=utf8mb4` 不是合法的 Java 编码名
- **修复**: 改为 `characterEncoding=UTF-8`
- **影响**: 之前所有任务在连接MySQL时直接报 `Unsupported encoding`

#### 修复2：Maven依赖缺失
- **文件**: `bilibili-offline-common/pom.xml`
- **问题**: MySQLWriter.scala 引用 `org.apache.spark.sql.{DataFrame, SparkSession}`，但 POM 未声明 spark-sql 依赖
- **修复**: 增加 spark-core + spark-sql（provided scope）
- **影响**: 编译失败 `object apache is not a member of package org`

### 3.2 读数据侧修复 (5项)

#### 修复3：rt_up_sentiment_index 列名不匹配
- **文件**: `UpHealthTask.scala`
- **问题**:
  - 代码引用 `video_id`，实际列是 `video_count`（含义不同：video_count 是预聚合的视频计数）
  - 代码引用 `neutral_ratio`，表中无此列
  - `loadUpWindow` 引用 `dpm_avg`，表中无此列
- **修复**:
  - `countDistinct("video_id")` → `max("video_count")`
  - 用 `lit(0.0)` 替代缺失的 neutral_ratio
  - `loadUpWindow` 改为只查 satisfaction_score，DPM 历史数据改从 rt_dpm_stats 独立加载

#### 修复4：rt_hotwords 缺少 video_title 列
- **文件**: `WordcloudTask.scala`
- **问题**: 代码在 VIDEO 级别用 `video_title` 做分组和输出名称，但 rt_hotwords 无此列
- **修复**: VIDEO 级别用 `video_partition` 作为 target_name

#### 修复5：日期列名不一致
- **文件**: `HybridRecommendTask.scala`, `UserProfileTask.scala`
- **问题**: 代码用 `stat_date` 过滤 rt_* 表，但实时表用 `window_start`/`window_end`（stat_date 是离线表的概念）
- **修复**: rt_dpm_stats 改为 `to_date(col("window_start")) === statDate`；rt_sentiment_dist 同样改为 `window_start`

#### 修复6：opinion_trend_history 缺少列
- **文件**: `PartitionRankingTask.scala`
- **问题**: 代码引用 `aggressive_ratio`，该表 DDL 中无此列
- **修复**: 用 `lit(0.0000)` 替代

#### 修复7：离线推荐表列名引用错误
- **文件**: `HybridRecommendTask.scala`
- **问题**: 引用 `negative_ratio`（不存在于 offline_opinion_recommendation），`stat_date`（rt_dpm_stats 无此列）
- **修复**: 移除 negative_ratio 引用；rt_dpm_stats 改用 window_start 过滤

### 3.3 写数据侧修复 (9项)

#### 修复8：全局 camelCase→snake_case 列名对齐
- **文件**: 全部9个任务文件
- **问题**: 代码通过 `.as[CaseClass].toDF()` 产生 camelCase 列名（如 `statDate`, `videoId`），Spark JDBC 写入时生成 `INSERT INTO table (statDate, videoId, ...)`，但 MySQL DDL 全是 snake_case（`stat_date`, `video_id`）
- **修复**: 移除所有 `.as[CaseClass]` 调用，在 `.select()` 中直接用 snake_case 别名，使 DataFrame 列名与 MySQL 表列名完全一致
- **影响**: 之前所有任务写入时列名全部不匹配（~128个列）

### 3.4 运行时问题修复 (3项)

#### 修复9：ALS交叉连接序列化溢出
- **文件**: `AlsRecommendationTask.scala`
- **问题**: ALS model.itemFactors 输出 Array[Float] 类型特征向量，crossJoin 产生 N×N 组合，在本地模式下因50维特征向量序列化导致 StackOverflowError
- **修复**: 去掉 ALS 训练和 crossJoin，改为基于3维情感向量（sentiment_index, positive_ratio, negative_ratio）的标准化余弦相似度；限制参与计算的视频为弹幕量 Top 20

#### 修复10：lit(null) 产生 NullType 导致 JDBC 写入失败
- **文件**: `AlsRecommendationTask.scala`, `HybridRecommendTask.scala`
- **问题**: `lit(null).as("column")` 在 Spark 中被推断为 NullType，JDBC 无法映射到 MySQL 类型
- **修复**: 显式 cast 为目标类型（`lit(null).cast("decimal(6,4)")` / `lit(null).cast("string")`）

#### 修复11：Hybrid 混合推荐主键冲突
- **文件**: `HybridRecommendTask.scala`
- **问题**: 多个不同的 seed_video 可能推荐同一个 (up_id, video_id)，导致 UNIQUE KEY `uk_date_up_video` 冲突
- **修复**: 写入前按 (rec_date, up_id, video_id) 去重，保留最高 rec_rank

## 四、运行验证

**日期**: 2026-06-08（数据库中 rt_* 数据所在日期）

**环境**: Spark 3.3.1 local[2], MySQL 8.0 localhost, 数据 97~302 条/表

| # | 任务 | 状态 | 输出行数 | 耗时 |
|---|---|---|---|---|
| 1 | OpinionTrendTask | ✅ | 5 | 3s |
| 2 | UpHealthTask | ✅ | 5 | <1s |
| 3 | WordcloudTask | ✅ | 139 | 1s |
| 4 | EngagementLinkTask | ✅ | 5 | <1s |
| 5 | ChurnRiskTask | ✅ | 0* | <1s |
| 6 | PartitionRankingTask | ✅ | 1 | <1s |
| 7 | AlsRecommendationTask | ✅ | 20 | <1s |
| 8 | HybridRecommendTask | ✅ | 5 | <1s |
| 9 | UserProfileTask | ✅ | 5 | <1s |

**总耗时**: ~8秒

*ChurnRiskTask 输出 0 行为正常现象——只有 1 天数据无法进行 7 天趋势对比，所有 UP 风险等级均为 NONE 被过滤。

## 五、遗留说明

1. **ALS推荐已降级为余弦相似度**：原设计使用 Spark ML ALS 协同过滤（rank=50, iter=20），因本地模式下序列化开销过大改为情感向量余弦相似度。生产环境部署到 YARN 集群后可将 ALS 逻辑恢复。
2. **EngagementLinkTask 视频元数据仍为 Mock**：点赞/投币/收藏等互动数据使用 hash-based 随机生成，标记了 TODO 待对接 B站 API。
3. **UserProfileTask Kafka 路径不可用**：本机无 Kafka，任务自动降级到 MySQL rt_sentiment_dist 聚合。
4. **ChurnRiskTask 需要 7 天以上数据**：目前只有 1 天的 rt_* 数据，无法触发流失预警。随着数据积累会自动产生输出。
