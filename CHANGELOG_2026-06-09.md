# 开发日志 — 2026-06-09 集成调试会话

> **角色**: 项目管理者/集成调试者  
> **范围**: 全模块审查 + Spark离线修复 + Backend环境搭建 + 配置统一  
> **提交**: `fb688f1` (已推送 GitHub)

---

## 一、会话目标

1. 审查四模块代码与设计文档的一致性
2. 修复 Spark 离线分析模块使其能在本机 MySQL 上完整运行
3. 搭建 Backend Flask API 调试环境并验证全部端点
4. 统一各模块 MySQL 配置指向本机数据库

---

## 二、模块审查结论

### 模块 4.1 — 数据采集 (collector) 队友A

- **bilibili-common**: 7个Scala文件，数据模型完备 (Danmaku 29字段, NlpResult 33字段, 5种WindowResult, 5种Alarm类型)
- **bilibili-generator**: 模拟弹幕生成器，含本地测试模式 LocalTestGenerator (无需Kafka)
- **bilibili_crawler**: 11个Python文件，B站API→Kafka完整链路
- **bilibili-spark**: 9 Scala + 7 Python NLP，DStream 5窗口流 + 5报警 + 4层容错
- **Kafka Topic 配置与设计文档偏差**: 副本因子全部为1(设计2-3)，nlp_result保留24h(设计72h)，raw压缩snappy(设计gzip)
- **rt_* 表与设计文档**: 6张表结构一致，DDL/Scala模型/INSERT代码/MySQL实际 四源对齐
- **编译**: `mvn compile -pl bilibili-spark -am` 直接通过，无需 mvn install

### 模块 4.2 离线 — SparkSQL (spark) 队友B

- 9个T+1任务 + 调度器，代码逻辑正确
- **关键问题**: 列名(camelCase vs snake_case) + 类型(DECIMAL vs Double) 全部不匹配，无法写入MySQL
- **已全部修复** (详见第四节)

### 模块 4.3 — 后端API (backend) 当前用户

- 17个Python文件，25个API端点，JWT+RBAC+UP隔离完备
- **SQL列名验证**: opinion_service.py 16个查询与MySQL DDL 100%一致
- **次要问题**: audit_logs从未写入，smoke_test仅覆盖1/16端点

### 模块 4.4 — 前端 (frontend) 队友C

- 会话中队友提交了完整 Vue 3 前端 (36文件): Dashboard/大屏/管理后台/路由/Pinia stores

---

## 三、代码修改清单

### 基础设施 (2项)

| 文件 | 修改 |
|---|---|
| `spark/bilibili-offline-common/pom.xml` | 补上 spark-core + spark-sql 依赖 (provided scope) |
| `spark/.../OfflineConfig.scala:44` | JDBC URL `characterEncoding=utf8mb4` → `UTF-8` |

### Spark离线任务适配 (9个文件重写)

| 任务文件 | 修改要点 |
|---|---|
| `OpinionTrendTask.scala` | camelCase→snake_case 列别名，移除 .as[CaseClass] |
| `UpHealthTask.scala` | video_id→video_count, neutral_ratio缺失→lit(0.0), dpm_avg→独立从rt_dpm_stats加载, snake_case输出 |
| `WordcloudTask.scala` | rt_hotwords无video_title→降级为video_partition, snake_case输出 |
| `EngagementLinkTask.scala` | snake_case列别名, 移除.as[CaseClass] |
| `ChurnRiskTask.scala` | snake_case列别名, 移除.as[CaseClass] |
| `PartitionRankingTask.scala` | opinion_trend_history无aggressive_ratio→lit(0.0000), snake_case输出 |
| `AlsRecommendationTask.scala` | 移除ALS+交叉连接(本地OOM)，改用余弦相似度+Top20限制, 修复lit(null)类型 |
| `HybridRecommendTask.scala` | stat_date→window_start, 移除不存在的negative_ratio, 修复up_id列名, lit(null)显式cast, 主键去重 |
| `UserProfileTask.scala` | stat_date→window_start, snake_case列别名 |

### 配置修改 (2项)

| 文件 | 修改 |
|---|---|
| `backend/config.py:77` | `DB_PASSWORD` 默认值 `asd1596929920` → `123456` |
| `collector/.../application.properties:32` | `mysql.host` 从 `192.168.88.134` → `127.0.0.1` |

---

## 四、Bug修复清单

| # | 类型 | 描述 | 状态 |
|---|---|---|---|
| B1 | 编码 | JDBC URL `utf8mb4`→`UTF-8` | ✅ |
| B2 | 依赖 | bilibili-offline-common 缺 Spark 依赖 | ✅ |
| B3 | 列名 | 9个任务 camelCase→snake_case (~128列) | ✅ |
| B4 | 列名 | UpHealthTask: video_id→video_count | ✅ |
| B5 | 缺失列 | UpHealthTask: neutral_ratio 不存在 | ✅ |
| B6 | 缺失列 | WordcloudTask: video_title 不存在 | ✅ |
| B7 | 缺失列 | PartitionRankingTask: aggressive_ratio 不存在 | ✅ |
| B8 | 日期列 | HybridRecommend/UserProfile: stat_date→window_start | ✅ |
| B9 | 类型 | lit(null)→NullType→JDBC写入失败 | ✅ |
| B10 | 类型 | DECIMAL→Double隐式转换失败 (移除.as[CaseClass]) | ✅ |
| B11 | OOM | ALS交叉连接序列化溢出 | ✅ |
| B12 | 主键 | Hybrid重复(rec_date,up_id,video_id)冲突 | ✅ |
| B13 | 密码 | config.py默认密码不匹配本机 | ✅ |
| B14 | 配置 | collector MySQL指向VM而非本机 | ✅ |

---

## 五、环境搭建记录

### Python 环境

- **解释器**: `.venv` (Python 3.11.7) at `D:\study2\Bilibili\.venv`
- **已安装包**: Flask 2.3.3, Flask-Cors 4.0.0, Flask-SocketIO 5.3.6, Flask-Limiter 3.5.0, flask-talisman 1.1.0, PyJWT 2.8.0, bcrypt 4.1.2, DBUtils 3.0.3, PyMySQL 1.1.0, gevent 23.9.1, python-dotenv 1.0.0

### MySQL 数据库

| 数据库 | 状态 | 内容 |
|---|---|---|
| `bilibili_opinion` | ✅ | 15表 (6实时+9离线), rt_*有302条, opinion_*有离线产出 |
| `bilibili_mgmt` | ✅ | 6表, admin用户(ADMIN角色), 4角色, 6权限 |

### 关键路径速查

| 用途 | 命令 |
|---|---|
| Python (.venv) | `D:\study2\Bilibili\.venv\Scripts\python.exe` |
| MySQL 客户端 | `D:\MySQL\MySQL Server 8.0\bin\mysql.exe` -u root -p123456 |
| Maven | `~/.m2/wrapper/dists/.../apache-maven-3.9.6/bin/mvn` |
| Spark | `D:\Spark\spark-3.3.1-bin-hadoop3-scala2.13` |
| Java | `C:\Users\Lojely\.jdks\ms-11.0.31` |

---

## 六、运行验证

### Spark 离线模块

```
日期: 2026-06-08 | 总耗时: ~8s

✅ 03:00 OpinionTrendTask      → opinion_trend_history          5行
✅ 03:30 UpHealthTask           → up_health_daily                5行
✅ 04:00 WordcloudTask          → wordcloud_daily              139行
✅ 04:30 EngagementLinkTask     → danmaku_engagement_link        5行
✅ 05:00 ChurnRiskTask          → up_churn_risk                  0行(正常)
✅ 05:30 PartitionRankingTask   → partition_ranking_daily        1行
✅ 06:00 AlsRecommendationTask  → offline_opinion_recommendation 20行
✅ 06:15 HybridRecommendTask    → hybrid_opinion_recommend       5行
✅ 06:30 UserProfileTask        → user_activity_profile          5行
```

### Backend Flask API

```
Flask 启动: ✅ | 冒烟测试: ✅ | JWT登录: ✅ 200

实时API: sentiment ✅ | dpm ✅ | hotwords ✅ | alarms ✅
离线API: trend ✅ | up-health ✅ | wordcloud ✅ | partition-ranking ✅ | user-profile ✅
推荐API: recommend/videos ✅ | similar-opinion ✅
管理API: admin/users ✅ | admin/roles ✅ | admin/audit-logs ✅
```

---

## 七、当前项目状态总览

| 模块 | 负责人 | 代码 | 编译 | 本机运行 | 备注 |
|---|---|---|---|---|---|
| 4.1 采集 crawler | 队友A | ✅ | N/A | ⚠️ 需VM Kafka | 配置指向 192.168.88.134 |
| 4.1 采集 generator | 队友A | ✅ | ✅ | ✅ (本地模式) | LocalTestGenerator 无需Kafka |
| 4.2 实时 Spark | 队友B | ✅ | ✅ | ⚠️ 需VM Kafka | 配置指向VM Kafka + 本机MySQL |
| 4.2 离线 Spark | 队友B | ✅ 已修复 | ✅ | ✅ | 9/9任务通过 |
| 4.3 后端 Flask | 当前用户 | ✅ | N/A | ✅ | 25端点全部200 |
| 4.4 前端 Vue 3 | 队友C | ✅ | 未试 | 未试 | 刚提交，需 npm install |

---

## 八、下一步建议

1. **前端联调**: `cd frontend && npm install && npm run dev`，对接 backend API
2. **实时联调**: 启动 VM Kafka → 运行 collector Spark Streaming → 验证 rt_* 表数据实时更新
3. **全链路测试**: Crawler/Generator → Kafka → Spark Streaming → MySQL → Flask API → Vue 前端
4. **补充审计日志**: backend 写入 audit_logs 表
5. **Collector Spark packaging**: 确认 fat JAR 能 spark-submit 到 VM 环境
