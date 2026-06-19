# CLAUDE.md — B站弹幕情感分析与舆情监控平台

> **角色定位**: 项目管理者/集成调试者，负责整合四个模块并验证全链路功能。
> **最后全面审查**: 2026-06-19

## 一、项目概况

基于实时弹幕流的B站视频情感分析与舆情监控平台。四模块六层架构：

```
B站API → Kafka → Spark Streaming(batch=2s) → NLP(jieba+SnowNLP)
  → MySQL(6实时表+9离线表) → Flask REST API(16端点+WebSocket) → Vue 3大屏
```

- **GitHub**: https://github.com/lsaku1153-crypto/BilibiliBarrage
- **分支**: main (clean)
- **权威设计文档**: `B站弹幕情感分析与舆情监控平台_详细设计说明书_V1.0.md`

## 二、本机环境

| 工具 | 版本 | 路径 | 备注 |
|---|---|---|---|
| Java | OpenJDK 11.0.31 | `C:\Users\Lojely\.jdks\ms-11.0.31` | Git Bash用 `/c/Users/Lojely/.jdks/ms-11.0.31` |
| Spark | 3.3.1 Hadoop3/Scala2.13 | `D:\Spark\spark-3.3.1-bin-hadoop3-scala2.13` | 本地模式可用 |
| Maven | 3.9.6 | `C:\Users\Lojely\.m2\wrapper\dists\apache-maven-3.9.6-bin\3311e1d4\apache-maven-3.9.6` | 包装器安装 |
| MySQL | 8.0 | `D:\MySQL\MySQL Server 8.0` 服务名 MySQL80 | root / 123456 |
| Python | 3.11.7 | 项目 `.venv` (D:\study2\Bilibili\.venv\Scripts\python.exe) | ✅ 依赖已装 |
| Kafka | — | — | ❌ 未安装，实时模块无法联调 |
| Node.js | v24.15.0 | 系统PATH | ✅ 已安装，前端可构建 |

**重要**: Git Bash 中所有命令须用完整绝对路径，简写命令（java/mvn/python/mysql）不可用。

## 三、各模块详细状态

### 模块 4.1 — 数据采集与接入 (`collector/`) 队友A

| 子模块 | 语言 | 文件数 | 编译 | 用途 |
|---|---|---|---|---|
| `bilibili-common` | Scala | 7 | ✅ JAR已存在 | 公共模型(Danmaku/NlpResult/Alarm/WindowResult)、配置(AppConfig)、解析器、预处理器 |
| `bilibili-generator` | Scala | 2 | — | ~~已废弃~~ 数据源切为爬虫 (2026-06-18) |
| `bilibili_crawler` | Python | 11 | N/A (纯脚本) | 从B站API爬取真实弹幕→Kafka |
| `kafka/` | Shell | 4 | N/A | Kafka topic创建/检查脚本 (5 topics, 124分区) |
| `scripts/` | Python | 2 | N/A | 清理脚本 (Kafka topic清空 + MySQL表清空) |
| `sql/` | SQL | 1 | N/A | 6张实时表DDL |

**环境需求**: Kafka集群 (192.168.88.134:9092 按配置文件), Python依赖 (requests, lxml, kafka-python), MySQL

**bilibili-common 数据模型** (7个Scala文件):
- `Danmaku.scala` — 29字段原始弹幕case class (对应BRD 4.1.2.1)
- `NlpResult.scala` — 33字段NLP结果 + EnrichedDanmaku聚合体
- `Alarm.scala` — 报警事件 + 5种报警类型常量
- `WindowResult.scala` — 6种窗口聚合结果类型 (DpmResult/SentimentDistResult/HotWordsResult/UpSatisfactionResult/WaterArmySuspect/PartitionStat)
- `AppConfig.scala` — 全局配置 (环境变量 > JVM属性 > properties文件 > 默认值)
- `DanmakuParser.scala` — JSON解析+验证 (BV号格式/danmaku_mode范围/文本长度)
- `TextPreprocessor.scala` — 文本清洗 (全半角/URL/emoji/重复字符)

### 模块 4.2 实时 — Spark Streaming (`collector/bilibili-spark/`) 队友B

**源文件**: 9 Scala + 7 Python NLP = 16个

| 层 | Scala文件 | 职责 |
|---|---|---|
| 入口 | `BilibiliOpinionStreaming.scala` | Kafka DirectStream→NLP→5窗口聚合→MySQL/Kafka输出 |
| 聚合 | `WindowAggregator.scala` + `MetricsCalculator.scala` | 5条DStream窗口 + 12项BRD指标 |
| NLP桥接 | `NlpPipeline.scala` | ProcessBuilder pipe到Python子进程(stdin/stdout JSON lines) |
| 异常 | `AnomalyDetector.scala` + `AlarmGenerator.scala` | 5种报警检测→MySQL+Kafka alarm topic |
| 容错 | `FaultTolerance.scala` | 4层容错(内存重试→SQLite缓冲→后台恢复→死信队列) |
| I/O | `KafkaUtils.scala` + `MySQLUtils.scala` | DirectStream创建+批量INSERT(500行/批) |

**Python NLP文件**: nlp_worker.py(主入口stdin/stdout), sentiment.py(SnowNLP三分类), segmenter.py(jieba分词), preprocess.py(文本清洗), keywords.py(TF+TextRank), aggression.py(攻击性+敏感词检测), config.py(停用词/攻击词库/jieba自定义词典)

**5条窗口流**:

| 流 | 窗口 | 滑动 | 输出表 | 核心指标 |
|---|---|---|---|---|
| A: DPM | 60s | 2s | rt_dpm_stats | 每分钟弹幕数+去重发送者 |
| B: 情感分布 | 30s | 5s | rt_sentiment_dist | 正/中/负占比+攻击性比+情感指数 |
| C: 热词 | 10s | 2s | rt_hotwords | Top-20热词+情感倾向 |
| D: 异常检测 | 10s | 2s | rt_alarm_events | 5种报警类型 |
| E: UP+水军+分区 | 300s | 30s | rt_up_sentiment_index + rt_water_army_suspect | 满意度+水军嫌疑 |

**5种报警类型**: SENTIMENT_CRASH(负面>0.60, 环比×2), DPM_SPIKE(>baseline×5), AGGRESSIVE_SURGE(>0.30), SENSITIVE_CLUSTER(敏感词≥5种), WATER_ARMY(重复率>0.40)

**环境需求**: Kafka + MySQL + Python虚拟环境(jieba + snownlp) + Spark集群(YARN或local[*])

**当前状态**: JAR已编译 (target/有bilibili-spark-1.0.0-jar-with-dependencies.jar)，但本机缺Kafka无法运行。配置指向VM (192.168.88.134)，本地运行需覆盖。

**编译**: 直接 `mvn compile -pl bilibili-spark -am` 即可（`-am` 自动编译上游 bilibili-common）。不需要 `mvn install`。

### 模块 4.2 离线 — SparkSQL (`spark/`) 队友B

**源文件**: 3 (common) + 11 (engine) = 14个Scala文件

| 组件 | 文件 | 职责 |
|---|---|---|
| 配置 | `OfflineConfig.scala` | 26个配置项 (MySQL/Kafka/Spark/ALS/健康度阈值/排行榜权重/用户画像阈值) |
| 模型 | `OfflineModels.scala` | 9个case class对应9张离线表 |
| 工具 | `MySQLWriter.scala` | read/readForDate/write/writeHybrid (先DELETE旧数据再INSERT) |
| 基类 | `OfflineTask.scala` | 抽象基类 (yesterday/daysAgo/healthLevel/churnRiskLevel辅助方法) |
| 调度器 | `BilibiliOfflineScheduler.scala` | 串行执行9任务 (03:00→06:30)，可选日期参数，默认T-1 |

**9个T+1任务**:

| # | 时间 | 任务类 | 输入表 | 输出表 |
|---|---|---|---|---|
| 1 | 03:00 | OpinionTrendTask | rt_sentiment_dist, rt_dpm_stats | opinion_trend_history |
| 2 | 03:30 | UpHealthTask | rt_up_sentiment_index, rt_dpm_stats | up_health_daily |
| 3 | 04:00 | WordcloudTask | rt_hotwords | wordcloud_daily (VIDEO/PARTITION/GLOBAL三级) |
| 4 | 04:30 | EngagementLinkTask | rt_sentiment_dist + mock视频互动数据 | danmaku_engagement_link |
| 5 | 05:00 | ChurnRiskTask | up_health_daily (当天即时评估) | up_churn_risk |
| 6 | 05:30 | PartitionRankingTask | opinion_trend_history | partition_ranking_daily |
| 7 | 06:00 | AlsRecommendationTask | opinion_trend_history | offline_opinion_recommendation |
| 8 | 06:15 | HybridRecommendTask | offline_opinion_recommendation + rt_dpm_stats | hybrid_opinion_recommend |
| 9 | 06:30 | UserProfileTask | Kafka nlp_result (fallback: rt_sentiment_dist) | user_activity_profile |

**ALS推荐算法**: rank=50, iter=20, λ=0.1。混合融合: final_score = 0.5×ALS + 0.3×DPM_HEAT + 0.2×PARTITION_MATCH。MMR多样性打散: λ=0.5。

**编译状态**: ✅ 已编译通过，fat JAR可用 (55MB, 2026-06-19 重编译)

**运行状态**: ✅ 9个任务均可正常运行，列名兼容性已确认（Spark JDBC/MySQL驱动自动适配camelCase→snake_case）。**重要**: 源码修改后必须 `mvn package -DskipTests` 重新打包 JAR，否则运行的是旧逻辑。

### 模块 4.3 — 后端API (`backend/`) 队友C

**源文件**: 17个Python文件 + 2个SQL初始化脚本

| 层 | 文件 | 说明 |
|---|---|---|
| 入口 | `app.py` | Flask工厂(create_app), CORS/限流(Limiter)/5蓝图/SocketIO(gevent)，Talisman仅生产环境 |
| 配置 | `config.py` | 三库连接池参数, JWT 2h/7d, 限流200/min, 短缓存2s TTL |
| 数据库 | `db.py` | 3个DBUtils.PooledDB单例(mgmt/rt/offline), PyMySQL DictCursor |
| 认证 | `decorators.py` | @require_auth(JWT HS256) + @require_permission(三表JOIN RBAC) |
| 蓝图 | 5个文件 | auth(3端点), admin(6端点), realtime(7端点), offline(7端点), recommend(2端点) |
| 服务 | `auth_service.py` | bcrypt密码, JWT签发/刷新, 用户CRUD |
| 服务 | `opinion_service.py` | 16个查询方法, ~450行, UP隔离, sort_by白名单, 2s短缓存, 分页 |
| 测试 | `smoke_test.py` | Flask→三库连接→JWT登录→单端点查询 (覆盖1/16端点) |
| DDL | `init_mgmt_db.sql` | 管理库6张表 + 初始数据 (admin/admin123) |
| DDL | `init_opinion_db.sql` | 15张表完整DDL + Mock数据 |
| 文档 | `模块CD接口文档.md` | 25个API端点完整规范 |

**API端点矩阵 (25个)**:

| 分类 | 端点 | 权限 | UP隔离 | 缓存 |
|---|---|---|---|---|
| 认证 | POST /login, POST /refresh, GET /me | — | — | — |
| 实时 | /realtime/sentiment | sentiment:view | ✅ | 2s |
| 实时 | /realtime/dpm | video:view | ✅ | 2s |
| 实时 | /realtime/hotwords | video:view | ✅ | 2s |
| 实时 | /realtime/alarms | alarm:receive | ✅ | — |
| 实时 | /realtime/up-index | video:view | ✅ | 2s |
| 实时 | /realtime/hot-videos | video:view_all | — | 2s |
| 实时 | /realtime/water-army | video:view_all | — | 2s |
| 离线 | /offline/trend | report:view | ✅ | — |
| 离线 | /offline/up-health | report:view | ✅ | — |
| 离线 | /offline/wordcloud | report:view | ✅ | 2s |
| 离线 | /offline/engagement-link | report:view_all | ✅ | — |
| 离线 | /offline/churn-risk | report:view_all | ✅ | — |
| 离线 | /offline/partition-ranking | report:view_all | — | 2s |
| 离线 | /offline/user-profile | report:view_all | — | — |
| 推荐 | /recommend/videos | recommend:view | ✅ | 2s |
| 推荐 | /recommend/similar-opinion | recommend:view | ✅ | — |
| 管理 | /admin/users CRUD | user:manage | — | — |
| 管理 | /admin/roles | role:read | — | — |
| 管理 | /admin/audit-logs | audit:read | — | — |

**SQL正确性验证**: ✅ opinion_service.py中所有16个查询的列名与init_opinion_db.sql DDL 100%匹配，无列名错误。

**已知问题**:
1. `audit_logs` 表从未被写入 — 只有读端点，无自动审计日志记录
2. `smoke_test.py` 只测了1/16端点
3. UP隔离逻辑实现不一致 (有的用`_up_filter()`, 有的手动拼接)
4. 缓存dict无大小限制 (TTL短暂不影响)
5. COUNT查询用字符串替换拼接 (脆弱但功能正确)
6. `Talisman` 仅生产环境启用，开发模式跳过以避免拦截 CORS 头（见 Bug #16）

### 模块 4.4 — 前端 (`frontend/`) 队友D

**状态**: ✅ **已开发完成**。Vue 3 + Vite 6 + ECharts 5 + Element Plus + Pinia + Socket.IO Client。预期为 Vue 3 + ECharts 5 + Element Plus + Pinia + Socket.IO Client。

## 四、MySQL数据库现状

| 数据库 | 表数 | 数据 | 状态 |
|---|---|---|---|
| `bilibili_opinion` | 15 (6实时+9离线) | Mock数据 (3~10条/表) | ✅ 可用 |
| `bilibili_mgmt` | 6 (users/roles/permissions/...) | admin + 4角色 + 6权限 | ✅ 已初始化 |

初始化管理库:
```bash
"/d/MySQL/MySQL Server 8.0/bin/mysql.exe" -u root -p123456 < backend/init_mgmt_db.sql
```

## 五、Bug清单

### 已修复 (8个)

| # | 日期 | 位置 | 问题 | 修复 |
|---|---|---|---|---|
| 1 | 06-09 | `OfflineConfig.scala:44` | JDBC URL `characterEncoding=utf8mb4`→Java报Unsupported encoding | 改为 `UTF-8` |
| 2 | 06-09 | `bilibili-offline-common/pom.xml` | 缺少spark-core/spark-sql依赖→编译失败 | 补上provided scope |
| 3 | 06-02 | `init_mgmt_db.sql` + smoke_test | bcrypt hash不兼容+PowerShell $变量截断 | Python直连MySQL写入hash |

| 4 | 06-18 | `config.py` + `AnomalyDetector.scala` + `AppConfig.scala` | 报警检测永远不触发 | 填充25个敏感词 + 修复DPM基线死锁 + 降低9项阈值 |
| 13 | 06-19 | `opinion_service.py` + `axios.js` + `RecommendList.vue` | 推荐视频前端不显示（三层阻断） | MAX(rec_date)+baseURL绝对路径+DECIMAL→float+parseFloat |
| 14 | 06-19 | `opinion_service.py` + `RecommendList.vue` | `.toFixed is not a function` 前端报错 | PyMySQL DECIMAL→float + `Number()`→`parseFloat()` |
| 12 | 06-19 | `ChurnRiskTask.scala` + `opinion_service.py` + `blueprints/offline.py` + `OfflineReport.vue` + `Dashboard.vue` | UP流失风险0行（7日环比无历史数据） | 改为即时健康评估：health_score绝对值分级，去掉T-7 JOIN。⚠️ 修改后须重编译JAR |
| 16 | 06-19 | `backend/app.py` | 登录凭证无效 — Talisman中间件拦截CORS头，浏览器跨域预检失败 | CORS移到Talisman之前 + Talisman条件仅生产环境启用 |

> **运维教训 (2026-06-19)**: Bug #12 修改源码后运行 Spark 仍为 0 行，排查发现 JAR (06/16) 早于源码 (06/19)，**修改 Scala 源码后必须 `mvn package -DskipTests` 重新打包 fat JAR**，否则运行时加载的是旧逻辑。

### 已确认 — 非Bug (2个)

| 4b | 06-19 | Spark离线代码写入列名 | camelCase vs snake_case | Spark JDBC/MySQL驱动兼容，实际测试可正常写入 |
| # | 日期 | 表/模块 | 现状 | 说明 |
|---|---|---|---|
| 11 | 06-18 | `rt_alarm_events` + `bilibili.danmaku.alarm` | 0条 | 爬虫真实弹幕为正常评论，不含舆情攻击特征 |

### 待修复 — 关键 (0个)

| # | 问题 | 影响范围 | 根因 |
|---|---|---|---|

### 待修复 — 次要 (5个)

| # | 问题 | 位置 |
|---|---|---|
| 5 | `HybridRecommendTask`引用`negative_ratio`列但DataFrame中不存在 | HybridRecommendTask.scala:74 |
| 6 | `HybridRecommendTask`的`dpmMax`在空表时NPE | HybridRecommendTask.scala:42 |
| 7 | `UserProfileTask` fallback用`stat_date`过滤`rt_sentiment_dist`，但其他任务都用`window_start` | UserProfileTask.scala:142 |
| 8 | `collector/bilibili-common`未`mvn install`→`bilibili-spark`无法编译 | collector构建顺序 |
| 10 | `audit_logs`表从未写入 | backend整体 |

## 六、编译与运行命令速查

### Spark离线模块

```bash
export JAVA_HOME="/c/Users/Lojely/.jdks/ms-11.0.31"
export PATH="$JAVA_HOME/bin:$PATH"
MVN="/c/Users/Lojely/.m2/wrapper/dists/apache-maven-3.9.6-bin/3311e1d4/apache-maven-3.9.6/bin/mvn"

# 编译
cd spark && "$MVN" package -DskipTests -q

# 运行 (本地模式)
FAT_JAR="bilibili-offline-engine/target/bilibili-offline-engine-1.0.0-jar-with-dependencies.jar"
SPARK_JARS="D:/Spark/spark-3.3.1-bin-hadoop3-scala2.13/jars"
"$JAVA_HOME/bin/java" -Xmx2g \
  -Dmysql.host=127.0.0.1 -Dmysql.port=3306 \
  -Dmysql.database=bilibili_opinion -Dmysql.user=root -Dmysql.password=123456 \
  -cp ".;$FAT_JAR;$SPARK_JARS/*" \
  com.bilibili.opinion.offline.BilibiliOfflineScheduler 2026-06-08
```

### Collector模块

```bash
# 编译（-am 自动编译上游依赖 bilibili-common）
cd collector && "$MVN" compile -pl bilibili-spark -am -q

# 打包 fat JAR
cd collector && "$MVN" package -pl bilibili-spark -am -DskipTests -q

```

### Backend模块

```bash
cd backend

# 冒烟测试
../.venv/Scripts/python.exe smoke_test.py

# 启动Flask
export FLASK_APP="backend/app:create_app"
../.venv/Scripts/python.exe -m flask run --host=0.0.0.0 --port=5000

# 测试登录
curl -X POST http://127.0.0.1:5000/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin123"}'
```

## 七、关键文档索引

| 文档 | 路径 | 内容 |
|---|---|---|
| 业务需求 | `B站弹幕情感分析与舆情监控平台_BRD_V1.0.md` | BRD V1.0 |
| 详细设计 | `B站弹幕情感分析与舆情监控平台_详细设计说明书_V1.0.md` | C4四层架构 + 10模块设计 |
| AB接口 | `collector/模块AB接口文档.md` | 采集→Kafka→实时表 Schema |
| BC接口 | `spark/模块BC接口文档.md` | 离线表→后端API 数据契约 |
| CD接口 | `backend/模块CD接口文档.md` | 后端→前端 25个API规范 |
| 实时表DDL | `collector/sql/init_realtime_tables.sql` | 6张rt_*表定义 |
| 离线表DDL | `spark/sql/init_offline_tables.sql` | 9张opinion_*表定义 |
| 管理库DDL | `backend/init_mgmt_db.sql` | RBAC表+初始数据 |
| 全量DDL+Mock | `backend/init_opinion_db.sql` | 15张表DDL+Mock数据 |

## 八、技术约束

- **严禁使用**: Redis、Hadoop HDFS、Docker/K8s、Flink、Structured Streaming
- **数据库**: 只用 MySQL 8.0，不引入额外缓存中间件
- **流计算**: 只用 Spark Streaming DStream API (Scala 2.13.10)
- **后端**: page_size上限100, sort_by白名单防注入, UP角色SQL层隔离, 高频接口2s短缓存
- **默认账号**: `admin` / `admin123`
