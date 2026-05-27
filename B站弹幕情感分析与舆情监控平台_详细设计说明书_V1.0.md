# 🎯 基于实时弹幕流的B站热门视频情感分析与舆情监控平台 — 详细设计说明书

> **文档版本**：V1.0  
> **文档状态**：定稿  
> **创建日期**：2026-05-27  
> **作者**：舆情大数据架构团队  
> **对应BRD**：B站弹幕情感分析与舆情监控平台_BRD_V1.0.md  
> **密级**：内部机密  

---

## 📑 目录

1. [引言与设计总览](#1-引言与设计总览)
2. [C4 Level 1 — 系统上下文图](#2-c4-level-1--系统上下文图)
3. [C4 Level 2 — 容器架构图](#3-c4-level-2--容器架构图)
4. [C4 Level 3 — 组件架构图](#4-c4-level-3--组件架构图)
5. [C4 Level 4 — 代码级设计](#5-c4-level-4--代码级设计)
6. [模块一：📡 数据采集与接入层](#6-模块一-数据采集与接入层)
7. [模块二：📨 消息队列与流管道](#7-模块二-消息队列与流管道)
8. [模块三：⚡ 实时流计算引擎](#8-模块三-实时流计算引擎)
9. [模块四：🧠 NLP情感分析管线](#9-模块四-nlp情感分析管线)
10. [模块五：🚨 舆情异常检测与报警](#10-模块五-舆情异常检测与报警)
11. [模块六：🗄️ 数据持久化层](#11-模块六-数据持久化层)
12. [模块七：🔧 后端API服务层](#12-模块七-后端api服务层)
13. [模块八：📊 前端展示与舆情大屏](#13-模块八-前端展示与舆情大屏)
14. [模块九：📈 离线分析与推荐引擎](#14-模块九-离线分析与推荐引擎)
15. [模块十：🔐 安全与权限体系](#15-模块十-安全与权限体系)
16. [部署架构与运维设计](#16-部署架构与运维设计)
17. [附录：技术指标与配置](#17-附录技术指标与配置)

---

## 1. 引言与设计总览

### 1.1 文档目的

本详细设计说明书基于 **业务需求文档（BRD）V1.0** 和 **C4架构视图**，对 B站弹幕情感分析与舆情监控平台进行全面的技术设计。文档涵盖从系统上下文到代码级的四层 C4 架构视图，并对每个功能模块进行详细的技术方案设计。

### 1.2 设计原则

| 原则 | 说明 |
|---|---|
| **管道-过滤器架构** | 数据流经 Kafka 管道 → Spark Streaming 过滤器 → MySQL 存储 → API 服务，单向流动 |
| **关注点分离** | 采集/计算/存储/展示四层解耦，各层独立伸缩 |
| **弹性容错** | 每层均有降级和恢复机制，单点故障不影响全链路 |
| **技术栈统一** | 仅使用 Kafka + Spark Streaming (DStream) + Flask + Vue 3 + MySQL |

### 1.3 整体分层架构总览

```mermaid
graph TB
    subgraph L0["🔵 数据采集层 (Ingestion Layer)"]
        direction LR
        C1["📡 API采集器<br/>B站弹幕API"]
        C2["📡 API采集器<br/>B站弹幕API"]
        C3["📡 WebSocket<br/>模拟采集"]
    end

    subgraph L1["🟠 消息中间件层 (Messaging Layer)"]
        KF["📨 Apache Kafka<br/>node1:9092<br/>64分区 / 副本2"]
    end

    subgraph L2["🟢 实时计算层 (Stream Processing Layer)"]
        SS["⚡ Spark Streaming<br/>DStream API<br/>batch=2s"]
        NLP["🧠 NLP Worker Pool<br/>jieba + SnowNLP<br/>多进程并行"]
    end

    subgraph L3["🟣 持久化层 (Persistence Layer)"]
        direction LR
        RTDB["🗄️ 实时表<br/>rt_*"]
        OFFLINE_DB["🗄️ 离线表<br/>opinion_*"]
        MGMT_DB["🗄️ 管理表<br/>users/roles/audit"]
    end

    subgraph L4["🔴 服务层 (Service Layer)"]
        API["🔧 Flask REST API<br/>Python 3.12<br/>Gunicorn + Nginx"]
        WS["📢 WebSocket<br/>Flask-SocketIO"]
    end

    subgraph L5["🟡 展示层 (Presentation Layer)"]
        DASH["📊 舆情监控大屏<br/>Vue 3 + ECharts 5"]
        ADMIN["⚙️ 管理后台<br/>Vue 3 + Element Plus"]
    end

    C1 & C2 & C3 --> KF
    KF --> SS
    SS --> NLP
    NLP --> SS
    SS --> RTDB
    RTDB --> API
    OFFLINE_DB --> API
    MGMT_DB --> API
    API --> DASH
    API --> ADMIN
    WS --> DASH

    style L0 fill:#1565C0,stroke:#0D47A1,color:#fff
    style L1 fill:#FF6F00,stroke:#E65100,color:#fff
    style L2 fill:#2E7D32,stroke:#1B5E20,color:#fff
    style L3 fill:#6A1B9A,stroke:#4A148C,color:#fff
    style L4 fill:#C62828,stroke:#B71C1C,color:#fff
    style L5 fill:#F9A825,stroke:#F57F17,color:#000
```

### 1.4 颜色与图标图例

| 层级 | 色系 | 颜色代码 | 图标集 | 代表组件 |
|---|---|---|---|---|
| **数据采集层** | 🔵 深蓝 | `#1565C0` | 📡 | 弹幕采集器、API接入 |
| **消息中间件层** | 🟠 琥珀橙 | `#FF6F00` | 📨 | Kafka、消息管道 |
| **实时计算层** | 🟢 翠绿 | `#2E7D32` | ⚡🧠 | Spark Streaming、NLP |
| **持久化层** | 🟣 深紫 | `#6A1B9A` | 🗄️ | MySQL 实时/离线/管理表 |
| **服务层** | 🔴 深红 | `#C62828` | 🔧📢 | Flask API、WebSocket |
| **展示层** | 🟡 琥珀金 | `#F9A825` | 📊⚙️ | Vue大屏、管理后台 |
| **用户角色** | — | — | 👤👑 | UP主、Admin、Auditor、Operator |
| **报警/风险** | — | `#FF4757` | 🚨⚠ | 舆情报警、异常检测 |

---

## 2. C4 Level 1 — 系统上下文图

### 2.1 系统边界定义

本平台定位为 **B站弹幕舆情的实时监控与分析系统**，处于B站生态与运营团队之间的中间位置，从B站平台采集弹幕数据，经过实时NLP分析和离线挖掘，为四类用户角色提供舆情监控、预警和决策支持能力。

```mermaid
graph TB
    subgraph ExternalSystems["🌐 外部系统"]
        BilibiliAPI["📡 B站开放平台<br/>弹幕API / 视频元数据API"]
        BilibiliWS["🔌 B站弹幕WebSocket<br/>实时弹幕推送"]
    end

    subgraph System["🎯 B站弹幕情感分析与舆情监控平台"]
        Core["核心分析引擎"]
    end

    subgraph Users["👥 用户角色"]
        UP["👤 视频UP主<br/>查看自有视频舆情<br/>接收网暴预警"]
        Operator["📊 MCN运营经理<br/>旗下UP主舆情总览<br/>健康度评估"]
        Auditor["🛡️ 内容安全审核员<br/>全平台实时监控<br/>分级报警处置"]
        Admin["👑 系统管理员<br/>用户权限管理<br/>系统配置与审计"]
    end

    BilibiliAPI -->|"弹幕JSON数据<br/>50K~200K条/秒"| System
    BilibiliWS -->|"实时弹幕流<br/>增量推送"| System
    System -->|"舆情报警推送"| Auditor
    System -->|"情感曲线/预警"| UP
    System -->|"健康度报告/排行"| Operator
    System -->|"审计日志/系统状态"| Admin
    Admin -->|"配置管理/权限分配"| System

    style ExternalSystems fill:#37474F,stroke:#263238,color:#fff
    style System fill:#1A237E,stroke:#000,color:#fff
    style Users fill:#4A148C,stroke:#311B92,color:#fff
```

### 2.2 系统交互矩阵

| 外部实体 | 交互方向 | 数据/事件 | 协议/方式 | SLA |
|---|---|---|---|---|
| 📡 B站开放平台API | 入站 | 弹幕JSON、视频元数据 | HTTPS REST | 可用性 ≥ 99% |
| 🔌 B站弹幕WebSocket | 入站 | 实时弹幕流 | WSS | 延迟 ≤ 1s |
| 👤 UP主 | 出站 | 情感曲线、网暴预警 | HTTPS + WebSocket | 预警延迟 ≤ 10s |
| 📊 MCN运营经理 | 出站 | 健康度报告、排行榜 | HTTPS | 页面响应 ≤ 2s |
| 🛡️ 安全审核员 | 出站 | 分级报警弹窗 | WebSocket Push | 报警时效 ≤ 10s |
| 👑 系统管理员 | 双向 | 配置下发 + 审计日志 | HTTPS | 操作响应 ≤ 500ms |

---

## 3. C4 Level 2 — 容器架构图

### 3.1 容器拓扑

系统由 **7 个容器级组件** 构成，部署在同一个内网网段，通过 Kafka 和 MySQL 进行数据交换：

```mermaid
graph TB
    subgraph Containers["🏗️ 容器架构"]
        direction TB

        C1["📡 **弹幕采集服务**<br/>Python 3.12 多进程<br/>—<br/>多API Key轮换采集<br/>本地SQLite缓冲容错<br/>→ Kafka raw topic"]

        C2["📨 **Apache Kafka 集群**<br/>3 Broker / 5 Topic<br/>—<br/>bilibili.danmaku.raw (64分区)<br/>bilibili.danmaku.nlp_result (32分区)<br/>bilibili.danmaku.alarm (8分区)<br/>bilibili.video.meta (4分区)<br/>bilibili.danmaku.hotwords (16分区)"]

        C3["⚡ **Spark Streaming 引擎**<br/>Scala 2.13 / Spark 3.3.1<br/>—<br/>DStream batch=2s<br/>mapPartitions NLP管道<br/>多流窗口聚合<br/>→ Kafka + MySQL"]

        C4["🧠 **NLP Worker Pool**<br/>Python 多进程子进程<br/>—<br/>jieba分词 + 词性标注<br/>SnowNLP情感三分类<br/>攻击性/垃圾检测<br/>关键词TF/TextRank提取"]

        C5["🗄️ **MySQL 8.0 集群**<br/>主从架构 (1主2从)<br/>—<br/>实时监控表 (rt_*)<br/>离线分析结果表 (opinion_*)<br/>管理配置表 (users/roles/audit)"]

        C6["🔧 **Flask API 服务**<br/>Python 3.12 + Gunicorn<br/>—<br/>RESTful API 网关<br/>JWT认证 + RBAC鉴权<br/>WebSocket推送 (SocketIO)"]

        C7["📊 **Vue 3 前端应用**<br/>Nginx 静态资源服务<br/>—<br/>舆情监控大屏 (暗黑科技风)<br/>管理后台 (Element Plus)<br/>ECharts 5 可视化"]
    end

    C1 -->|"批量写入<br/>gzip压缩"| C2
    C2 -->|"DirectStream拉取<br/>每2秒一批"| C3
    C3 -->|"Pipe stdin<br/>批量文本"| C4
    C4 -->|"Pipe stdout<br/>NLP结果JSON"| C3
    C3 -->|"批量INSERT<br/>500行/批"| C5
    C5 -->|"连接池查询<br/>PyMySQL"| C6
    C6 -->|"REST JSON + WSS"| C7

    style C1 fill:#1565C0,stroke:#0D47A1,color:#fff
    style C2 fill:#FF6F00,stroke:#E65100,color:#fff
    style C3 fill:#2E7D32,stroke:#1B5E20,color:#fff
    style C4 fill:#00838F,stroke:#006064,color:#fff
    style C5 fill:#6A1B9A,stroke:#4A148C,color:#fff
    style C6 fill:#C62828,stroke:#B71C1C,color:#fff
    style C7 fill:#F9A825,stroke:#F57F17,color:#000
```

### 3.2 容器清单与技术规格

| 容器 | 技术栈 | 部署形态 | 端口 | 资源需求 |
|---|---|---|---|---|
| 📡 弹幕采集服务 | Python 3.12, aiohttp | 3 进程/节点 × 2 节点 | — | 4C8G × 2 |
| 📨 Kafka 集群 | Apache Kafka 3.x | 3 Broker 物理机 | 9092 | 8C32G × 3 |
| ⚡ Spark Streaming | Scala 2.13, Spark 3.3.1 | 5 Executor (YARN) | 4040/8080 | 8C32G × 5 |
| 🧠 NLP Worker Pool | Python 3.12, jieba, SnowNLP | 子进程 (随Spark启动) | — | 内嵌于Spark |
| 🗄️ MySQL | MySQL 8.0 | 1主2从 | 3306 | 16C64G × 3 |
| 🔧 Flask API | Python 3.12, Gunicorn | 4 Worker/节点 × 2 节点 | 5000 | 4C8G × 2 |
| 📊 Vue 前端 | Vue 3, Nginx | Nginx 静态托管 | 80/443 | 2C4G × 1 |

### 3.3 容器间数据流

```mermaid
sequenceDiagram
    participant Collector as "📡 采集器"
    participant Kafka as "📨 Kafka"
    participant Spark as "⚡ Spark Streaming"
    participant NLP as "🧠 NLP Worker"
    participant MySQL as "🗄️ MySQL"
    participant Flask as "🔧 Flask API"
    participant Vue as "📊 Vue大屏"

    Note over Collector,Kafka: 🔵 采集阶段 (延迟 ≤ 1s)
    Collector->>Kafka: danmaku JSON → bilibili.danmaku.raw

    Note over Kafka,Spark: 🟠 传输阶段 (延迟 ≤ 500ms)
    Kafka->>Spark: DirectStream 每2s拉取

    Note over Spark,NLP: 🟢 计算阶段 (延迟 ≤ 1.5s)
    Spark->>NLP: 弹幕文本 → Pipe stdin
    NLP-->>Spark: NLP结果JSON → Pipe stdout

    Note over Spark,MySQL: 🟣 写入阶段 (延迟 ≤ 200ms)
    Spark->>MySQL: 批量INSERT 实时结果表

    Note over MySQL,Vue: 🔴🟡 查询阶段 (延迟 ≤ 200ms)
    Vue->>Flask: GET /api/v1/opinion/realtime/sentiment
    Flask->>MySQL: SELECT查询
    MySQL-->>Flask: 结果集
    Flask-->>Vue: JSON响应 → ECharts渲染
```

---

## 4. C4 Level 3 — 组件架构图

### 4.1 📡 弹幕采集服务 — 组件图

```mermaid
graph TB
    subgraph CollectorSvc["📡 弹幕采集服务 (Python 3.12)"]
        direction TB

        subgraph Scheduler["⏰ 调度器"]
            SCH["TaskScheduler<br/>—<br/>管理采集任务生命周期<br/>视频池轮换 (5min/次)<br/>健康检查 + 自动恢复"]
        end

        subgraph FetcherPool["🔄 采集器池 (asyncio)"]
            F1["ApiFetcher_1<br/>API Key AK-001<br/>异步HTTP长连接"]
            F2["ApiFetcher_2<br/>API Key AK-002<br/>异步HTTP长连接"]
            F3["ApiFetcher_N<br/>API Key AK-00N<br/>异步HTTP长连接"]
        end

        subgraph Processor["⚙️ 数据处理器"]
            VAL["DataValidator<br/>—<br/>JSON schema校验<br/>字段完整性检查<br/>必填字段非空验证"]
            ENR["DataEnricher<br/>—<br/>补充采集时间戳<br/>UID→SHA256哈希<br/>视频元数据关联"]
        end

        subgraph KafkaSink["📤 Kafka发送器"]
            KP["KafkaProducer<br/>—<br/>异步批量发送<br/>batch.size=16KB<br/>linger.ms=50<br/>compression.type=gzip<br/>acks=1"]
            RETRY["RetryBuffer<br/>—<br/>发送失败重试队列<br/>最多3次退避重试<br/>100ms→500ms→2s<br/>→ 最终降级SQLite"]
        end

        subgraph Fallback["🛟 容错降级"]
            SQLITE["LocalSQLite<br/>—<br/>SQLite缓冲表<br/>后台恢复Worker<br/>每30s扫描重发<br/>24h过期死信队列"]
        end
    end

    SCH --> F1 & F2 & F3
    F1 & F2 & F3 --> VAL
    VAL -->|"✅ 有效"| ENR
    VAL -->|"❌ 无效"| DISCARD["🗑️ 丢弃+日志"]
    ENR --> KP
    KP -->|"✅ ACK"| SUCCESS["✅ 计数"]
    KP -->|"❌ 失败"| RETRY
    RETRY -->|"重试成功"| SUCCESS
    RETRY -->|"重试耗尽"| SQLITE
    SQLITE -->|"后台恢复"| KP

    style Scheduler fill:#1565C0,stroke:#0D47A1,color:#fff
    style FetcherPool fill:#1976D2,stroke:#1565C0,color:#fff
    style Processor fill:#0277BD,stroke:#01579B,color:#fff
    style KafkaSink fill:#FF6F00,stroke:#E65100,color:#fff
    style Fallback fill:#BF360C,stroke:#870000,color:#fff
```

### 4.2 ⚡ Spark Streaming 计算引擎 — 组件图

```mermaid
graph TB
    subgraph SparkEngine["⚡ Spark Streaming 实时计算引擎 (Scala 2.13 / Spark 3.3.1)"]
        direction TB

        subgraph Input["📥 输入层"]
            DS["KafkaDirectStream<br/>—<br/>topic: bilibili.danmaku.raw<br/>batch interval = 2s<br/>auto.offset.reset = latest<br/>enable.auto.commit = false"]
        end

        subgraph NLPPipe["🧠 NLP处理管线 (mapPartitions)"]
            P1["Step1: JsonParser<br/>JSON→Danmaku case class"]
            P2["Step2: TextCleaner<br/>全半角转换/去特殊字符<br/>表情→[EMOJI]占位符"]
            P3["Step3: NLP Bridge<br/>Pipe to Python子进程<br/>批量发送/接收"]
            P4["Step4: ResultMerger<br/>NLP结果+原始弹幕<br/>→ DanmakuResult"]
        end

        subgraph Windows["📊 多流窗口聚合"]
            direction TB
            W1["Stream A: DPM<br/>window(60s, 2s)<br/>mapToPair→reduceByKey<br/>→ rt_dpm_stats"]
            W2["Stream B: Sentiment<br/>window(30s, 5s)<br/>按情感标签计数<br/>→ rt_sentiment_dist"]
            W3["Stream C: HotWords<br/>window(10s, 2s)<br/>flatMap→countByValue<br/>→ rt_hotwords"]
            W4["Stream D: Alarm<br/>window(10s, 2s)<br/>异常规则匹配<br/>→ rt_alarm_events + Kafka"]
            W5["Stream E: WaterArmy<br/>window(30s, 10s)<br/>文本重复率+去重率<br/>→ rt_water_army_suspect"]
        end

        subgraph Output["📤 输出层"]
            OS1["KafkaSink<br/>→ nlp_result topic"]
            OS2["MySQLSink<br/>批量INSERT 500行/批<br/>HikariCP连接池"]
            OS3["Checkpoint<br/>HDFS本地路径<br/>WAL + exactly-once"]
        end
    end

    DS --> P1 --> P2 --> P3 --> P4
    P4 --> OS1
    P4 --> W1 & W2 & W3 & W5
    P4 --> W4
    W1 & W2 & W3 & W4 & W5 --> OS2
    W1 --> OS3

    style Input fill:#1565C0,stroke:#0D47A1,color:#fff
    style NLPPipe fill:#00838F,stroke:#006064,color:#fff
    style Windows fill:#2E7D32,stroke:#1B5E20,color:#fff
    style Output fill:#6A1B9A,stroke:#4A148C,color:#fff
```

### 4.3 🔧 Flask API 服务 — 组件图

```mermaid
graph TB
    subgraph FlaskAPI["🔧 Flask API 服务 (Python 3.12 + Gunicorn)"]
        direction TB

        subgraph Middleware["🔗 中间件层"]
            MW1["JwtAuthMiddleware<br/>—<br/>Bearer Token解析<br/>exp过期校验<br/>g.current_user注入"]
            MW2["RbacMiddleware<br/>—<br/>@require_permission装饰器<br/>权限码匹配检查<br/>资源级数据过滤<br/>(UP只能看自己的数据)"]
            MW3["AuditMiddleware<br/>—<br/>@after_request钩子<br/>记录操作类型+资源<br/>响应状态码+耗时"]
            MW4["RateLimitMiddleware<br/>—<br/>Flask-Limiter<br/>API: 100req/s per IP<br/>Login: 5次/min per IP"]
        end

        subgraph Blueprints["📋 蓝图路由"]
            B1["auth_bp<br/>/api/v1/auth/*<br/>login/refresh/logout/me"]
            B2["realtime_bp<br/>/api/v1/opinion/realtime/*<br/>sentiment/dpm/hotwords/alarms"]
            B3["offline_bp<br/>/api/v1/opinion/offline/*<br/>trend/health/wordcloud/ranking"]
            B4["recommend_bp<br/>/api/v1/opinion/recommend/*<br/>videos/similar-opinion"]
            B5["admin_bp<br/>/api/v1/admin/*<br/>users/roles/config/audit-logs"]
        end

        subgraph Services["⚙️ 服务层"]
            S1["AuthService<br/>bcrypt验证/JWT签发<br/>Refresh Token管理"]
            S2["OpinionService<br/>多条件组合查询<br/>分页排序/数据聚合"]
            S3["AlarmService<br/>报警轮询+WebSocket<br/>Push + 已读标记"]
            S4["ExportService<br/>CSV/Excel导出<br/>流式写入防OOM"]
        end

        subgraph DataAccess["🗄️ 数据访问层"]
            DAO1["MySQL Connection Pool<br/>PyMySQL + DBUtils<br/>pool_size=20"]
            DAO2["QueryBuilder<br/>动态SQL构建<br/>参数化查询防注入"]
            DAO3["WebSocketManager<br/>Flask-SocketIO<br/>房间/频道管理"]
        end
    end

    MW1 --> MW2 --> MW3 --> MW4
    MW4 --> B1 & B2 & B3 & B4 & B5
    B1 --> S1
    B2 --> S2 & S3
    B3 --> S2 & S4
    B4 --> S2
    B5 --> S1
    S1 & S2 & S3 & S4 --> DAO1 & DAO2
    S3 --> DAO3

    style Middleware fill:#BF360C,stroke:#870000,color:#fff
    style Blueprints fill:#C62828,stroke:#B71C1C,color:#fff
    style Services fill:#E53935,stroke:#C62828,color:#fff
    style DataAccess fill:#6A1B9A,stroke:#4A148C,color:#fff
```

### 4.4 📊 Vue 3 前端应用 — 组件图

```mermaid
graph TB
    subgraph VueApp["📊 Vue 3 前端应用"]
        direction TB

        subgraph Router["🧭 路由层"]
            R1["Router Guard<br/>beforeEach: 登录检查<br/>afterEach: 权限校验<br/>懒加载路由分包"]
        end

        subgraph Stores["🏪 状态管理 (Pinia)"]
            ST1["authStore<br/>token/user/role<br/>login/logout actions"]
            ST2["opinionStore<br/>实时情感/DPM/词云<br/>定时轮询刷新"]
            ST3["websocketStore<br/>连接/重连/心跳<br/>报警消息队列"]
        end

        subgraph Dashboard["📊 舆情监控大屏"]
            D1["Dashboard.vue<br/>大屏布局编排<br/>组件显隐控制"]
            D2["DpmLineChart.vue<br/>ECharts多系列折线<br/>2s增量刷新"]
            D3["SentimentPieChart.vue<br/>环形图+中心文字<br/>5s刷新"]
            D4["WordCloudChart.vue<br/>echarts-wordcloud<br/>2s刷新"]
            D5["SentimentHeatmap.vue<br/>视频时间轴热力图<br/>点击下钻弹幕列表"]
            D6["AlarmPanel.vue<br/>WebSocket报警弹窗<br/>分级颜色+音效"]
        end

        subgraph AdminPages["⚙️ 管理后台"]
            A1["UserManagement.vue<br/>CRUD表格+搜索"]
            A2["RoleManagement.vue<br/>角色权限矩阵编辑"]
            A3["AlarmConfig.vue<br/>报警阈值配置表单"]
            A4["OfflineReport.vue<br/>报表查询+导出"]
            A5["VideoDetail.vue<br/>视频舆情全维度视图"]
            A6["AuditLog.vue<br/>操作日志查询"]
        end

        subgraph Utils["🔧 工具层"]
            U1["axios.js<br/>baseURL+超时+拦截器<br/>JWT自动附加+过期刷新"]
            U2["websocket.js<br/>SocketIO客户端<br/>自动重连+心跳"]
        end
    end

    R1 --> D1 & A1 & A2 & A3 & A4 & A5 & A6
    D1 --> D2 & D3 & D4 & D5 & D6
    ST1 & ST2 & ST3 --> D1 & A1 & A2 & A3 & A4 & A5 & A6
    U1 --> ST1 & ST2
    U2 --> ST3

    style Router fill:#E65100,stroke:#BF360C,color:#fff
    style Stores fill:#F9A825,stroke:#F57F17,color:#000
    style Dashboard fill:#1A237E,stroke:#000,color:#fff
    style AdminPages fill:#37474F,stroke:#263238,color:#fff
    style Utils fill:#546E7A,stroke:#37474F,color:#fff
```

---

## 5. C4 Level 4 — 代码级设计

### 5.1 核心类图 — Spark Streaming 处理管线

```mermaid
classDiagram
    class DanmakuRaw {
        +String danmakuId
        +String videoId
        +String videoTitle
        +String videoPartition
        +Long upId
        +String upName
        +String danmakuText
        +Float videoTime
        +String sendTimestamp
        +String senderUidHash
        +Boolean senderIsVip
        +Int senderLevel
        +String collectTimestamp
    }

    class DanmakuNLPResult {
        +String danmakuId
        +String videoId
        +String sentimentLabel
        +Float positiveScore
        +Float neutralScore
        +Float negativeScore
        +List~String~ keywords
        +Boolean isAggressive
        +Boolean isSpam
        +Boolean containsSensitive
        +Long nlpLatencyMs
    }

    class DanmakuEnriched {
        +DanmakuRaw raw
        +DanmakuNLPResult nlp
        +Long processingTimestamp
    }

    class NLPPipeline {
        +process(JavaRDD~DanmakuRaw~): JavaRDD~DanmakuEnriched~
        -cleanText(String): String
        -batchPredict(List~String~): List~DanmakuNLPResult~
        -pipeToPython(Iterator~String~): Iterator~String~
    }

    class DPMStreamProcessor {
        +computeDPM(JavaPairDStream~String,DanmakuEnriched~): JavaPairDStream~String,Int~
        -windowDuration: Duration = 60s
        -slideDuration: Duration = 2s
    }

    class SentimentStreamProcessor {
        +computeSentimentDist(JavaPairDStream): JavaPairDStream
        -windowDuration: Duration = 30s
        -slideDuration: Duration = 5s
    }

    class AlarmDetector {
        +detectAnomaly(JavaDStream~DanmakuEnriched~): JavaDStream~AlarmEvent~
        -checkSentimentCrash(WindowData): Option~AlarmEvent~
        -checkDPMSpike(WindowData): Option~AlarmEvent~
        -checkAggressiveSurge(WindowData): Option~AlarmEvent~
        -checkWaterArmy(WindowData): Option~AlarmEvent~
    }

    class MySQLSink {
        +write(JavaRDD, String tableName): Unit
        -batchSize: Int = 500
        -connectionPool: HikariCP
    }

    class KafkaSource {
        +createStream(StreamingContext): JavaDStream~DanmakuRaw~
        -topics: Set = ["bilibili.danmaku.raw"]
        -kafkaParams: Map[String, String]
    }

    class BilibiliStreamingApp {
        +main(args: Array[String]): Unit
        -createContext(): StreamingContext
        -buildPipeline(JavaDStream): Unit
    }

    BilibiliStreamingApp --> KafkaSource
    BilibiliStreamingApp --> NLPPipeline
    BilibiliStreamingApp --> DPMStreamProcessor
    BilibiliStreamingApp --> SentimentStreamProcessor
    BilibiliStreamingApp --> AlarmDetector
    BilibiliStreamingApp --> MySQLSink

    KafkaSource --> DanmakuRaw
    NLPPipeline --> DanmakuRaw
    NLPPipeline --> DanmakuNLPResult
    DanmakuEnriched --> DanmakuRaw
    DanmakuEnriched --> DanmakuNLPResult
    DPMStreamProcessor --> DanmakuEnriched
    SentimentStreamProcessor --> DanmakuEnriched
    AlarmDetector --> DanmakuEnriched
```

### 5.2 核心类图 — Flask API 服务

```mermaid
classDiagram
    class User {
        +Int id
        +String username
        +String passwordHash
        +String displayName
        +String email
        +Long upId
        +Boolean isActive
        +List~Role~ roles
    }

    class Role {
        +Int id
        +String roleCode
        +String roleName
        +List~Permission~ permissions
    }

    class Permission {
        +Int id
        +String permCode
        +String permName
        +String resource
        +String action
    }

    class AuthService {
        +login(username, password): TokenPair
        +refreshToken(refreshToken): AccessToken
        +getCurrentUser(): User
        -generateJWT(user): String
        -verifyPassword(plain, hash): Boolean
    }

    class OpinionService {
        +getRealtimeSentiment(videoId, upId, params): PageResult
        +getRealtimeDPM(videoId, params): PageResult
        +getRealtimeHotwords(videoId, params): PageResult
        +getOfflineTrend(upId, dateRange): List~TrendData~
        +getUPHealth(upId, dateRange): List~HealthData~
        +getPartitionRanking(date): List~RankingData~
        -buildQuery(filters): String
        -enforceScopeFilter(user, baseQuery): String
    }

    class AlarmService {
        +pollNewAlarms(): List~AlarmEvent~
        +markNotified(alarmId): Boolean
        +pushToWebSocket(alarm): void
    }

    class require_auth {
        <<decorator>>
        +before_request(): void
        -decodeToken(): payload
        -injectCurrentUser(): void
    }

    class require_permission {
        <<decorator>>
        +before_request(permCode): void
        -checkPermission(user, permCode): Boolean
    }

    User "1" -- "*" Role
    Role "1" -- "*" Permission
    AuthService --> User
    OpinionService --> User
    require_auth --> AuthService
    require_permission --> User
```

### 5.3 关键代码片段

#### 5.3.1 Spark Streaming 主程序入口 (Scala)

```scala
// BilibiliStreamingApp.scala — 主程序入口
object BilibiliStreamingApp {
  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .setAppName("BilibiliDanmakuSentiment")
      .set("spark.streaming.stopGracefullyOnShutdown", "true")
      .set("spark.sql.adaptive.enabled", "true")

    val ssc = new StreamingContext(conf, Seconds(2))
    ssc.checkpoint("hdfs://node1:9000/spark/checkpoint/bilibili")

    val kafkaStream = KafkaSource.createStream(ssc)
    val enrichedStream = NLPPipeline.process(kafkaStream)

    enrichedStream.cache()

    DPMStreamProcessor.computeDPM(enrichedStream).foreachRDD { rdd =>
      MySQLSink.write(rdd, "rt_dpm_stats")
    }

    SentimentStreamProcessor.computeSentimentDist(enrichedStream).foreachRDD { rdd =>
      MySQLSink.write(rdd, "rt_sentiment_dist")
    }

    AlarmDetector.detectAnomaly(enrichedStream).foreachRDD { rdd =>
      MySQLSink.write(rdd, "rt_alarm_events")
      KafkaSink.send(rdd, "bilibili.danmaku.alarm")
    }

    ssc.start()
    ssc.awaitTermination()
  }
}
```

#### 5.3.2 JWT认证装饰器 (Python)

```python
# decorators.py — JWT认证 + RBAC鉴权装饰器
import functools
from flask import request, g, abort
import jwt

def require_auth(f):
    @functools.wraps(f)
    def decorated(*args, **kwargs):
        token = request.headers.get('Authorization', '').replace('Bearer ', '')
        if not token:
            abort(401, description='缺少认证Token')
        try:
            payload = jwt.decode(token, current_app.config['SECRET_KEY'], algorithms=['HS256'])
            g.current_user = {
                'user_id': payload['sub'],
                'username': payload['username'],
                'role': payload['role'],
                'up_id': payload.get('up_id'),
                'permissions': set(payload.get('permissions', []))
            }
        except jwt.ExpiredSignatureError:
            abort(401, description='Token已过期')
        except jwt.InvalidTokenError:
            abort(401, description='无效Token')
        return f(*args, **kwargs)
    return decorated

def require_permission(perm_code: str):
    def decorator(f):
        @functools.wraps(f)
        def decorated(*args, **kwargs):
            if perm_code not in g.current_user.get('permissions', set()):
                abort(403, description=f'权限不足: {perm_code}')
            return f(*args, **kwargs)
        return decorated
    return decorator
```

---

## 6. 模块一: 📡 数据采集与接入层

### 6.1 模块定位

| 属性 | 值 |
|---|---|
| **技术栈** | Python 3.12, aiohttp, asyncio |
| **部署形态** | 独立进程, 2 节点 × 3 Worker |
| **输入** | B站开放平台弹幕API / WebSocket |
| **输出** | `bilibili.danmaku.raw` (Kafka Topic) |

### 6.2 核心流程设计

#### 6.2.1 采集任务调度

```
调度器主循环 (每 5 分钟):
  1. 从 MySQL video_monitor_pool 表加载待监控视频列表
  2. 按视频分区和DPM预估值分组，分配到不同采集Worker
  3. 启动/停止 asyncio Task
  4. 记录心跳到 MySQL collector_heartbeat 表

单视频采集循环 (异步):
  while 视频在监控池内:
    1. 调用B站弹幕API GET /x/v2/dm/list/{video_id}?from={cursor}
    2. 解析响应JSON → 弹幕列表
    3. 逐条验证 + 增强 → 发送到 Kafka
    4. 更新 cursor (基于上次最新弹幕时间)
    5. await asyncio.sleep(interval)  # 自适应间隔 500ms-3s
```

#### 6.2.2 自适应采集间隔算法

```
interval_base = 1.0  # 基础间隔(秒)
if last_batch_count > 500:
    interval = max(0.5, interval_base * 0.5)   # 弹幕密集 → 加速采集
elif last_batch_count < 50:
    interval = min(3.0, interval_base * 1.5)   # 弹幕稀疏 → 降低频率
else:
    interval = interval_base

# 附加抖动 ±10%，避免固定频率被反爬
interval = interval * random.uniform(0.9, 1.1)
```

### 6.3 数据结构

```python
# collector/models.py
from dataclasses import dataclass
from typing import Optional

@dataclass
class DanmakuRaw:
    danmaku_id: str
    video_id: str
    video_title: str
    video_partition: str
    video_sub_partition: Optional[str]
    up_id: int
    up_name: str
    danmaku_text: str
    danmaku_text_raw: str
    danmaku_color: int              # 16777215 = 白色
    danmaku_mode: int               # 1=滚动 4=底部 5=顶部
    danmaku_font_size: int
    video_time: float               # 弹幕在视频中的秒数
    send_timestamp: str             # ISO 8601 UTC
    sender_uid: int
    sender_uid_hash: str            # SHA256(sender_uid)
    sender_is_vip: bool
    sender_level: int               # 0-6
    danmaku_pool: int               # 0=普通 1=字幕 2=特殊
    collect_timestamp: str          # 平台采集时间戳
```

### 6.4 容错状态机

```mermaid
stateDiagram-v2
    [*] --> Running: 启动采集器
    Running --> Degraded: 部分API Key被限流
    Running --> Failed: 网络中断
    Degraded --> Running: 限流窗口过期
    Degraded --> Failed: 全部API Key失效
    Failed --> Retrying: 等待5秒
    Retrying --> Running: 网络恢复
    Retrying --> Retrying: 重试<3次
    Retrying --> FallbackProxy: 重试≥3次
    FallbackProxy --> Running: 切换代理成功
    FallbackProxy --> SQLiteBuffer: 所有出口失败
    SQLiteBuffer --> Running: 后台恢复成功
```

---

## 7. 模块二: 📨 消息队列与流管道

### 7.1 模块定位

| 属性 | 值 |
|---|---|
| **技术栈** | Apache Kafka 3.x |
| **集群规模** | 3 Broker, 5 Topic, 共124分区 |
| **核心职责** | 解耦采集→计算, 持久化缓冲, 回溯重放 |

### 7.2 Topic 详细设计

#### 7.2.1 `bilibili.danmaku.raw` — 原始弹幕流

| 配置项 | 值 | 设计理由 |
|---|---|---|
| **分区数** | 64 | 支撑 200K条/秒写入, 每分区3K条/秒 |
| **副本数** | 2 | 容忍1个Broker故障, 不丢数据 |
| **分区策略** | `hash(video_id) % 64` | 同视频弹幕有序, Spark按分区并行消费 |
| **retention.ms** | 86400000 (24h) | 允许离线回溯一天内的原始数据 |
| **compression.type** | gzip | 弹幕文本压缩比高 (~5:1), 节省存储 |
| **max.message.bytes** | 1048576 (1MB) | 允许批量发送, 单条弹幕约500B |

#### 7.2.2 `bilibili.danmaku.nlp_result` — NLP分析结果流

| 配置项 | 值 | 设计理由 |
|---|---|---|
| **分区数** | 32 | 为下游消费者提供足够并行度 |
| **副本数** | 2 | 分析结果可恢复 |
| **分区策略** | `hash(video_id) % 32` | 与raw topic保持一致的分区逻辑 |
| **retention.ms** | 259200000 (72h) | NLP结果保存3天, 供离线分析回溯 |

#### 7.2.3 `bilibili.danmaku.alarm` — 报警事件流

| 配置项 | 值 | 设计理由 |
|---|---|---|
| **分区数** | 8 | 报警量低 (10-500条/秒), 8分区足够 |
| **副本数** | 3 | **报警数据关键** — 3副本确保不丢失 |
| **分区策略** | `hash(severity+video_id)` | CRITICAL报警优先路由到低序号分区 |
| **retention.ms** | 604800000 (7d) | 报警数据保留7天, 支持事后审查 |

#### 7.2.4 `bilibili.video.meta` — 视频元数据变更流

| 配置项 | 值 |
|---|---|
| **分区数** | 4 |
| **副本数** | 2 |
| **retention.ms** | 259200000 (72h) |

#### 7.2.5 `bilibili.danmaku.hotwords` — 高频热词结果流

| 配置项 | 值 |
|---|---|
| **分区数** | 16 |
| **副本数** | 1 |
| **retention.ms** | 86400000 (24h) |

### 7.3 Kafka 集群拓扑

```
┌─────────────────────────────────────────────────────┐
│                  Kafka Cluster                        │
│                                                       │
│  ┌──────────┐   ┌──────────┐   ┌──────────┐         │
│  │ Broker 1 │   │ Broker 2 │   │ Broker 3 │         │
│  │ node1    │   │ node2    │   │ node3    │         │
│  │ :9092    │   │ :9092    │   │ :9092    │         │
│  │          │   │          │   │          │         │
│  │ raw(22P) │   │ raw(21P) │   │ raw(21P) │   ← 64分区
│  │ nlp(11P) │   │ nlp(11P) │   │ nlp(10P) │   ← 32分区
│  │ alarm(3P)│   │ alarm(3P)│   │ alarm(2P) │   ← 8分区
│  └──────────┘   └──────────┘   └──────────┘         │
│                                                       │
│  内置 ZooKeeper: node1:2181, node2:2181, node3:2181  │
└─────────────────────────────────────────────────────┘
```

---

## 8. 模块三: ⚡ 实时流计算引擎

### 8.1 模块定位

| 属性 | 值 |
|---|---|
| **技术栈** | Scala 2.13.10, Apache Spark 3.3.1 (DStream API) |
| **部署形态** | YARN Client模式, 5 Executor |
| **输入** | `bilibili.danmaku.raw` (Kafka) |
| **输出** | Kafka (`nlp_result`, `alarm`, `hotwords`) + MySQL (6张实时表) |

### 8.2 Spark配置参数

```scala
// SparkConf 关键参数
spark.executor.instances     = 5
spark.executor.cores         = 4          // 每Executor 4核
spark.executor.memory        = 8g         // 每Executor 8GB
spark.driver.memory          = 4g
spark.streaming.batchDuration = 2s        // 微批间隔
spark.streaming.backpressure.enabled = true   // 反压控制
spark.streaming.kafka.maxRatePerPartition = 5000  // 每分区最大速率
spark.serializer              = org.apache.spark.serializer.KryoSerializer
spark.sql.adaptive.enabled    = true
spark.streaming.stopGracefullyOnShutdown = true
```

### 8.3 DStream 处理管线数据流

```mermaid
sequenceDiagram
    participant Kafka as "📨 bilibili.danmaku.raw"
    participant DS as "⚡ DirectStream"
    participant MapPart as "🔄 mapPartitions"
    participant NLP as "🧠 Python NLP Worker"
    participant Win1 as "📊 DPM窗口"
    participant Win2 as "📊 情感窗口"
    participant Alarm as "🚨 异常检测"
    participant MySQL as "🗄️ MySQL"

    Kafka->>DS: 每2s拉取一批 (batch)

    DS->>MapPart: RDD[String] 按分区处理
    MapPart->>MapPart: JSON解析 → DanmakuRaw

    MapPart->>NLP: Pipe: 弹幕文本列表\n(每批最多1000条)
    Note over NLP: jieba分词 + SnowNLP情感\n攻击性检测 + 关键词提取
    NLP-->>MapPart: Pipe: NLP结果JSON列表

    MapPart->>MapPart: 合并 DanmakuRaw + NLP → DanmakuEnriched

    MapPart->>Win1: DStream[DanmakuEnriched]
    Win1->>Win1: mapToPair(videoId, 1)\nreduceByKeyAndWindow(60s, 2s)
    Win1->>MySQL: 批量INSERT rt_dpm_stats

    MapPart->>Win2: DStream[DanmakuEnriched]
    Win2->>Win2: 按(videoId, sentLabel)分组\nreduceByKeyAndWindow(30s, 5s)
    Win2->>MySQL: 批量INSERT rt_sentiment_dist

    MapPart->>Alarm: DStream[DanmakuEnriched]
    Alarm->>Alarm: window(10s) → 异常规则匹配
    Alarm->>MySQL: INSERT rt_alarm_events
    Alarm->>Kafka: send to bilibili.danmaku.alarm
```

### 8.4 窗口聚合策略

| 流 | 窗口宽度 | 滑动步长 | 聚合Key | 输出表 | 说明 |
|---|---|---|---|---|---|
| **Stream A: DPM** | 60s | 2s | video_id | rt_dpm_stats | 每分钟弹幕数, 含去重发送者 |
| **Stream B: 情感分布** | 30s | 5s | video_id + sentiment_label | rt_sentiment_dist | 正/中/负占比, 攻击性比例 |
| **Stream C: 高频词** | 10s | 2s | video_id + keyword | rt_hotwords | Top 50 热词, 含情感倾向 |
| **Stream D: 异常检测** | 10s | 2s | video_id | rt_alarm_events | 6种异常类型检测 |
| **Stream E: 水军检测** | 30s | 10s | video_id | rt_water_army_suspect | 文本重复率+去重率 |
| **Stream F: UP主满意度** | 300s | 30s | up_id | rt_up_sentiment_index | 综合满意度指数 |

---

## 9. 模块四: 🧠 NLP情感分析管线

### 9.1 模块定位

| 属性 | 值 |
|---|---|
| **技术栈** | Python 3.12, jieba 0.42, SnowNLP, custom sentiment model |
| **部署形态** | Spark mapPartitions 内部子进程池 (ProcessPoolExecutor) |
| **输入** | 原始弹幕文本列表 (每批 ≤ 1000条) |
| **输出** | NLP结果JSON (sentimentLabel, scores, keywords, flags) |

### 9.2 处理管线详细设计

```
┌─────────────────────────────────────────────────────────┐
│                NLP Processing Pipeline                    │
│                                                           │
│  输入: danmaku_text = "这一段讲得太好了！爱了爱了❤️"        │
│                                                           │
│  Step 1: 文本预处理 (TextPreprocessor)                    │
│  ┌──────────────────────────────────────────────────┐    │
│  │  • 全半角转换: 统一为半角标点和数字                    │    │
│  │  • 颜文字/表情处理: ❤️→[HEART], ╰(*°▽°*)╯→[KAOMOJI]  │    │
│  │  • URL清洗: http://... → [URL]                       │    │
│  │  • 重复字符压缩: "哈哈哈哈哈" → "哈哈{3}"               │    │
│  │  • 输出: "这一段讲得太好了!爱了爱了[HEART]"            │    │
│  └──────────────────────────────────────────────────┘    │
│                          ↓                                │
│  Step 2: 中文分词 + 词性标注 (jieba)                      │
│  ┌──────────────────────────────────────────────────┐    │
│  │  • 精确模式: jieba.cut(text, cut_all=False)           │    │
│  │  • 词性标注: jieba.posseg.cut(text)                   │    │
│  │  • 自定义词典: B站弹幕专用词 (yyds/awsl/u1s1/绝绝子)   │    │
│  │  • 输出: ["这一/rz", "段/q", "讲得/v", "太好了/a", ...]│    │
│  └──────────────────────────────────────────────────┘    │
│                          ↓                                │
│  Step 3: 停用词过滤 (StopWordsFilter)                     │
│  ┌──────────────────────────────────────────────────┐    │
│  │  • 通用停用词: 的/了/是/在/和/就/都/也/...            │    │
│  │  • B站弹幕特有停用词: 哈哈哈/2333/打卡/前方高能/awsl  │    │
│  │  • 纯数字/纯符号过滤                                  │    │
│  │  • 输出: ["讲得", "太好", "爱了"]                     │    │
│  └──────────────────────────────────────────────────┘    │
│                          ↓                                │
│  Step 4: 情感三分类打分 (SentimentAnalyzer)               │
│  ┌──────────────────────────────────────────────────┐    │
│  │  • 主模型: fine-tuned BERT (B站弹幕语料, 10万条+)     │    │
│  │  • 兜底模型: SnowNLP sentiments 方法                  │    │
│  │  • 输出: {                                            │    │
│  │      sentiment_label: "POSITIVE",                     │    │
│  │      positive_score: 0.8921,                          │    │
│  │      neutral_score:  0.0872,                          │    │
│  │      negative_score: 0.0207,                          │    │
│  │      emotion_category: "赞扬"                         │    │
│  │    }                                                  │    │
│  └──────────────────────────────────────────────────┘    │
│                          ↓                                │
│  Step 5: 攻击性言论检测 (AggressionDetector)              │
│  ┌──────────────────────────────────────────────────┐    │
│  │  • 攻击性词库匹配 (2000+ 攻击性词汇/短语)              │    │
│  │  • 规则组合: negative_score > 0.7 AND 含攻击词 → True │    │
│  │  • 正则匹配: 谐音/拆字绕过检测 (傻X/shabi/SB等)      │    │
│  │  • 输出: is_aggressive = false                        │    │
│  └──────────────────────────────────────────────────┘    │
│                          ↓                                │
│  Step 6: 关键词提取 (KeywordExtractor)                    │
│  ┌──────────────────────────────────────────────────┐    │
│  │  • TF近似: 词频 × 词性权重 (名词1.5/动词1.2/形容词1.0)│    │
│  │  • TextRank: 基于共现图的排序算法                      │    │
│  │  • 输出: ["讲得"(0.85), "太好"(0.72), "爱了"(0.68)]   │    │
│  └──────────────────────────────────────────────────┘    │
│                          ↓                                │
│  输出: DanmakuNLPResult (JSON)                            │
└─────────────────────────────────────────────────────────┘
```

### 9.3 NLP Worker 进程管理

```python
# nlp_worker_pool.py — NLP子进程池管理
import json
import sys
from concurrent.futures import ProcessPoolExecutor
import jieba
from snownlp import SnowNLP

# 自定义B站弹幕词典
jieba.load_userdict("bilibili_danmaku_dict.txt")

# 停用词表 (含B站特有)
with open("stopwords_bilibili.txt") as f:
    STOP_WORDS = set(line.strip() for line in f)

# 攻击性词汇表
with open("aggressive_words.txt") as f:
    AGGRESSIVE_WORDS = set(line.strip() for line in f)

def process_batch(texts: list[str]) -> list[dict]:
    """处理一批弹幕文本，返回NLP结果列表"""
    results = []
    for text in texts:
        # Step 1: 文本预处理
        cleaned = preprocess(text)

        # Step 2: 分词 + 词性标注
        words = [w for w, flag in jieba.posseg.cut(cleaned)]

        # Step 3: 去停用词
        keywords = [w for w in words if w not in STOP_WORDS and len(w) > 1]

        # Step 4: 情感分析 (SnowNLP兜底)
        s = SnowNLP(cleaned)
        positive = s.sentiments
        if positive > 0.6:
            label = "POSITIVE"
        elif positive < 0.4:
            label = "NEGATIVE"
        else:
            label = "NEUTRAL"

        # Step 5: 攻击性检测
        is_aggressive = any(w in AGGRESSIVE_WORDS for w in keywords) or (
            label == "NEGATIVE" and positive < 0.2
        )

        # Step 6: 关键词提取 (Top 3)
        top_keywords = extract_keywords(keywords, topk=3)

        results.append({
            "sentiment_label": label,
            "sentiment_positive_score": round(positive, 4),
            "sentiment_neutral_score": round(1 - positive if label == "NEUTRAL" else 0.1, 4),
            "sentiment_negative_score": round(1 - positive if label == "NEGATIVE" else 0.1, 4),
            "keywords": top_keywords,
            "is_aggressive": is_aggressive,
            "is_spam": len(keywords) == 0,
            "contains_sensitive": False,
            "sensitive_categories": []
        })
    return results

# main — 从stdin读取, stdout输出 (与Spark Pipe通信)
if __name__ == "__main__":
    with ProcessPoolExecutor(max_workers=4) as executor:
        for line in sys.stdin:
            batch = json.loads(line.strip())
            results = process_batch(batch)
            print(json.dumps(results, ensure_ascii=False), flush=True)
```

### 9.4 情感分类模型微调策略

```mermaid
flowchart TB
    subgraph ActiveLearning["🔄 主动学习闭环"]
        AL1["📥 抽取线上低置信度样本<br/>(0.4 < positive_score < 0.6)"]
        AL2["👤 人工标注团队审核<br/>目标: 5,000条/月"]
        AL3["📊 评估标注一致性<br/>Cohen's Kappa ≥ 0.8"]
        AL4["➕ 加入训练集<br/>累计 ≥ 10万条标注弹幕"]
    end

    subgraph ModelTraining["🧠 模型微调"]
        MT1["基础模型: BERT-base-chinese<br/>+ B站弹幕领域预训练"]
        MT2["下游微调: 情感三分类<br/>epochs=10, lr=2e-5<br/>batch_size=32"]
        MT3{"验证集F1 ≥ 0.85?"}
        MT4["✅ 导出 → ONNX<br/>替换线上模型"]
        MT5["🔧 调参: lr/epochs/batch"]
    end

    AL1 --> AL2 --> AL3 --> AL4
    AL4 --> MT1
    MT1 --> MT2 --> MT3
    MT3 -->|"是"| MT4
    MT3 -->|"否"| MT5 --> MT2

    style ActiveLearning fill:#1565C0,stroke:#0D47A1,color:#fff
    style ModelTraining fill:#2E7D32,stroke:#1B5E20,color:#fff
```

---

## 10. 模块五: 🚨 舆情异常检测与报警

### 10.1 模块定位

| 属性 | 值 |
|---|---|
| **技术栈** | Spark Streaming DStream window + 规则引擎 |
| **输入** | DanmakuEnriched DStream (含NLP结果) |
| **输出** | rt_alarm_events (MySQL) + bilibili.danmaku.alarm (Kafka) + WebSocket Push |

### 10.2 六大报警类型与检测规则

#### 🚨 类型一: SENTIMENT_CRASH — 情感瞬间崩溃

```
检测窗口: 10秒
规则:
  negative_ratio(当前10s) > 0.60
  AND negative_ratio(当前10s) / negative_ratio(前一10s) > 2.0
  AND total_danmaku(当前10s) ≥ 100  -- 排除低样本量噪音

严重度分级:
  CRITICAL: negative_ratio > 0.75 AND total_danmaku ≥ 500
  HIGH:     negative_ratio > 0.60
  MEDIUM:   negative_ratio > 0.45
```

#### 🚨 类型二: DPM_SPIKE — DPM瞬时飙升

```
检测窗口: 60秒
规则:
  dpm(当前60s) > baseline_dpm × 5
  baseline_dpm = avg(dpm 过去30分钟同视频)
  AND dpm(当前60s) ≥ 500  -- 排除冷门视频噪音

严重度分级:
  CRITICAL: dpm > baseline × 10 AND dpm ≥ 5000
  HIGH:     dpm > baseline × 5
  MEDIUM:   dpm > baseline × 3
```

#### 🚨 类型三: AGGRESSIVE_SURGE — 攻击性弹幕激增

```
检测窗口: 30秒
规则:
  aggressive_ratio(当前30s) > 0.15
  AND aggressive_count(当前30s) > aggressive_count(前一30s) × 3
  AND aggressive_count ≥ 50

严重度分级:
  CRITICAL: aggressive_ratio > 0.30 AND count ≥ 200
  HIGH:     aggressive_ratio > 0.20
  MEDIUM:   aggressive_ratio > 0.15
```

#### 🚨 类型四: SENSITIVE_CLUSTER — 敏感关键词集群

```
检测窗口: 10秒
规则:
  敏感词种类 ≥ 5  AND 敏感词总频次 ≥ 100
  敏感词库: 2000+ 政治敏感/色情低俗/违法信息词汇

严重度分级:
  CRITICAL: 敏感词种类 ≥ 10 AND 总频次 ≥ 500
  HIGH:     敏感词种类 ≥ 7
  MEDIUM:   敏感词种类 ≥ 5
```

#### 🚨 类型五: WATER_ARMY — 水军/刷屏嫌疑

```
检测窗口: 30秒
规则:
  text_duplicate_ratio > 0.40  -- 文本重复率
  AND sender_dedup_ratio < 0.20  -- 发送者去重率(少数账号刷大量弹幕)

严重度分级:
  HIGH:   duplicate_ratio > 0.60 AND sender_dedup < 0.10
  MEDIUM: duplicate_ratio > 0.40
  LOW:    duplicate_ratio > 0.25
```

#### 🚨 类型六: UP_CHURN_RISK — UP主流失风险 (T+1离线)

```
检测周期: T+1 凌晨 05:00
规则:
  satisfaction_score 连续 7天下降 > 15%
  AND dpm_avg 连续 7天下降 > 30%

严重度分级:
  CRITICAL: satisfaction下降 > 30% AND dpm下降 > 50%
  HIGH:     satisfaction下降 > 20%
  MEDIUM:   satisfaction下降 > 15%
```

### 10.3 报警处理状态机

```mermaid
stateDiagram-v2
    [*] --> CREATED: Spark检测到异常
    CREATED --> NOTIFIED: Flask轮询→WebSocket推送
    CREATED --> EXPIRED_NOT_NOTIFIED: 超过5分钟未推送

    NOTIFIED --> PENDING_REVIEW: 审核员确认查看
    NOTIFIED --> AUTO_DISMISSED: 超过30分钟未确认

    PENDING_REVIEW --> IN_PROGRESS: 审核员开始处理
    PENDING_REVIEW --> DISMISSED: 审核员标记为误报

    IN_PROGRESS --> RESOLVED: 处理完成 (如联系UP主)
    IN_PROGRESS --> ESCALATED: 升级至上级处理

    RESOLVED --> [*]
    ESCALATED --> [*]
    DISMISSED --> [*]
    AUTO_DISMISSED --> [*]
    EXPIRED_NOT_NOTIFIED --> [*]
```

### 10.4 报警前端推送时序

```mermaid
sequenceDiagram
    participant Spark as "⚡ Spark Streaming"
    participant MySQL as "🗄️ rt_alarm_events"
    participant Flask as "🔧 Flask AlarmService"
    participant WS as "📢 Flask-SocketIO"
    participant Browser as "📊 Vue AlarmPanel"

    Spark->>MySQL: INSERT CRITICAL alarm<br/>is_notified=0, is_handled=0

    loop 每2秒轮询
        Flask->>MySQL: SELECT * FROM rt_alarm_events<br/>WHERE is_notified=0<br/>AND severity IN ('CRITICAL','HIGH')
        MySQL-->>Flask: 新报警记录
    end

    Flask->>WS: emit('alarm', {severity, title, value})
    WS-->>Browser: WebSocket Push 到达

    Browser->>Browser: 弹出红色弹窗 + 音效
    Browser->>Browser: Notification API (桌面通知)

    Flask->>MySQL: UPDATE is_notified=1

    Browser->>Flask: PUT /api/v1/opinion/alarms/{id}<br/>{is_handled: 1, handled_note: "..."}
    Flask->>MySQL: UPDATE is_handled=1, handled_by=?
```

---

## 11. 模块六: 🗄️ 数据持久化层

### 11.1 数据库集群设计

```
┌────────────────────────────────────────────────────┐
│                MySQL 8.0 集群拓扑                     │
│                                                      │
│  ┌──────────────────┐                               │
│  │    MySQL Master   │  ← Spark Streaming 写入       │
│  │    node4:3306     │  ← Flask API (仅写管理数据)    │
│  │    (16C/64G/SSD)  │                               │
│  └──────┬───────────┘                               │
│         │ 异步复制 (binlog)                           │
│    ┌────┴────┐                                       │
│    ↓         ↓                                       │
│  ┌────────┐ ┌────────┐                              │
│  │Slave 1 │ │Slave 2 │  ← Flask API 查询 (只读)      │
│  │node5   │ │node6   │  ← 离线报表查询                │
│  │:3306   │ │:3306   │                               │
│  └────────┘ └────────┘                              │
│                                                      │
│  读写分离: Flask 写操作 → Master                      │
│            Flask 读操作 → Slave (随机负载均衡)         │
└────────────────────────────────────────────────────┘
```

### 11.2 数据库分库策略

| 数据库 | 表前缀 | 用途 | 写入来源 | 查询来源 | 存储引擎 |
|---|---|---|---|---|---|
| **bilibili_rt** | `rt_*` | 实时监控数据 | Spark Streaming | Flask API | InnoDB |
| **bilibili_offline** | `opinion_*`, `up_*`, `wordcloud_*`, `partition_*`, `user_*`, `hybrid_*` | 离线分析结果 | SparkSQL 定时任务 | Flask API | InnoDB |
| **bilibili_mgmt** | `users`, `roles`, `permissions`, `user_roles`, `role_permissions`, `audit_logs`, `ops_*` | 管理配置数据 | Flask API | Flask API | InnoDB |

### 11.3 实时表数据生命周期

| 表名 | 写入频率 | 数据量预估 | 保留策略 | 清理方式 |
|---|---|---|---|---|
| `rt_dpm_stats` | 每2s/视频 | ~5M行/天 | 3天 | SparkSQL 定时 DELETE |
| `rt_sentiment_dist` | 每5s/视频 | ~3M行/天 | 7天 | SparkSQL 定时 DELETE |
| `rt_hotwords` | 每2s/视频 | ~10M行/天 | 3天 | SparkSQL 定时 DELETE |
| `rt_alarm_events` | 按触发频率 | ~5K行/天 | 90天 | 手动归档 |
| `rt_up_sentiment_index` | 每30s/UP主 | ~500K行/天 | 30天 | SparkSQL 定时 DELETE |
| `rt_water_army_suspect` | 每10s/视频 | ~2M行/天 | 7天 | SparkSQL 定时 DELETE |

### 11.4 索引策略

```sql
-- 核心查询模式: 按 video_id + 时间窗口 查询最新数据
-- 索引设计原则:
--   1. 等值查询列在前 (video_id, up_id)
--   2. 范围查询列在后 (window_end, stat_date)
--   3. 排序/聚合列在最后 (negative_ratio, dpm)

-- 示例: rt_sentiment_dist 索引分析
-- 查询: SELECT * FROM rt_sentiment_dist
--       WHERE video_id = ? ORDER BY window_end DESC LIMIT 100
-- 命中索引: idx_video_window (video_id, window_end)

-- 查询: SELECT * FROM rt_sentiment_dist
--       WHERE up_id = ? AND window_end BETWEEN ? AND ?
-- 命中索引: idx_up_window (up_id, window_end)
```

### 11.5 批量写入优化

```scala
// MySQLSink.scala — 批量插入优化
object MySQLSink {
  private val BATCH_SIZE = 500
  private val pool = new HikariDataSource()
  pool.setJdbcUrl("jdbc:mysql://node4:3306/bilibili_rt?useSSL=false&rewriteBatchedStatements=true")
  pool.setMaximumPoolSize(20)

  def write[T](rdd: RDD[T], tableName: String)(implicit ev: T => Product): Unit = {
    rdd.foreachPartition { partition =>
      val conn = pool.getConnection()
      conn.setAutoCommit(false)
      val sql = buildInsertSQL(tableName)
      val stmt = conn.prepareStatement(sql)

      var count = 0
      partition.grouped(BATCH_SIZE).foreach { batch =>
        batch.foreach { record =>
          bindParameters(stmt, record)
          stmt.addBatch()
          count += 1
        }
        stmt.executeBatch()
        conn.commit()
        stmt.clearBatch()
      }
      stmt.close()
      conn.close()
    }
  }
}
```

---

## 12. 模块七: 🔧 后端API服务层

### 12.1 服务架构

```
┌─────────────────────────────────────────────────────┐
│              Flask API 服务架构                       │
│                                                       │
│  ┌───────────────────────────────────────────────┐  │
│  │           Nginx (反向代理 + SSL)               │  │
│  │  • HTTPS 终结                                  │  │
│  │  • 静态资源分离 (/static → Vue dist)            │  │
│  │  • 负载均衡 → upstream flask_backend           │  │
│  │  • 速率限制 limit_req_zone                     │  │
│  └────────────────┬──────────────────────────────┘  │
│                   ↓                                   │
│  ┌───────────────────────────────────────────────┐  │
│  │      Gunicorn (4 Worker × 2 节点)              │  │
│  │  worker_class = gevent (支持WebSocket)         │  │
│  │  worker_connections = 1000                     │  │
│  └───────────────────────────────────────────────┘  │
│                   ↓                                   │
│  ┌───────────────────────────────────────────────┐  │
│  │         Flask Application Factory              │  │
│  │  • create_app() -> Flask 实例                  │  │
│  │  • 中间件注册: CORS/JWT/Limiter/Talisman       │  │
│  │  • 蓝图注册: auth / realtime / offline /       │  │
│  │              admin / recommend                 │  │
│  │  • SocketIO 初始化                             │  │
│  └───────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────┘
```

### 12.2 Flask 应用工厂

```python
# app.py — Flask应用工厂
from flask import Flask
from flask_cors import CORS
from flask_socketio import SocketIO
from flask_limiter import Limiter
from flask_talisman import Talisman

socketio = SocketIO()

def create_app(config_name='production'):
    app = Flask(__name__)
    app.config.from_object(f'config.{config_name}')

    # 安全中间件
    CORS(app, origins=app.config['CORS_ORIGINS'])
    Talisman(app, content_security_policy=app.config['CSP'])

    # 速率限制
    Limiter(app, key_func=lambda: request.headers.get('X-Forwarded-For', request.remote_addr))

    # 注册蓝图
    from .blueprints.auth import auth_bp
    from .blueprints.realtime import realtime_bp
    from .blueprints.offline import offline_bp
    from .blueprints.admin import admin_bp
    from .blueprints.recommend import recommend_bp

    app.register_blueprint(auth_bp, url_prefix='/api/v1/auth')
    app.register_blueprint(realtime_bp, url_prefix='/api/v1/opinion/realtime')
    app.register_blueprint(offline_bp, url_prefix='/api/v1/opinion/offline')
    app.register_blueprint(admin_bp, url_prefix='/api/v1/admin')
    app.register_blueprint(recommend_bp, url_prefix='/api/v1/opinion/recommend')

    # WebSocket
    socketio.init_app(app, async_mode='gevent', cors_allowed_origins='*')

    return app
```

### 12.3 API 接口详细规格

#### 12.3.1 实时情感数据查询

```
GET /api/v1/opinion/realtime/sentiment

描述: 获取实时情感极性分布数据

查询参数:
  video_id       String  可选  按视频ID筛选。UP角色自动限定为自有视频
  video_partition String 可选  按视频分区筛选
  up_id          Int     可选  按UP主ID筛选
  window_type    String  可选  窗口类型: 10s/30s/5min/1hour (默认30s)
  date_from      String  可选  起始时间 ISO8601
  date_to        String  可选  截止时间 ISO8601
  page           Int     可选  页码, 默认1
  page_size      Int     可选  每页条数, 默认20, 最大100
  sort_by        String  可选  排序字段: window_end/negative_ratio/sentiment_index
  sort_order     String  可选  asc/desc, 默认desc

权限:
  UP:       sentiment:view_own   → 自动追加 WHERE up_id = {g.current_user.up_id}
  AUDITOR:  sentiment:view_all   → 无限制
  OPERATOR: sentiment:view_all   → 无限制
  ADMIN:    sentiment:view_all   → 无限制

响应示例:
  {
    "code": 200,
    "message": "success",
    "data": {
      "items": [
        {
          "video_id": "BV1xx411c7mD",
          "video_title": "【深度解析】2026年AI大模型技术趋势",
          "video_partition": "科技区",
          "up_name": "科技观察家",
          "total_danmaku": 1250,
          "positive_ratio": 0.7821,
          "neutral_ratio": 0.1303,
          "negative_ratio": 0.0876,
          "sentiment_index": 82.50,
          "aggressive_ratio": 0.0120,
          "window_start": "2026-05-27T16:45:00.000Z",
          "window_end": "2026-05-27T16:45:30.000Z",
          "window_type": "30s"
        }
      ],
      "pagination": {
        "page": 1,
        "page_size": 20,
        "total": 2880,
        "total_pages": 144
      }
    },
    "timestamp": "2026-05-27T16:45:32.500Z"
  }

错误码:
  401 - Token过期或无效
  403 - 权限不足
  422 - 参数校验失败
  429 - 请求频率超限
  500 - 服务器内部错误
```

#### 12.3.2 全量API接口速查表

| 方法 | 路径 | 说明 | 权限码 | 额外过滤 |
|---|---|---|---|---|
| POST | `/api/v1/auth/login` | 用户登录 | — | — |
| POST | `/api/v1/auth/refresh` | 刷新Token | — | — |
| POST | `/api/v1/auth/logout` | 退出登录 | — | — |
| GET | `/api/v1/auth/me` | 当前用户信息 | — | — |
| GET | `/api/v1/opinion/realtime/sentiment` | 实时情感分布 | sentiment:view_own/all | UP→限自身up_id |
| GET | `/api/v1/opinion/realtime/dpm` | 实时DPM趋势 | video:view_own/all | UP→限自身up_id |
| GET | `/api/v1/opinion/realtime/hotwords` | 实时高频词 | video:view_own/all | UP→限自身up_id |
| GET | `/api/v1/opinion/realtime/alarms` | 实时报警列表 | alarm:receive_own/all | UP→限自身up_id |
| GET | `/api/v1/opinion/realtime/up-satisfaction` | UP主满意度 | video:view_own/all | UP→限自身 |
| GET | `/api/v1/opinion/realtime/hot-videos` | 热点视频Top20 | video:view_all | — |
| GET | `/api/v1/opinion/realtime/water-army` | 水军嫌疑检测 | video:view_all | — |
| GET | `/api/v1/opinion/offline/trend` | 历史情感走势 | report:view_own/all | UP→限自身up_id |
| GET | `/api/v1/opinion/offline/up-health` | UP主健康度 | report:view_own/all | UP→限自身 |
| GET | `/api/v1/opinion/offline/wordcloud` | 日级词云 | report:view_own/all | UP→限自身up_id |
| GET | `/api/v1/opinion/offline/engagement-link` | 弹幕联动分析 | report:view_all | — |
| GET | `/api/v1/opinion/offline/churn-risk` | 流失高危UP主 | report:view_all | — |
| GET | `/api/v1/opinion/offline/partition-ranking` | 分区排行榜 | report:view_all | — |
| GET | `/api/v1/opinion/offline/user-profile` | 用户画像 | report:view_all | — |
| GET | `/api/v1/opinion/recommend/videos` | 混合推荐 | recommend:view_own/all | UP→限自身up_id |
| GET | `/api/v1/opinion/recommend/similar-opinion` | 相似舆情视频 | recommend:view_own/all | UP→限自身up_id |
| GET | `/api/v1/admin/users` | 用户列表 | user:manage | — |
| POST | `/api/v1/admin/users` | 创建用户 | user:manage | — |
| PUT | `/api/v1/admin/users/<id>` | 修改用户 | user:manage | — |
| DELETE | `/api/v1/admin/users/<id>` | 删除用户 | user:manage | — |
| GET | `/api/v1/admin/roles` | 角色权限列表 | role:manage | — |
| GET | `/api/v1/admin/config/alarm-rules` | 报警规则配置 | system:config | — |
| PUT | `/api/v1/admin/config/alarm-rules` | 更新报警规则 | system:config | — |
| GET | `/api/v1/admin/audit-logs` | 审计日志 | audit_log:view | — |
| GET | `/api/v1/opinion/export/csv` | CSV导出 | report:export | UP→限自身数据 |
| GET | `/api/v1/opinion/export/excel` | Excel导出 | report:export | UP→限自身数据 |

---

## 13. 模块八: 📊 前端展示与舆情大屏

### 13.1 大屏布局设计 (精确坐标)

```mermaid
graph TB
    subgraph Screen["📊 舆情监控大屏 — 1920×1080 暗黑科技风"]
        direction TB

        subgraph Header["顶部状态栏 (h=50px)"]
            H1["🔴 LIVE 状态指示灯"]
            H2["🕐 2026-05-27 16:45:32 CST"]
            H3["B站弹幕舆情监控平台"]
            H4["👤 admin ▼ | 🔔 3条新报警 | ⚙️ 设置"]
        end

        subgraph Row1["第一行 (h=320px)"]
            direction LR
            R1C1["📊 全站DPM实时趋势<br/>多分区彩色折线图<br/>2s刷新 · 保留5分钟<br/>━━━━━━━━━━━━━<br/>w=640 h=320"]
            R1C2["🍩 全站情感极性分布<br/>三色环形图 + 中心文字<br/>5s刷新<br/>━━━━━━━━━━━━━<br/>w=320 h=320"]
            R1C3["🔥 突发热点视频 Top 10<br/>排名滚动列表<br/>30s刷新<br/>━━━━━━━━━━━━━<br/>w=320 h=320"]
            R1C4["🏥 UP主满意度概览<br/>多线趋势图<br/>30s刷新<br/>━━━━━━━━━━━━━<br/>w=640 h=320"]
        end

        subgraph Row2["第二行 (h=280px)"]
            R2["📝 全站实时高频词云<br/>ECharts WordCloud · 2s刷新 · 颜色=情感倾向<br/>━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━<br/>w=1920 h=280"]
        end

        subgraph Row3["第三行 (h=330px)"]
            direction LR
            R3C1["🎯 指定视频情感热力图<br/>Y=视频列表 X=播放时间<br/>颜色=情感强度<br/>━━━━━━━━━━━━━<br/>w=960 h=330"]
            R3C2["🚨 实时舆情报警流<br/>分级颜色弹窗列表<br/>CRITICAL/HIGH/MEDIUM/LOW<br/>━━━━━━━━━━━━━<br/>w=960 h=330"]
        end

        subgraph Footer["底部状态栏 (h=50px)"]
            F1["📡 采集器: ●正常 3/3"]
            F2["📨 Kafka Lag: 234"]
            F3["⚡ Spark: ●运行中 batch=2s"]
            F4["🗄️ MySQL: ●正常 主从同步0ms"]
            F5["🔧 API: P95=87ms QPS=342"]
        end
    end

    Header --> Row1 --> Row2 --> Row3 --> Footer

    style Header fill:#0A1628,stroke:#1A237E,color:#00D4FF
    style Row1 fill:#0D2137,stroke:#1565C0,color:#B0BEC5
    style Row2 fill:#0D2137,stroke:#1565C0,color:#B0BEC5
    style Row3 fill:#0D2137,stroke:#1565C0,color:#B0BEC5
    style Footer fill:#0A1628,stroke:#1A237E,color:#78909C
```

### 13.2 核心图表组件规格

#### 📊 DpmLineChart.vue — DPM趋势折线图

```
配置:
  type: 'line'
  smooth: true
  areaStyle: { color: gradient(#00D4FF → transparent) }
  lineStyle: { color: '#00D4FF', width: 2 }
  symbol: 'none'
  animation: false

数据流:
  mounted() → 启动2s定时器 → GET /api/v1/opinion/realtime/dpm
  → 增量追加 series[0].data → 保留最近300个数据点(5分钟)
  → ECharts setOption({ replaceMerge: ['series'] })

多系列模式 (按分区分色):
  科技区: #00D4FF (青)
  生活区: #FF6F00 (橙)
  游戏区: #7C4DFF (紫)
  知识区: #00E676 (绿)
  音乐区: #FF4081 (粉)
```

#### 🍩 SentimentPieChart.vue — 情感占比环形图

```
配置:
  type: 'pie'
  radius: ['55%', '75%']
  center: ['50%', '50%']
  label: { show: false }
  emphasis: { scaleSize: 10 }

数据项:
  { name: '正向', value: 7821, itemStyle: { color: '#00E676' } }
  { name: '中性', value: 1303, itemStyle: { color: '#78909C' } }
  { name: '负向', value: 876,  itemStyle: { color: '#FF4757' } }

中心文字 (graphic):
  [{ type: 'text', left: 'center', top: '42%',
     style: { text: '78.2%', fontSize: 28, color: '#00E676' } },
   { type: 'text', left: 'center', top: '55%',
     style: { text: '正向情感 ↑', fontSize: 14, color: '#B0BEC5' } }]
```

#### 📝 WordCloudChart.vue — 高频词云

```
配置:
  type: 'wordCloud' (echarts-wordcloud插件)
  shape: 'circle'
  sizeRange: [14, 60]
  rotationRange: [-45, 45]
  rotationStep: 45
  gridSize: 8

数据映射:
  word.name → keyword
  word.value → frequency (决定字号)
  word.textStyle.color → sentiment_label:
    POSITIVE → #00E676 (绿)
    NEUTRAL  → #78909C (灰)
    NEGATIVE → #FF4757 (红)

交互:
  click → emit('keyword-click', keyword)
  → 父组件打开弹幕筛选项列表
```

### 13.3 WebSocket 实时推送协议

```
连接:
  const socket = io('wss://api.bilibili-opinion.com/ws/opinion', {
    transports: ['websocket'],
    auth: { token: accessToken }
  })

频道:
  alarm_global    — 全平台报警 (Auditor/Admin/Operator)
  alarm_up_{id}   — 指定UP主的报警 (UP角色)
  dashboard_stats — 大屏统计数据增量推送

消息格式:
  {
    "type": "ALARM",              // ALARM | STATS_UPDATE | HEARTBEAT
    "severity": "CRITICAL",       // CRITICAL/HIGH/MEDIUM/LOW
    "alarm_type": "SENTIMENT_CRASH",
    "video_id": "BV1xx411c7mD",
    "video_title": "【争议】某品牌产品实测翻车",
    "trigger_value": {
      "negative_ratio": 0.73,
      "positive_ratio": 0.12,
      "dpm": 8500
    },
    "alarm_time": "2026-05-27T16:45:32.500Z",
    "sample_danmaku": ["这也太坑了吧！！", "退钱退钱！！！"]
  }

重连策略:
  initialDelay: 1s
  maxDelay: 30s
  delayStrategy: exponential backoff (×2 each retry)
  heartbeat: ping/pong 每25秒
```

### 13.4 前端路由与权限守卫

```javascript
// router/index.js — 路由配置 + 权限守卫
const routes = [
  { path: '/login', component: () => import('@/views/auth/Login.vue'), meta: { public: true } },
  {
    path: '/dashboard',
    component: () => import('@/views/Dashboard.vue'),
    meta: { title: '舆情监控大屏', perm: 'video:view_all' }
  },
  {
    path: '/opinion/realtime',
    component: () => import('@/views/opinion/RealtimeSentiment.vue'),
    meta: { title: '实时情感分析', perm: 'sentiment:view_own' }
  },
  {
    path: '/opinion/video/:id',
    component: () => import('@/views/opinion/VideoDetail.vue'),
    meta: { title: '视频舆情详情', perm: 'video:view_own' }
  },
  {
    path: '/admin/users',
    component: () => import('@/views/admin/UserManagement.vue'),
    meta: { title: '用户管理', perm: 'user:manage' }
  },
  // ... 其他路由
]

router.beforeEach((to, from, next) => {
  const authStore = useAuthStore()
  if (to.meta.public) return next()
  if (!authStore.isLoggedIn) return next('/login')
  if (to.meta.perm && !authStore.hasPermission(to.meta.perm)) {
    return next('/403')
  }
  next()
})
```

---

## 14. 模块九: 📈 离线分析与推荐引擎

### 14.1 离线任务调度拓扑

```
┌─────────────────────────────────────────────────────────┐
│         SparkSQL T+1 离线任务调度器 (Crontab)              │
│                                                           │
│  每日 02:00 — 触发调度                                    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 03:00  多视频历史情感走势对比                       │    │
│  │        opinion_trend_history                     │    │
│  │        输入: rt_sentiment_dist (T-1日)            │    │
│  │        输出: opinion_trend_history                │    │
│  │        SQL: GROUP BY video_id, stat_date          │    │
│  │             计算日粒度Pos/Neu/Neg占比              │    │
│  │             计算7日/30日趋势变化值                  │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 03:30  UP主粉丝情感健康度趋势                      │    │
│  │        up_health_daily                            │    │
│  │        输入: rt_up_sentiment_index (T-1日)        │    │
│  │        输出: up_health_daily                      │    │
│  │        逻辑: 计算日均满意度, 7d/30d趋势, 健康等级   │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 04:00  视频弹幕高频词云日聚合                      │    │
│  │        wordcloud_daily                            │    │
│  │        输入: rt_hotwords + nlp_result (T-1)       │    │
│  │        输出: wordcloud_daily                      │    │
│  │        逻辑: 全量TF-IDF计算, 按视频/分区/全站聚合   │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 04:30  弹幕评论联动关联性分析                      │    │
│  │        danmaku_engagement_link                    │    │
│  │        额外输入: B站视频互动数据 (点赞/投币/收藏)   │    │
│  │        逻辑: 计算弹幕好评与互动率的偏差, 标记异常    │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 05:00  流失高危UP主预警                            │    │
│  │        up_churn_risk                              │    │
│  │        逻辑: 连续7天健康度下降>15% AND DPM下降>30% │    │
│  │        输出: 风险等级 + 建议干预措施                │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 05:30  分区舆情排行榜                              │    │
│  │        partition_ranking_daily                    │    │
│  │        加权公式: 满意度×0.4 + DPM增长率×0.3         │    │
│  │                 + 弹幕质量×0.3                      │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 06:00  ALS相似舆情视频推荐训练                     │    │
│  │        offline_opinion_recommendation             │    │
│  │        1. 构建视频×UP主评分矩阵                    │    │
│  │        2. ALS协同过滤训练 (rank=50, iter=20)       │    │
│  │        3. 生成Top 30推荐 + 写入推荐结果表          │    │
│  │        4. 与实时热度推荐做加权混合                  │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  ┌─────────────────────────────────────────────────┐    │
│  │ 06:30  用户活跃度特征画像                          │    │
│  │        user_activity_profile                      │    │
│  │        逻辑: 按sender_uid_hash去重聚合               │    │
│  │        输出: 用户标签 (PASSIVE/ACTIVE/CRITIC/TROLL) │    │
│  └─────────────────────────────────────────────────┘    │
│       │                                                   │
│       ▼                                                   │
│  07:00 — 调度结束, 通知完成                                │
└─────────────────────────────────────────────────────────┘
```

### 14.2 ALS协同过滤推荐算法设计

```
算法: ALS (Alternating Least Squares) 协同过滤

输入矩阵 R (m × n):
  m = 视频数量 (去重 video_id)
  n = UP主数量 (去重 up_id)
  R[i][j] = UP主j对于"喜欢视频i的舆情走势"的程度评分
  (基于满意度指数映射到1-5分)

步骤:
  1. 从 opinion_trend_history 加载每视频的日粒度情感向量:
     V[i] = [positive_ratio, neutral_ratio, negative_ratio, dpm_avg]

  2. 计算视频间情感走势余弦相似度:
     similarity(i, j) = cos(V[i], V[j])

  3. 构建UP主对视频的兴趣评分:
     R[up][video] = w1 × 该UP主视频的平均满意度
                  + w2 × 相似视频被该UP主粉丝高频互动

  4. ALS分解:
     R ≈ U × V^T
     U (m × k): 视频隐因子矩阵
     V (n × k): UP主隐因子矩阵
     k = 50 (隐因子维度)
     λ = 0.1 (正则化系数)
     iter = 20 (最大迭代数)

  5. 生成推荐:
     for each UP主 up_j:
       预测评分 pred = U × V[j]^T
       取 Top 30 最高预测分且UP主尚未覆盖的视频
       → 写入 offline_opinion_recommendation

混合推荐融合公式:
  final_score = α × ALS_COLLABORATIVE (0.5)
              + β × DPM_HEAT         (0.3)
              + γ × PARTITION_MATCH  (0.2)

  冷启动处理:
    新视频/新UP主 (历史数据 < 7天):
    → 降级为基于标签+分区的Content-Based推荐
    → ALS权重α降为0，β和γ按比例重新分配
```

---

## 15. 模块十: 🔐 安全与权限体系

### 15.1 认证流程完整设计

```mermaid
sequenceDiagram
    participant User as "👤 用户"
    participant Vue as "📊 Vue前端"
    participant Flask as "🔧 Flask API"
    participant MySQL as "🗄️ MySQL"
    participant JWT as "🎫 JWT"

    Note over User,JWT: === 🔐 登录阶段 ===

    User->>Vue: 输入 username + password
    Vue->>Flask: POST /api/v1/auth/login
    Flask->>MySQL: SELECT * FROM users WHERE username=?
    MySQL-->>Flask: user row (含 password_hash)

    Flask->>Flask: bcrypt.checkpw(password, hash)

    alt 认证成功
        Flask->>MySQL: 查询用户角色 + 权限列表<br/>(JOIN user_roles→role_permissions→permissions)
        MySQL-->>Flask: permissions = ['video:view_own', ...]

        Flask->>JWT: 签发 Access Token (2h)<br/>签发 Refresh Token (7d)

        Flask->>MySQL: INSERT INTO audit_logs<br/>(action='LOGIN', status=200)
        Flask-->>Vue: { access_token, refresh_token, user: {role, up_id, permissions} }

        Vue->>Vue: localStorage.setItem('token', access_token)<br/>localStorage.setItem('refresh_token', refresh_token)
        Vue->>User: 跳转到 Dashboard
    else 认证失败
        Flask->>MySQL: INSERT INTO audit_logs (action='LOGIN', status=401)
        Flask-->>Vue: 401 { error: "用户名或密码错误" }
        Vue->>User: 显示错误提示
    end

    Note over User,JWT: === 🔄 Token 刷新阶段 ===

    Vue->>Vue: axios interceptor 检测 401
    Vue->>Flask: POST /api/v1/auth/refresh { refresh_token }
    Flask->>Flask: 验证 refresh_token 签名 + 有效期
    alt refresh_token 有效
        Flask-->>Vue: { access_token: 'new_token' }
        Vue->>Vue: 更新 localStorage → 重试原请求
    else refresh_token 过期
        Flask-->>Vue: 401 { error: "请重新登录" }
        Vue->>User: 跳转到登录页
    end

    Note over User,JWT: === 📋 鉴权查询阶段 ===

    Vue->>Flask: GET /api/v1/opinion/realtime/sentiment<br/>Authorization: Bearer <access_token>

    Flask->>Flask: @require_auth 解析 JWT → g.current_user
    Flask->>Flask: @require_permission('sentiment:view_own') 检查权限

    alt UP角色 → 数据范围过滤
        Flask->>Flask: 自动追加 WHERE up_id = g.current_user.up_id
    end

    Flask->>MySQL: SELECT * FROM rt_sentiment_dist<br/>WHERE ... ORDER BY window_end DESC LIMIT 20
    MySQL-->>Flask: 结果集
    Flask-->>Vue: { code: 200, data: { items: [...], pagination: {...} } }
```

### 15.2 密码安全策略

| 策略 | 实现 |
|---|---|
| **哈希算法** | bcrypt, cost factor = 12 |
| **密码最小长度** | 8 位 |
| **密码复杂度** | 必须含大小写字母 + 数字 |
| **密码过期** | 90 天强制修改 |
| **登录失败锁定** | 连续 5 次失败 → 锁定 15 分钟 |
| **Token 黑名单** | Redis/MySQL 表记录已注销的 refresh_token |
| **并发登录限制** | 同一账号最多 3 个活跃 Token |

### 15.3 SQL注入防护

```python
# ✅ 安全: 参数化查询 — 所有数据库操作统一使用
cursor.execute(
    "SELECT * FROM rt_sentiment_dist WHERE video_id = %s AND window_end >= %s",
    (video_id, date_from)
)

# ✅ 安全: 动态排序字段使用白名单校验
ALLOWED_SORT_FIELDS = {
    'window_end', 'negative_ratio', 'sentiment_index',
    'dpm', 'positive_ratio', 'total_danmaku'
}
if sort_by not in ALLOWED_SORT_FIELDS:
    raise ValidationError(f"无效的排序字段: {sort_by}")

sort_order = 'DESC' if sort_order.upper() == 'DESC' else 'ASC'
query = f"SELECT * FROM rt_sentiment_dist ORDER BY {sort_by} {sort_order}"
# 此时 sort_by 已通过白名单校验，安全拼接

# ❌ 严禁: 字符串拼接用户输入
# cursor.execute(f"SELECT * FROM rt_sentiment_dist WHERE video_id = '{video_id}'")
```

### 15.4 审计日志详细设计

```python
# audit.py — 审计日志记录
import json
from flask import request, g

def log_audit(action: str, resource: str, detail: dict = None, status: int = 200):
    """记录审计日志（异步写入，不阻塞主请求）"""
    audit_entry = {
        'user_id': getattr(g, 'current_user', {}).get('user_id'),
        'username': getattr(g, 'current_user', {}).get('username', 'anonymous'),
        'action': action,        # LOGIN / QUERY / EXPORT / CREATE / UPDATE / DELETE / CONFIG
        'resource': resource,    # 操作的资源路径
        'detail': json.dumps(detail, ensure_ascii=False) if detail else None,
        'ip_address': request.headers.get('X-Forwarded-For', request.remote_addr),
        'user_agent': request.headers.get('User-Agent', '')[:512],
        'response_status': status,
    }
    # 使用线程池异步写入，不阻塞API响应
    executor.submit(_write_audit_log, audit_entry)
```

| 审计操作类型 | 触发时机 | 记录内容 |
|---|---|---|
| **LOGIN** | 登录成功/失败 | 用户名, IP, 成功/失败状态 |
| **QUERY** | API数据查询 | 查询参数, 返回条数, 耗时 |
| **EXPORT** | 数据导出 | 导出类型(CSV/Excel), 条数, 查询条件 |
| **CREATE** | 创建用户/角色 | 被创建对象信息, 创建者 |
| **UPDATE** | 修改用户/配置/报警规则 | 变更前后值 (diff) |
| **DELETE** | 删除用户 | 被删除用户信息 |
| **CONFIG** | 系统配置变更 | 配置项名, 旧值, 新值 |

---

## 16. 部署架构与运维设计

### 16.1 物理部署拓扑

```
┌────────────────────────────────────────────────────────────┐
│                    内网网段 10.0.0.0/16                      │
│                                                              │
│  ┌──────────────────────┐   ┌──────────────────────┐       │
│  │  node1 (8C32G)       │   │  node2 (8C32G)       │       │
│  │  ┌────────────────┐  │   │  ┌────────────────┐  │       │
│  │  │ Kafka Broker 1 │  │   │  │ Kafka Broker 2 │  │       │
│  │  │ ZK Server      │  │   │  │ ZK Server      │  │       │
│  │  └────────────────┘  │   │  └────────────────┘  │       │
│  └──────────────────────┘   └──────────────────────┘       │
│                                                              │
│  ┌──────────────────────┐   ┌──────────────────────┐       │
│  │  node3 (8C32G)       │   │  node4 (16C64G)      │       │
│  │  ┌────────────────┐  │   │  ┌────────────────┐  │       │
│  │  │ Kafka Broker 3 │  │   │  │ MySQL Master   │  │       │
│  │  │ ZK Server      │  │   │  │ :3306          │  │       │
│  │  └────────────────┘  │   │  └────────────────┘  │       │
│  └──────────────────────┘   └──────────────────────┘       │
│                                                              │
│  ┌──────────────────────┐   ┌──────────────────────┐       │
│  │  node5 (16C64G)      │   │  node6 (16C64G)      │       │
│  │  ┌────────────────┐  │   │  ┌────────────────┐  │       │
│  │  │ MySQL Slave 1  │  │   │  │ MySQL Slave 2  │  │       │
│  │  │ :3306          │  │   │  │ :3306          │  │       │
│  │  └────────────────┘  │   │  └────────────────┘  │       │
│  └──────────────────────┘   └──────────────────────┘       │
│                                                              │
│  ┌──────────────────────────────────────────────────┐       │
│  │  Spark Cluster (YARN, 共40核/160GB)               │       │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐         │       │
│  │  │ Executor1│ │ Executor2│ │ Executor3│  ...×5  │       │
│  │  │ 8C32G    │ │ 8C32G    │ │ 8C32G    │         │       │
│  │  └──────────┘ └──────────┘ └──────────┘         │       │
│  └──────────────────────────────────────────────────┘       │
│                                                              │
│  ┌──────────────────────┐   ┌──────────────────────┐       │
│  │  node7 (4C8G)        │   │  node8 (4C8G)        │       │
│  │  ┌────────────────┐  │   │  ┌────────────────┐  │       │
│  │  │ Flask API 1    │  │   │  │ Flask API 2    │  │       │
│  │  │ :5000          │  │   │  │ :5000          │  │       │
│  │  │ Gunicorn 4w    │  │   │  │ Gunicorn 4w    │  │       │
│  │  └────────────────┘  │   │  └────────────────┘  │       │
│  └──────────────────────┘   └──────────────────────┘       │
│           ↓                           ↓                     │
│  ┌──────────────────────────────────────────────────┐       │
│  │  node9 (2C4G): Nginx 反向代理 + Vue 静态资源     │       │
│  │  :80 (HTTP) / :443 (HTTPS)                       │       │
│  │  upstream flask_backend { node7:5000, node8:5000 }│       │
│  └──────────────────────────────────────────────────┘       │
│                                                              │
│  ┌──────────────────────┐                                   │
│  │  node10-11 (4C8G×2)  │                                   │
│  │  弹幕采集器 × 2 节点  │                                   │
│  └──────────────────────┘                                   │
└────────────────────────────────────────────────────────────┘
```

### 16.2 健康检查与监控

| 组件 | 健康检查方式 | 监控指标 | 报警阈值 |
|---|---|---|---|
| 📡 采集器 | MySQL collector_heartbeat 表, 5分钟无更新=异常 | 采集速率, API错误率, 延迟 | 速率下降50% |
| 📨 Kafka | `kafka-run-class.sh kafka.tools.GetOffsetShell` | Broker存活, 分区同步, Lag | Lag > 100万 |
| ⚡ Spark | YARN ResourceManager API | 处理延迟, 失败率, GC时间 | 延迟 > 5s |
| 🧠 NLP | 处理超时/异常退出计数 | 处理速率, 超时率 | 超时率 > 5% |
| 🗄️ MySQL | `mysqladmin ping` + 主从同步延迟 | QPS, 连接数, 主从延迟, 慢查询 | 延迟 > 5s |
| 🔧 Flask | `/api/v1/health` 端点 (200 = 正常) | 响应P95, QPS, 错误率 | P95 > 500ms |
| 📊 Vue | Nginx stub_status | 并发连接, 响应时间 | 5xx > 1% |

### 16.3 系统启动顺序

```
启动顺序 (严格依赖):

Phase 1: 基础设施
  1. 启动 MySQL 集群 (Master → Slave1 → Slave2 → 验证主从同步)
  2. 启动 Kafka 集群 (Broker1 → Broker2 → Broker3 → 验证ISR)
  3. 验证 MySQL + Kafka 连通性

Phase 2: 数据处理
  4. 启动 Spark Streaming (YARN Client模式 → 等待Application ACCEPTED)
  5. 验证 Spark 消费 Kafka (检查Lag是否正常减少)
  6. 启动弹幕采集器 (验证Kafka写入正常)

Phase 3: 服务层
  7. 启动 Flask API 服务 (Gunicorn → 验证健康检查端点)
  8. 验证 Flask → MySQL 连通性

Phase 4: 前端
  9. 启动 Nginx (验证反向代理 → Flask)
  10. 验证大屏WebSocket连接
```

---

## 17. 附录：技术指标与配置

### 17.1 核心依赖版本清单

| 组件 | 版本 | 用途 |
|---|---|---|
| **Python** | 3.12.0 | 采集器 / NLP Worker / Flask API |
| **Scala** | 2.13.10 | Spark Streaming 编译 |
| **Apache Spark** | 3.3.1 | 实时流计算 + 离线分析 |
| **Apache Kafka** | 3.5.0 | 消息队列 |
| **MySQL** | 8.0.33 | 数据持久化 |
| **jieba** | 0.42.1 | 中文分词 |
| **SnowNLP** | 0.12.3 | 情感分析 |
| **Flask** | 2.3.2 | RESTful API |
| **Flask-SocketIO** | 5.3.4 | WebSocket推送 |
| **Flask-CORS** | 4.0.0 | 跨域支持 |
| **Flask-Limiter** | 3.3.1 | 速率限制 |
| **PyJWT** | 2.7.0 | JWT Token |
| **bcrypt** | 4.0.1 | 密码哈希 |
| **PyMySQL** | 1.1.0 | MySQL驱动 |
| **Gunicorn** | 21.2.0 | WSGI服务器 |
| **Vue** | 3.3.4 | 前端框架 |
| **ECharts** | 5.4.3 | 数据可视化 |
| **Pinia** | 2.1.6 | 状态管理 |
| **Vue Router** | 4.2.4 | 路由管理 |
| **Socket.IO Client** | 4.7.2 | WebSocket客户端 |

### 17.2 性能指标汇总

| 指标 | 目标值 | 测量方法 |
|---|---|---|
| 弹幕端到端延迟 (采集→大屏) | ≤ 3s (P99) | Kafka时间戳 → 前端接收时间 |
| NLP情感分类准确率 (F1) | ≥ 0.85 | 人工标注5000条样本对比 |
| 舆情报警触发时效 | ≤ 10s | 异常检测时间戳 → 推送时间 |
| 大屏刷新频率 | ≤ 2s | 前端定时器间隔 |
| 弹幕处理吞吐量 | ≥ 5亿条/日 | Kafka + MySQL计数 |
| 峰值DPM处理 | ≥ 50,000 DPM/单视频 | 压力测试 |
| API响应时间 | ≤ 200ms (P95) | Gunicorn access log |
| 系统可用性 | ≥ 99.9% | 监控探针 |
| WebSocket并发 | ≥ 500连接 | SocketIO连接计数 |

### 17.3 配置文件模板

```yaml
# config/production.yaml — 生产环境配置
kafka:
  bootstrap_servers: "node1:9092,node2:9092,node3:9092"
  topics:
    raw: "bilibili.danmaku.raw"
    nlp_result: "bilibili.danmaku.nlp_result"
    alarm: "bilibili.danmaku.alarm"
    video_meta: "bilibili.video.meta"
    hotwords: "bilibili.danmaku.hotwords"

mysql:
  master:
    host: "node4"
    port: 3306
    database: "bilibili_rt"
    pool_size: 20
  slaves:
    - host: "node5"
      port: 3306
    - host: "node6"
      port: 3306

spark:
  app_name: "BilibiliDanmakuSentiment"
  batch_duration: "2s"
  executor_instances: 5
  executor_memory: "8g"
  executor_cores: 4
  checkpoint_dir: "hdfs://node1:9000/spark/checkpoint/bilibili"

nlp:
  worker_pool_size: 4
  batch_max_size: 1000
  timeout_seconds: 5
  model_type: "snownlp"  # snownlp / bert-onnx
  user_dict: "data/bilibili_danmaku_dict.txt"
  stopwords: "data/stopwords_bilibili.txt"
  aggressive_words: "data/aggressive_words.txt"

flask:
  secret_key: "${SECRET_KEY}"
  jwt_expiration_hours: 2
  refresh_token_expiration_days: 7
  bcrypt_cost_factor: 12
  cors_origins:
    - "https://dashboard.bilibili-opinion.com"
    - "https://admin.bilibili-opinion.com"

alarm:
  sentiment_crash:
    negative_ratio_threshold: 0.60
    surge_multiplier: 2.0
    min_danmaku_count: 100
  dpm_spike:
    surge_multiplier: 5.0
    min_dpm: 500
  aggressive_surge:
    aggressive_ratio_threshold: 0.15
    surge_multiplier: 3.0
    min_count: 50
  water_army:
    duplicate_ratio_threshold: 0.40
    sender_dedup_threshold: 0.20

monitoring:
  collector_heartbeat_interval: 300  # 5分钟
  kafka_lag_threshold: 1000000       # 100万
  spark_latency_threshold: 5000      # 5秒
  mysql_replication_lag_threshold: 5000  # 5秒
  api_p95_threshold: 500             # 500ms
```

---

> **文档结束**
>
> *本文档由舆情大数据架构团队编制，版本 V1.0，基于 BRD V1.0 和 C4 架构视图生成。*
> *涵盖 C4 Level 1-4 四层架构视图、10个核心模块的详细设计、完整数据库设计、API接口规格、前端大屏设计、安全体系设计和部署运维方案。*
> *如有疑问，请联系项目技术负责人。*
