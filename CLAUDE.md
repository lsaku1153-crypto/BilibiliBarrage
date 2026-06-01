# CLAUDE.md — Bilibili弹幕情感分析与舆情监控平台

## 项目概况

- **项目名称**：基于实时弹幕流的B站热门视频情感分析与舆情监控平台
- **技术栈**：Python 3.12 / Scala 2.13 + Spark 3.3.1 / Kafka 3.x / MySQL 8.0 / Flask 2.3 / Vue 3 + ECharts 5
- **GitHub 仓库**：https://github.com/lsaku1153-crypto/BilibiliBarrage
- **分支**：main

## 团队分工（4人）

| 模块 | 负责内容 | 技术栈 | 负责人 |
|---|---|---|---|
| 4.1 数据采集与接入 | 弹幕API采集器、Kafka写入 | Python 3.12 | 队友A |
| 4.2 实时计算 + NLP + 离线分析 | Spark Streaming、SparkSQL、ALS推荐 | Scala 2.13 + Python NLP | 队友B |
| **4.3 后端管理与API** | **Flask API、JWT认证、RBAC权限、WebSocket推送** | **Python 3.12 + Flask** | **当前用户** |
| 4.4 前端展示与舆情大屏 | Vue 3 + ECharts 大屏 + 管理后台 | Vue 3 | 队友C |

## 当前用户负责的模块：4.3 后端管理与API

### 核心职责（不需要爬虫）

1. 查询 MySQL（读队友写入的 rt_* 和 opinion_* 表）
2. JWT 认证 + RBAC 鉴权
3. 返回 JSON 给前端 + WebSocket 推送报警

### 开发进度 (最后更新: 2026-06-01)

#### 模块 4.3 后端 API — 已完成

| 文件 | 状态 | 说明 |
|---|---|---|
| `app.py` | ✅ 完成 | Flask 工厂 + 蓝图注册 + CORS/JWT/SocketIO |
| `config.py` | ✅ 完成 | 三库配置 + JWT + 限流 + 缓存 |
| `db.py` | ✅ 完成 | DBUtils 连接池 (bilibili_mgmt/rt/offline 三库) |
| `decorators.py` | ✅ 完成 | @require_auth (JWT) + @require_permission (RBAC) |
| `blueprints/auth.py` | ✅ 完成 | POST /login, /refresh, GET /me |
| `blueprints/admin.py` | ✅ 完成 | 用户CRUD + 角色列表 + 审计日志 |
| `blueprints/realtime.py` | ✅ 完成 | 7 端点: sentiment/dpm/hotwords/alarms/up-index/hot-videos/water-army |
| `blueprints/offline.py` | ✅ 完成 | 7 端点: trend/up-health/wordcloud/engagement-link/churn-risk/partition-ranking/user-profile |
| `blueprints/recommend.py` | ✅ 完成 | 2 端点: videos/similar-opinion |
| `services/auth_service.py` | ✅ 完成 | bcrypt + JWT 生成/刷新 + 用户创建 |
| `services/opinion_service.py` | ✅ 完成 | ~450行: 16个查询方法 + UP隔离 + sort_by白名单 + 2秒短缓存 + 分页 |
| `init_mgmt_db.sql` | ✅ 完成 | 管理库完整 DDL + 初始数据 |
| `requirements.txt` | ✅ 完成 | Flask 2.3 + gevent + DBUtils + bcrypt |
| `模块CD接口文档.md` | ✅ 完成 | 25个API端点完整规范，含请求/响应示例和前端用法 |

**共 16 个 REST 端点 + WebSocket 报警推送**，覆盖接口文档 5.3 节全部数据查询需求。

- 默认 ADMIN 账号: `admin` / `admin123`
- 管理库 `bilibili_mgmt` 完全由模块4.3掌控
- 实时/离线表 DDL 已从队友获取，SQL 查询全部补全
- 语法验证: 5/5 Python 文件通过 `ast.parse`，16/16 导入链路一致

#### 队友模块（已拉取 + 编译验证）

| 模块 | 路径 | 编译 | 运行 |
|---|---|---|---|
| 数据采集 (队友A) | `collector/bilibili-generator/` | ✅ 编译通过 | ⚠️ 需 Kafka |
| 实时计算 (队友B) | `collector/bilibili-spark/` | ✅ 编译通过 (9 Scala 文件) | ⚠️ 需 Kafka + Spark + MySQL + Python NLP |
| 公共模型 | `collector/bilibili-common/` | ✅ 编译通过 (7 Scala 文件) | — |
| 离线分析 (队友B) | `spark/bilibili-offline-engine/` | 未编译 | 等待后续验证 |

#### 本机环境状态

| 工具 | 版本 | 路径 | 状态 |
|---|---|---|---|
| Java | 1.8.0_371 | `D:\Programming_Data\JAVA\JDK` | ✅ |
| Scala | 2.13.10 | `D:\OSTEST\scala` | ✅ |
| Maven | 3.6.3 | `D:\Maven` | ✅ (已修复) |
| Spark | 3.3.1 | `D:\OSTEST\spark\spark-3.3.1-bin-hadoop3-scala2.13` | ⚠️ 已安装，缺 Kafka/MySQL 无法联调 |
| Kafka | — | — | ❌ 未安装 |
| MySQL | — | — | ❌ 未安装 |
| Python | — | 仅 Windows Store 存根 | ❌ 未安装 (NLP 需要 jieba+snownlp) |

#### 已修复的问题

1. **Maven 启动失败** — `D:\Maven\boot\` 下存在重复的 `plexus-classworlds-2.6.0.jar` 和 `2.8.0.jar`，glob 匹配到多个导致 classpath 错误。已移除 2.8.0。
2. **maven-assembly-plugin 打包失败** — 根 `pom.xml` 中 plugin 配置被整体注释，已补回 `descriptorRefs` 配置。已推送至 GitHub (`f2c9a91`)。

#### 新增测试工具

- `collector/bilibili-generator/src/test/scala/.../LocalTestGenerator.scala` — 无需 Kafka，直接输出弹幕 JSONL 到本地文件，用于验证生成逻辑。用法：`java -cp <fat-jar> com.bilibili.opinion.generator.LocalTestGenerator --count 100 --output test.jsonl`

### 模块目录结构

```
backend/
├── app.py                    # Flask 工厂入口 ✅
├── config.py                 # 数据库/JWT/CORS 配置 ✅
├── db.py                     # DBUtils 连接池 (三库) ✅
├── decorators.py             # require_auth、require_permission 装饰器 ✅
├── init_mgmt_db.sql          # 管理库 DDL + 初始数据 ✅
├── requirements.txt          # Python 依赖 ✅
├── 模块CD接口文档.md          # 25个API端点完整规范 ✅
├── blueprints/
│   ├── auth.py               # /api/v1/auth/* ✅
│   ├── realtime.py           # /api/v1/opinion/realtime/* ✅ (7端点)
│   ├── offline.py            # /api/v1/opinion/offline/* ✅ (7端点)
│   ├── admin.py              # /api/v1/admin/* ✅
│   └── recommend.py          # /api/v1/opinion/recommend/* ✅ (2端点)
└── services/
    ├── auth_service.py       # ✅
    └── opinion_service.py    # ✅ (~450行, 16查询方法)
```

### 学习路径文档

详见 `Flask后端API模块_学习路径.md`（Day 1-5 学习计划）

### 关键业务文档

- `B站弹幕情感分析与舆情监控平台_BRD_V1.0.md` — 业务需求文档
- `B站弹幕情感分析与舆情监控平台_详细设计说明书_V1.0.md` — 详细设计说明书（含 C4 架构）
- `collector/模块AB接口文档.md` — 模块4.1→下游接口规范（实时表 + Kafka Schema）
- `spark/模块BC接口文档.md` — 模块4.2→下游接口规范（离线表 + 推荐表 + SQL模板）
- `backend/模块CD接口文档.md` — 模块4.3→4.4接口规范（25个API + WebSocket）

### API 端点速查 (16个数据端点)

| 分类 | 端点 | 数据源 |
|---|---|---|
| 实时 | `/opinion/realtime/sentiment` | rt_sentiment_dist |
| 实时 | `/opinion/realtime/dpm` | rt_dpm_stats |
| 实时 | `/opinion/realtime/hot-videos` | rt_dpm_stats (DPM排行) |
| 实时 | `/opinion/realtime/hotwords` | rt_hotwords |
| 实时 | `/opinion/realtime/alarms` | rt_alarm_events |
| 实时 | `/opinion/realtime/up-index` | rt_up_sentiment_index |
| 实时 | `/opinion/realtime/water-army` | rt_water_army_suspect |
| 离线 | `/opinion/offline/trend` | opinion_trend_history |
| 离线 | `/opinion/offline/up-health` | up_health_daily |
| 离线 | `/opinion/offline/wordcloud` | wordcloud_daily |
| 离线 | `/opinion/offline/engagement-link` | danmaku_engagement_link |
| 离线 | `/opinion/offline/churn-risk` | up_churn_risk |
| 离线 | `/opinion/offline/partition-ranking` | partition_ranking_daily |
| 离线 | `/opinion/offline/user-profile` | user_activity_profile |
| 推荐 | `/opinion/recommend/videos` | hybrid_opinion_recommend |
| 推荐 | `/opinion/recommend/similar-opinion` | offline_opinion_recommendation |

### 需要注意的坑

1. 参数校验：page_size 上限 100，sort_by 必须白名单
2. SQL 注入：排序字段不能用参数化，必须白名单后再拼 SQL
3. UP 角色数据隔离：统一在 Service 层注入 WHERE up_id 过滤
4. 连接池：用 DBUtils.PooledDB，不要每次请求 new 连接
5. 高频接口缓存：sentiment/dpm/hotwords 加 2 秒短缓存防止前端轮询打爆 MySQL

## 技术约束（BRD 明确）

- **严禁使用**：Redis、Hadoop HDFS、Docker/K8s、Flink、Structured Streaming
- **数据库**：只用 MySQL 8.0，不引入额外缓存中间件
- **流计算**：只用 Spark Streaming DStream API（Scala 2.13.10）

## 用户角色

| 角色 | 权限范围 |
|---|---|
| 👑 ADMIN | 全局管理 |
| 🛡️ AUDITOR | 全平台查看 |
| 👤 UP | 仅自有视频数据 |
| 📊 OPERATOR | 旗下UP主数据 |
