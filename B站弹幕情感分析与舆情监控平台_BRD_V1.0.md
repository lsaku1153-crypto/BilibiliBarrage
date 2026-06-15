# 基于实时弹幕流的B站热门视频情感分析与舆情监控平台 — 业务需求文档（BRD）

---

## 1. 文档信息与目录

### 1.1 文档基本信息

| 属性 | 内容 |
|---|---|
| **文档名称** | 基于实时弹幕流的B站热门视频情感分析与舆情监控平台 — 业务需求文档（BRD） |
| **文档版本** | V1.0 |
| **文档状态** | 草稿 |
| **作者** | 舆情大数据架构团队 |
| **密级** | 内部机密 |
| **创建日期** | 2026-05-22 |
| **最后更新** | 2026-05-22 |
| **审批人** | 待定 |
| **适用范围** | 本项目全体项目组成员、产品经理、技术负责人、平台运营团队、内容安全团队 |

### 1.2 修订历史

| 版本 | 日期 | 修订人 | 修订说明 |
|---|---|---|---|
| V1.0 | 2026-05-22 | 舆情大数据架构团队 | 初始版本，完成全部核心章节编制 |

### 1.3 名词与术语解释

| 术语/缩写 | 全称 | 解释 |
|---|---|---|
| **B站** | Bilibili | 中国领先的年轻人文化社区和弹幕视频平台，拥有海量弹幕评论数据 |
| **弹幕** | Danmaku / Barrage | 用户观看视频时发送的实时评论文字，以滚动字幕形式覆盖在视频画面上方 |
| **DPM** | Danmaku Per Minute | 每分钟弹幕发送数量，衡量视频热度和观众参与度的核心指标 |
| **NLP** | Natural Language Processing | 自然语言处理，本平台用于对弹幕文本进行分词、情感分析和关键词提取 |
| **情感极性** | Sentiment Polarity | 文本表达的情感倾向，分为正向（Positive）、负向（Negative）、中性（Neutral） |
| **词云** | Word Cloud | 对文本中高频关键词进行可视化展示的图形，字号越大表示频率越高 |
| **网暴** | Cyber Violence / Online Harassment | 大量用户通过弹幕对UP主或其他观众进行言语攻击的行为 |
| **黑公关** | Black PR | 有组织的批量负面舆论攻击，通常表现为短时间内大量相似负面弹幕刷屏 |
| **水军** | Spam Army / Water Army | 批量注册的虚假账号，用于刷弹幕、刷评论、操控舆论方向 |
| **UP主** | Uploader | B站视频创作者/上传者 |
| **MCN** | Multi-Channel Network | 多频道网络机构，签约和管理多个UP主的经纪运营公司 |
| **ALS** | Alternating Least Squares | 交替最小二乘法，一种协同过滤推荐算法 |
| **RBAC** | Role-Based Access Control | 基于角色的访问控制 |
| **JWT** | JSON Web Token | 一种用于身份认证的 JSON 格式令牌 |
| **QPS** | Queries Per Second | 每秒查询数 |
| **Kafka** | Apache Kafka | 分布式消息队列/流处理平台 |
| **Spark Streaming** | Apache Spark Streaming | 基于微批处理的实时流计算引擎 |
| **SparkSQL** | Apache Spark SQL | Spark 的 SQL 查询引擎，用于离线批量分析 |
| **Flask** | Python Flask | 轻量级 Python Web 框架 |
| **Vue 3** | Vue.js 3.x | 渐进式 JavaScript 前端框架 |
| **ECharts** | Apache ECharts | 开源数据可视化图表库 |

### 1.4 目录

1. [文档信息与目录](#1-文档信息与目录)
2. [项目背景与目标](#2-项目背景与目标)
3. [业务范围与边界](#3-业务范围与边界)
4. [核心功能需求](#4-核心功能需求)
   - 4.1 数据采集与实时分析模块
   - 4.2 离线分析与关联推荐模块
   - 4.3 后端管理与 API 模块（Python-Flask）
   - 4.4 前端展示与舆情大屏模块（Vue + ECharts）
5. [非功能需求、技术选型约束、风险与假设](#5-非功能需求技术选型约束风险与假设)

---

## 2. 项目背景与目标

### 2.1 舆情痛点深度分析

B站作为中国最具影响力的弹幕视频平台，每日产生数十亿条弹幕内容。这些实时、碎片化的弹幕数据中蕴含巨大的舆情价值，但同时也带来了严峻的监控挑战。当前平台面临以下六大核心痛点：

#### 2.1.1 弹幕信息密度极高且碎片化严重

- **现状描述**：一个热门视频高峰时段每分钟弹幕发送量可达 5,000 ~ 20,000 条，弹幕内容短（通常 1-20 个汉字），夹杂网络流行语、谐音、颜文字、缩写词（如"yyds"、"u1s1"、"awsl"），语义碎片化程度极高。
- **深层影响**：
  - 人工审核完全不可行：以每分钟 10,000 条弹幕计，即使一个审核员每秒阅读 3 条弹幕，也需要 55 个审核员同时工作才能覆盖单个热门视频的实时弹幕流。
  - 传统关键词匹配失效：用户通过谐音、拆字、拼音首字母缩写绕过敏感词过滤（如用"shabi"替代"傻X"），静态关键词库覆盖率和准确率极低。
  - 文本噪音干扰大：大量弹幕为无意义的刷屏内容（如"打卡"、"23333"、"前方高能"），淹没真正的舆情信号。

#### 2.1.2 网暴与黑公关无法实时预警

- **现状描述**：UP主遭遇有组织的网暴时，往往需要数小时甚至数天才能通过粉丝举报→客服受理→人工审核的路径获得平台介入处理。
- **深层影响**：
  - 网暴弹幕冲击UP主心理：短时间内涌入大量人身攻击弹幕，UP主可能产生严重的心理创伤，甚至导致退网。
  - 黑公关操控舆论：竞争对手通过水军账号在特定时间点（如视频高潮段落）批量发送负面弹幕，影响新观众的观感和对UP主的评价。
  - 舆论危机窗口期过长：从网暴开始到平台介入的平均延迟超过 6 小时，这期间负面弹幕已经"烧穿"整个视频弹幕池。
- **典型案例**：
  - 某头部UP主因争议事件在 30 分钟内收到超过 5 万条负面弹幕，其中包含大量人身攻击内容，但因缺乏实时预警机制，UP主和平台均未能第一时间响应。
  - 某品牌商单视频遭竞品水军刷屏攻击，导致品牌方对UP主商业价值产生质疑，直接损失数万元商单收入。

#### 2.1.3 无法量化观众真实情感波动

- **现状描述**：UP主和MCN机构主要依赖播放量、点赞数、投币数等粗粒度指标评价视频效果，无法感知观众在视频不同时间节点的真实情感反应。
- **深层影响**：
  - 视频"爆点"无法定位：不知道视频的哪个片段引发了观众的强烈正面情感（如爆笑、感动、震撼），无法复现创作成功模式。
  - 视频"槽点"无法识别：不知道哪个片段引发了观众的负面情感（如反感、尴尬、厌恶），无法针对性优化。
  - 失去精准运营机会：无法根据观众情感反应在视频中精准植入广告或互动引导，广告收益和粉丝转化率低。

#### 2.1.4 突发恶性刷屏舆情缺乏秒级预警

- **现状描述**：当某一事件引爆全网讨论时（如社会热点、娱乐圈大瓜、平台争议决策），相关视频弹幕会在秒级时间窗口内爆发式增长，传统监控手段完全无法应对。
- **深层影响**：
  - 平台级舆情失控风险：某社会事件相关视频弹幕量瞬间飙升数十倍，平台不知情，监管部门质询时拿不出数据支撑。
  - 谣言弹幕扩散：突发事件中，虚假信息通过弹幕快速传播（如"XXX已经实锤了"），缺乏实时核验和标记机制。
  - 群体情绪极化：弹幕的高密度和匿名性容易引发群体情绪共振，观众的负面情绪在短短几分钟内被放大到极端水平，形成"弹幕狂欢"式的情绪失控。

#### 2.1.5 UP主粉丝情感满意度难以量化评估

- **现状描述**：UP主仅通过评论区留言和私信感知粉丝态度，缺乏系统性、数字化的粉丝情感满意度评分机制。
- **深层影响**：
  - MCN机构无法评估旗下UP主的粉丝健康度，难以及时发现"人设崩塌"风险。
  - UP主无法知道哪些内容调整（如更新频率、内容方向、风格变化）引起了粉丝正面或负面反应。
  - 商业合作难以量化UP主的"粉丝口碑"指标，品牌方只能依赖简单的粉丝数做决策。

#### 2.1.6 跨视频、跨UP主的舆情趋势无法宏观感知

- **现状描述**：平台运营方无法从全局视角观察哪些话题正在上升、哪些UP主粉丝情感出现恶化趋势、哪个内容分区整体口碑在下降。
- **深层影响**：
  - 内容策略决策失误：无法基于宏观舆情趋势调整平台推荐算法权重和运营资源分配。
  - 分区运营效果无法评估：不知道"知识区"vs"生活区"的整体观众满意度和弹幕质量差异。
  - 竞品对比缺失：无法将自家签约UP主的情感数据与同分区竞品UP主做横向对比。

### 2.2 平台核心业务目标

基于上述痛点分析，本平台确定以下可量化的核心业务目标：

| 序号 | 核心业务目标 | 目标指标 | 目标值 | 衡量方式 |
|---|---|---|---|---|
| 1 | **弹幕端到端处理延迟** | 弹幕从采集到前端大屏可视化的完整链路时延 | ≤ 3 秒（P99） | 在Kafka生产者端嵌入时间戳，在大屏端记录接收时间，计算差值 |
| 2 | **NLP情感分类准确率** | 弹幕文本情感三分类（正/中/负）与人工标注的一致性 | ≥ 85%（F1 Score） | 随机抽取 5,000 条弹幕做人工标注，与模型预测对比计算 F1 |
| 3 | **舆情异常报警触发时效** | 检测到恶意舆情到发出报警通知的时间间隔 | ≤ 10 秒 | 在检测逻辑中记录触发时间戳，与报警推送时间对比 |
| 4 | **高频关键词提取准确率** | 滑动窗口内提取的 Top 20 关键词与实际弹幕高频词的一致性 | ≥ 90%（以人工抽样评估） | 每小时随机抽取 10 个窗口做人工对比评估 |
| 5 | **数据大屏刷新频率** | 前端数据大屏的界面刷新间隔 | ≤ 2 秒 | 前端定时器轮询间隔 |
| 6 | **弹幕处理吞吐量** | 系统可稳定处理的单日弹幕总量 | ≥ 5 亿条 | 压力测试与生产环境实测 |
| 7 | **峰值DPM处理能力** | 单视频可承受的峰值弹幕发送速率 | ≥ 50,000 DPM | 压力测试模拟高密度弹幕注入 |
| 8 | **API 查询响应时间** | 后端 API 在 1000 QPS下的平均响应时间 | ≤ 200ms（P95） | 压力测试工具统计 |
| 9 | **系统可用性** | 监控平台自身正常运行时间占比 | ≥ 99.9% | 监控探针定期检测 |
| 10 | **离线舆情报告生成时效** | T+1 日级别舆情分析报告完成时间 | 每日凌晨 06:00 前完成 | 调度系统任务完成时间监控 |

### 2.3 核心用户角色与诉求

#### 2.3.1 视频UP主（Uploader）

| 维度 | 描述 |
|---|---|
| **角色定义** | B站视频创作者，拥有自己的频道和粉丝群体，是内容生态的核心生产者 |
| **核心诉求** | 1. 实时查看自己视频的弹幕情感分布和趋势曲线 2. 定位视频中的"高光时刻"（正面情感峰值）和"翻车时刻"（负面情感峰值）3. 接收恶意弹幕刷屏的实时预警 4. 查看粉丝弹幕的情感满意度指数 5. 对比自己多个视频的舆情表现 |
| **使用频率** | 视频发布后 24 小时内高频查看（每 30 分钟-1 小时），之后每日 1-2 次 |
| **关键场景** | 新视频发布后观察弹幕情感曲线，发现"翻车片段"后快速调整；收到网暴预警后第一时间联系平台处理 |

#### 2.3.2 MCN机构运营经理（Operator）

| 维度 | 描述 |
|---|---|
| **角色定义** | 签约和管理多个UP主的经纪运营机构负责人，负责UP主的商业变现和品牌管理 |
| **核心诉求** | 1. 统一查看旗下所有UP主的弹幕舆情总览仪表盘 2. 横向对比不同UP主的粉丝情感健康度 3. 发现需要优先干预的高危UP主（情感评分持续下滑）4. 为商业合作客户提供旗下UP主的粉丝口碑数据报告 5. 接收舆情报警并协调危机公关 |
| **使用频率** | 每日 3-5 次，每次 15-30 分钟 |
| **关键场景** | 月度UP主舆情健康度评估；商单合作前为品牌方提供UP主舆情数据 |

#### 2.3.3 平台内容安全审核员（Auditor）

| 维度 | 描述 |
|---|---|
| **角色定义** | B站平台的内容审核和安全管理人员，负责维护平台的内容生态安全和合规 |
| **核心诉求** | 1. 实时监控全平台弹幕舆情异常（网暴、黑公关、政治敏感、色情低俗）2. 按严重程度分级接收舆情报警（Critical/High/Medium/Low）3. 查看报警视频的详细弹幕上下文和涉事账号列表 4. 生成舆情日报提交管理层 |
| **使用频率** | 值班期间持续在线（4-8 小时），实时监控报警大屏 |
| **关键场景** | 收到 CRITICAL 级别网暴报警后，快速定位涉事视频和UP主，上报管理团队决策 |

#### 2.3.4 系统管理员（Admin）

| 维度 | 描述 |
|---|---|
| **角色定义** | 平台最高权限拥有者，负责系统全局管理、用户权限分配和运维监控 |
| **核心诉求** | 1. 管理和分配平台所有用户的角色与权限 2. 配置NLP情感分析模型参数和报警规则阈值 3. 查看系统健康状态（Kafka Lag、Spark Streaming处理延迟）4. 审计日志查看与安全合规管理 |
| **使用频率** | 每日 2-3 次，每次 15-30 分钟 |
| **关键场景** | 为新入职审核员创建账号并分配 Auditor 角色；调整"网暴"报警的负面弹幕比例阈值 |

#### 2.3.5 用户角色功能权限矩阵总览

| 功能模块 / 角色 | Admin | Auditor | UP主 | Operator |
|---|---|---|---|---|
| 用户与权限管理 | ● | ○ | ○ | ○ |
| 系统配置与报警规则 | ● | ○ | ○ | ○ |
| 全平台弹幕数据查看 | ● | ● | ○ | ● |
| 自有视频弹幕查看 | ○ | ○ | ● | ○ |
| 弹幕情感曲线分析 | ● | ● | ● | ● |
| 舆情报警接收与处置 | ● | ● | ● | ● |
| 条件组合查询 | ● | ● | ○ | ● |
| 离线舆情报表 | ● | ● | ● | ● |
| 高频词云查看 | ● | ● | ● | ● |
| UP主舆情健康度 | ● | ● | ● | ● |
| 视频智能推荐 | ● | ● | ○ | ● |
| 数据导出 | ● | ● | ● | ● |
| 审计日志 | ● | ○ | ○ | ○ |

> ● = 完全权限 ○ = 限自身数据 空白 = 无权限

---

## 3. 业务范围与边界

### 3.1 本期项目核心业务范围（In Scope）

| 序号 | 模块名称 | 详细说明 |
|---|---|---|
| 1 | **弹幕实时流式采集接入** | 通过 Kafka 实时接入B站弹幕数据流（支持 API 轮询采集或模拟WebSocket接入），包含视频ID、视频分区、弹幕文本、弹幕在视频中的相对时间点（VideoTime）、发送者虚拟ID、发送时间戳等核心字段。支持同时监控多个热门视频的弹幕流。 |
| 2 | **NLP分词与情感实时计算** | 使用 Spark Streaming 集成 Python/Scala NLP 处理管线，对每条弹幕实时进行：中文分词、停用词过滤、情感三分类打分（正向/中性/负向概率分布）、高频关键词提取。 |
| 3 | **高频热词与词云统计** | 实时统计各时间窗口内的高频热词（Top 50），支持按视频/分区/全平台维度聚合，输出至MySQL供前端词云图和趋势图使用。 |
| 4 | **实时情感统计与趋势分析** | 计算秒级DPM、实时情感极性分布占比、正负情感极性比值趋势、特定视频时间点情感暴跌检测、热门激进言论捕获率、UP主粉丝情感满意度指数等核心舆情指标。 |
| 5 | **突发舆情异常报警** | 基于 Spark Streaming 实时检测弹幕流中的异常模式：情感极性瞬间逆转、DPM瞬时飙升、特定敏感关键词集群出现，触发分级报警并写入MySQL报警表。 |
| 6 | **离线长周期舆情演变分析** | 使用 SparkSQL 对历史数据进行 T+1 离线分析，产出多视频历史情感走势对比、UP主粉丝情感健康度趋势、视频弹幕高频词云日聚合、分区舆情排行榜等。 |
| 7 | **舆情视频智能推荐反哺** | 结合离线 ALS 协同过滤算法（基于视频的情感走势相似度矩阵）与实时热度推荐，构建混合推荐引擎，为运营人员推荐可能存在相似舆情走向的潜在风险视频。 |
| 8 | **后端API服务** | 使用 Python 3.12 + Flask 构建 RESTful API，提供 JWT 认证鉴权、RBAC 权限控制、MySQL 多条件组合查询、分页、排序与数据导出功能。 |
| 9 | **前端管理后台与舆情大屏** | 使用 Vue 3 + ECharts 构建暗黑科技风监控系统，包含实时弹幕曲线、情感正负占比环形图、高频关键词词云、视频时间轴情感波动热力图、秒级舆情报警弹窗等。 |
| 10 | **RBAC 权限体系** | 完整实现基于角色的访问控制体系，支持 Admin、Auditor、UP主、Operator 四类预设角色的精细化权限管理。 |

### 3.2 业务边界（Out of Scope）

| 序号 | 排除模块 | 排除原因 |
|---|---|---|
| 1 | **B站官方账号一键封禁操作** | 弹幕发送者的封禁、禁言等惩罚操作属于B站平台自身的内容管理后台功能。本平台仅提供舆情分析、预警标记和数据导出功能，产出的高风险账号列表可供B站安全团队导入封禁系统使用。 |
| 2 | **弹幕内容自动删帖/过滤** | 弹幕的自动拦截、过滤或删除属于B站平台的内容安全网关功能。本平台作为外部舆情监控系统，不具备在B站服务器上拦截弹幕的能力。 |
| 3 | **独立爬虫代理IP池的商业化运营** | B站弹幕数据的采集可能需要使用代理IP来规避反爬限制，但代理IP池的建设、维护和商业化运营属于独立的基础设施服务范畴。本平台假设数据采集接口已通过合法合规方式实现。 |
| 4 | **视频播放本身的CDN加速** | 视频流的CDN分发、播放器优化等属于视频基础设施范畴，本平台仅处理弹幕元数据和文本内容。 |
| 5 | **B站用户账号注册与认证** | 本平台的用户体系是独立的后台管理系统用户（运营人员、审核员、UP主），不涉及B站终端用户的注册、登录或身份认证。 |
| 6 | **实时视频内容审核（CV/NLP多模态）** | 对视频画面内容的审核需要计算机视觉模型支持，属于独立的视频内容审核系统范畴。本平台仅对弹幕文本内容做NLP分析。 |
| 7 | **弹幕发送者跨平台身份关联** | 将B站弹幕发送者与微博、抖音等外部平台账号做身份关联需要多平台数据打通和隐私合规评估，不在本期范围。 |
| 8 | **社交媒体舆情（微博/知乎/小红书）** | 本平台当前仅聚焦于B站弹幕舆情分析。其他社交媒体平台的舆情数据采集和分析属于后续迭代扩展范围。 |

---

## 4. 核心功能需求

### 4.1 数据采集与实时分析模块

#### 4.1.1 Kafka Topic 设计

本系统基于 Apache Kafka（集群地址：`node1:9092`）构建弹幕数据采集管道：

| 序号 | Topic 名称 | 分区数 | 副本数 | 说明 | 预估吞吐量（条/秒） |
|---|---|---|---|---|---|
| 1 | `bilibili.danmaku.raw` | 64 | 2 | 全量弹幕原始数据流 | 50,000 ~ 200,000 |
| 2 | `bilibili.danmaku.nlp_result` | 32 | 2 | NLP情感分析结果流 | 50,000 ~ 200,000 |
| 3 | `bilibili.danmaku.alarm` | 8 | 3 | 舆情异常报警事件流 | 10 ~ 500 |
| 4 | `bilibili.video.meta` | 4 | 2 | 视频元数据变更流 | 10 ~ 100 |
| 5 | `bilibili.danmaku.hotwords` | 16 | 1 | 高频热词统计结果流 | 50 ~ 200 |

> **分区策略**：`bilibili.danmaku.raw` 和 `bilibili.danmaku.nlp_result` 使用 `video_id` 的 hash 作为分区键，确保同一视频弹幕有序落入同一分区。`bilibili.danmaku.alarm` 使用 `severity` + `video_id` 组合作为分区键。

#### 4.1.2 详细 JSON 弹幕流数据源定义

##### 4.1.2.1 原始弹幕数据（bilibili.danmaku.raw）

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

| 字段名 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `danmaku_id` | String | 是 | 弹幕唯一 ID |
| `video_id` | String | 是 | B站视频唯一标识（BV号或AV号） |
| `video_title` | String | 是 | 视频标题 |
| `video_partition` | String | 是 | 视频一级分区：科技区/生活区/游戏区/知识区/音乐区等 |
| `video_sub_partition` | String | 否 | 视频二级分区 |
| `up_id` | Long | 是 | UP主用户ID |
| `up_name` | String | 是 | UP主昵称 |
| `danmaku_text` | String | 是 | 弹幕文本内容（UTF-8编码，1-100字符） |
| `danmaku_text_raw` | String | 是 | 弹幕原始文本（含可能的特殊字符） |
| `danmaku_color` | Integer | 否 | 弹幕颜色（十进制RGB值，16777215=白色） |
| `danmaku_mode` | Integer | 是 | 弹幕模式：1=滚动, 4=底部, 5=顶部 |
| `danmaku_font_size` | Integer | 否 | 弹幕字号 |
| `video_time` | Float | 是 | 弹幕在视频中的相对时间点（秒） |
| `send_timestamp` | String | 是 | 弹幕发送时间（ISO 8601，UTC） |
| `sender_uid` | Long | 是 | 发送者B站UID |
| `sender_uid_hash` | String | 是 | 发送者UID哈希值（匿名化处理） |
| `sender_is_vip` | Boolean | 否 | 发送者是否为大会员 |
| `sender_level` | Integer | 否 | 发送者B站等级（0-6） |
| `danmaku_pool` | Integer | 是 | 弹幕池：0=普通池, 1=字幕池, 2=特殊池 |
| `collect_timestamp` | String | 是 | 平台采集该弹幕的时间戳 |

##### 4.1.2.2 NLP情感分析结果数据（bilibili.danmaku.nlp_result）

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

| 字段名 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `danmaku_id` | String | 是 | 关联原始弹幕ID |
| `video_id` | String | 是 | 关联视频ID |
| `sentiment_label` | String | 是 | 情感分类：POSITIVE/NEUTRAL/NEGATIVE |
| `sentiment_positive_score` | Float | 是 | 正向情感概率（0.0000~1.0000） |
| `sentiment_negative_score` | Float | 是 | 负向情感概率（0.0000~1.0000） |
| `is_aggressive` | Boolean | 是 | 是否包含攻击性言论 |
| `is_spam` | Boolean | 是 | 是否为垃圾弹幕 |
| `keywords` | Array[String] | 是 | 提取的关键词列表（Top 2-5） |
| `contains_sensitive` | Boolean | 是 | 是否包含敏感内容 |

##### 4.1.2.3 舆情报警事件数据（bilibili.danmaku.alarm）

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
  "sample_danmaku": ["这也太坑了吧！！", "品牌方出来解释！", "退钱退钱！！！", "取关了 太恶心了"],
  "top_keywords": ["退钱", "取关", "太坑", "恶心"],
  "estimated_affected_viewers": 25000
}
```

#### 4.1.3 核心实时分析指标

| 序号 | 指标名称 | 指标说明 | 计算维度 | 窗口定义 | 输出频率 |
|---|---|---|---|---|---|
| 1 | **秒级弹幕发送速率（DPM）** | 每个视频每分钟弹幕发送数量 | video_id, video_partition | 滑动窗口 60s，更新间隔 2s | 2 秒 |
| 2 | **实时情感极性分布占比** | Positive/Neutral/Negative 弹幕百分比 | video_id, up_id, video_partition | 滑动窗口 30s + 累计 5min | 5 秒 |
| 3 | **正负情感极性比值趋势** | Positive/(Negative+1) 连续趋势，比值骤降=舆情恶化 | video_id, up_id | 滑动窗口 30s | 5 秒 |
| 4 | **10秒滑动窗口高频词 Top 20** | 最近10秒窗口高频关键词，用于词云渲染 | video_id, video_partition, global | 滑动窗口 10s | 2 秒 |
| 5 | **特定视频时间点情感暴跌预警** | Positive Ratio 瞬间下降幅度超过阈值 | video_id, video_time_range | 滑动窗口 10s，与前一窗口对比 | 触发即推送 |
| 6 | **热门激进言论捕获率** | 窗口内 is_aggressive=true 弹幕占比 | video_id, up_id | 滑动窗口 30s | 10 秒 |
| 7 | **UP主粉丝情感满意度指数** | 综合 PositiveRatio×(1-AggressiveRatio)×活跃度 的加权指数(0-100) | up_id | 滑动窗口 5min | 30 秒 |
| 8 | **全服突发热点视频 Top 20** | DPM 增长率最高的视频排行 | video_id, video_partition | DPM 5min窗口 vs 前30min均值 | 30 秒 |
| 9 | **实时水军/刷屏嫌疑视频标记** | 文本重复率>40% 且 sender去重率<20% | video_id | 滑动窗口 30s | 10 秒 |
| 10 | **弹幕活跃观众实时估数** | 窗口内去重 sender_uid_hash 数量 | video_id | 滑动窗口 1min | 10 秒 |
| 11 | **分区实时舆情热度排行** | 各分区 DPM 总量排名和情感健康度评分 | video_partition | 滑动窗口 5min | 30 秒 |
| 12 | **弹幕文本质量评分** | 有意义弹幕（非纯数字/表情/打卡）占比 | video_id | 滑动窗口 1min | 10 秒 |

#### 4.1.4 Spark Streaming 内部 NLP 处理管线设计

本平台的核心技术挑战在于：在 Spark Streaming（Scala 2.13.10 / Spark 3.3.1）的 DStream 算子内部调用 NLP（分词 + 情感分析）模型。由于 Spark Streaming 运行在 JVM 上，而主流中文 NLP 库（如 jieba、SnowNLP）为 Python 生态，需采用以下方案：

```
Scala DStream Pipeline                          Python NLP Service
┌──────────────────────────────────┐          ┌──────────────────────────────┐
│  1. Kafka DirectStream 消费      │          │  NLP Worker Pool              │
│     ↓                            │          │  (多进程/多线程)              │
│  2. mapPartitions: JSON 解析     │  Pipe    │                              │
│     ↓                            │ ──────→  │  3. jieba 中文分词           │
│  4. 将弹幕文本批量发送至         │  (stdin) │     ↓                        │
│     Python NLP 子进程            │          │  5. SnowNLP/sentiment 情感    │
│     ↓                            │  ←────── │     三分类打分               │
│  7. 接收 NLP 结果，与原始        │  (stdout)│     ↓                        │
│     弹幕数据合并为完整结果       │          │  6. 输出 JSON                  │
│     ↓                            │          └──────────────────────────────┘
│  8. DStream 窗口聚合 +           │
│     updateStateByKey             │
│     ↓                            │
│  9. 批量写入 MySQL               │
└──────────────────────────────────┘
```

**NLP 管线处理步骤详解：**

| 步骤 | 处理内容 | 技术/库 | 输入 | 输出 |
|---|---|---|---|---|
| Step 1 | 文本预处理（全半角转换、去特殊字符、表情替换为占位符） | Scala String操作 | 原始弹幕文本 | 清洗后纯文本 |
| Step 2 | 中文分词 + 词性标注 | jieba精确模式 | 清洗文本 | 词序列 + 词性 |
| Step 3 | 去停用词过滤 | 自定义停用词表（含"哈哈哈"、"2333"、"打卡"等） | 分词结果 | 有效关键词列表 |
| Step 4 | 情感三分类打分 | SnowNLP / custom sentiment model | 完整弹幕文本 | 正/中/负概率分布 |
| Step 5 | 攻击性言论检测 | 关键词+规则匹配+NLP情感阈值组合判断 | 分词+情感分 | is_aggressive 标记 |
| Step 6 | 关键词提取 | TF近似 + TextRank算法 | 分词+词性过滤 | Top 3 关键词 |
| Step 7 | 组装完整 NLP 结果 JSON | — | 以上所有输出 | NLP结果JSON（见4.1.2.2） |

#### 4.1.5 Mermaid 流程图

##### 4.1.5.1 弹幕流从采集到大屏展现的流转漏斗图

```mermaid
graph LR
    A["📡 弹幕数据采集<br/><br/>全量弹幕流接入<br/>日均 ≥ 5亿条"] -->|"数据清洗<br/>过滤空/纯数字/纯表情<br/>保留率 ≥ 85%"| B["🧹 文本预处理<br/><br/>全半角转换<br/>表情符号替换<br/>URL/特殊字符清洗"]
    B -->|"NLP处理<br/>处理率 = 100%"| C["🧠 NLP情感分析<br/><br/>分词 + 情感三分类<br/>攻击性检测<br/>关键词提取"]
    C -->|"实时聚合<br/>窗口 = 2~30秒"| D["⚡ 实时窗口聚合<br/><br/>DPM计算<br/>情感占比统计<br/>高频词Top 20"]
    D -->|"指标写入<br/>批量INSERT"| E["🗄️ MySQL 落盘<br/><br/>实时监控结果表<br/>rt_sentiment_dist<br/>rt_dpm_stats"]
    E -->|"API 查询<br/>P95 ≤ 200ms"| F["📊 Vue大屏可视化<br/><br/>情感环形图 + 词云<br/>DPM趋势折线图<br/>舆情报警弹窗"]
    
    style A fill:#1A237E,stroke:#000,color:#fff
    style B fill:#1565C0,stroke:#0D47A1,color:#fff
    style C fill:#2E7D32,stroke:#1B5E20,color:#fff
    style D fill:#FF6F00,stroke:#E65100,color:#fff
    style E fill:#6A1B9A,stroke:#4A148C,color:#fff
    style F fill:#C62828,stroke:#B71C1C,color:#fff
```

##### 4.1.5.2 Spark Streaming 实时弹幕流 NLP 分析流程图

```mermaid
flowchart TB
    subgraph DataSource["📡 数据源层"]
        D1["B站弹幕API采集器 1<br/>（视频池 A）"]
        D2["B站弹幕API采集器 2<br/>（视频池 B）"]
        D3["B站弹幕API采集器 N<br/>（视频池 N）"]
    end
    
    subgraph KafkaLayer["📨 Apache Kafka (node1:9092)"]
        T1["topic: bilibili.danmaku.raw<br/>分区: 64 | 副本: 2"]
    end
    
    subgraph SparkStreaming["⚡ Spark Streaming 实时计算层 (Scala 2.13.10 / Spark 3.3.1)"]
        DS["DirectStream（batch interval = 2s）"]
        
        subgraph NLPPipeline["🧠 NLP 处理管线 (per partition)"]
            P1["Step 1: JSON解析 → Danmaku对象"]
            P2["Step 2: 文本预处理 → 全半角/去特殊字符"]
            P3["Step 3: jieba分词 → 词序列 + 词性标注"]
            P4["Step 4: 情感三分类 → Pos/Neu/Neg概率"]
            P5["Step 5: 攻击性检测 → is_aggressive"]
            P6["Step 6: 关键词提取 → Top 3关键词"]
        end
        
        subgraph StreamAgg["📊 多流窗口聚合"]
            A1["Stream A: DPM<br/>window(60s, 2s)"]
            A2["Stream B: 情感聚合<br/>window(30s, 5s)"]
            A3["Stream C: 高频词<br/>window(10s, 2s)"]
            A4["Stream D: 异常检测<br/>window(10s, 2s)"]
            A5["Stream E: 分区统计<br/>window(300s, 30s)"]
        end
    end
    
    subgraph Output["📤 输出层"]
        O1["Kafka: bilibili.danmaku.nlp_result"]
        O2["MySQL: rt_dpm_stats"]
        O3["MySQL: rt_sentiment_dist"]
        O4["MySQL: rt_hotwords"]
        O5["MySQL: rt_alarm_events"]
    end
    
    D1 --> T1
    D2 --> T1
    D3 --> T1
    T1 --> DS
    DS --> P1 --> P2 --> P3 --> P4 --> P5 --> P6
    P6 --> O1
    P6 --> A1 --> O2
    P6 --> A2 --> O3
    P6 --> A3 --> O4
    P4 --> A4 --> O5
    P6 --> A5 --> O3
    
    style DataSource fill:#1A237E,stroke:#000,color:#fff
    style KafkaLayer fill:#FF6F00,stroke:#BF360C,color:#fff
    style SparkStreaming fill:#1B5E20,stroke:#000,color:#fff
    style Output fill:#4A148C,stroke:#000,color:#fff
```

##### 4.1.5.3 突发舆情异常报警数据流转时序图

```mermaid
sequenceDiagram
    participant Collector as "📡 弹幕采集器"
    participant Kafka as "📨 Kafka (node1:9092)"
    participant SparkRT as "⚡ Spark Streaming<br/>实时NLP + 异常检测"
    participant MySQL as "🗄️ MySQL"
    participant FlaskAPI as "🔧 Flask API"
    participant Dashboard as "📊 Vue 大屏"
    participant Notify as "📢 WebSocket Push"
    
    Collector->>Kafka: 持续写入弹幕 → topic: bilibili.danmaku.raw
    Kafka-->>SparkRT: DirectStream 每 2s 拉取
    
    Note over SparkRT: NLP情感分析 + 窗口聚合
    
    SparkRT->>MySQL: 持续写入实时统计
    
    loop 每 2 秒
        Dashboard->>FlaskAPI: GET /api/v1/opinion/realtime/sentiment?video_id=xxx
        FlaskAPI->>MySQL: SELECT ... ORDER BY window_end DESC LIMIT 100
        MySQL-->>FlaskAPI: 返回最新数据
        FlaskAPI-->>Dashboard: JSON 响应 → ECharts 渲染
    end
    
    Note over SparkRT: ⚠ 异常检测窗口(10s)<br/>negative_ratio=73% > 60%<br/>severity=CRITICAL
    
    SparkRT->>MySQL: INSERT INTO rt_alarm_events (severity=CRITICAL, ...)
    SparkRT->>Kafka: 发送报警 → bilibili.danmaku.alarm
    
    FlaskAPI->>MySQL: SELECT * FROM rt_alarm_events WHERE is_notified=0 AND severity IN ('CRITICAL','HIGH')
    MySQL-->>FlaskAPI: 返回新报警记录
    
    FlaskAPI->>Notify: WebSocket Push {type:"ALARM", severity:"CRITICAL", ...}
    Notify-->>Dashboard: 浏览器端 WebSocket 推送 → 报警弹窗 + 声音提示
    FlaskAPI->>MySQL: UPDATE rt_alarm_events SET is_notified=1
```

##### 4.1.5.4 弹幕采集网络波动与 Kafka 缓存容错机制流程图

```mermaid
flowchart TB
    Start["🎯 弹幕采集器启动"] --> HealthCheck{"B站API可达？"}
    
    HealthCheck -->|"✅ 正常"| Fetch["拉取最新弹幕"]
    HealthCheck -->|"❌ 不可达"| Wait["等待 5 秒重试"]
    Wait --> RetryCount{"重试次数 ≤ 3？"}
    RetryCount -->|"是"| HealthCheck
    RetryCount -->|"否"| SwitchProxy["切换备用代理/出口IP"]
    SwitchProxy --> HealthCheck
    
    Fetch --> Parse["解析弹幕JSON + 验证字段完整性"]
    Parse --> ValidCheck{"数据有效？"}
    ValidCheck -->|"✅ 有效"| Enrich["数据增强：补充元数据 + 时间戳 + UID哈希"]
    ValidCheck -->|"❌ 无效"| Discard["丢弃 + 记录错误日志"]
    Discard --> Start
    
    Enrich --> KafkaSend["发送至 Kafka → topic: bilibili.danmaku.raw"]
    KafkaSend --> SendResult{"发送成功？"}
    SendResult -->|"✅ ACK"| Success["记录成功计数"]
    Success --> Start
    
    SendResult -->|"❌ 失败"| Retry["内存队列重试 3次<br/>间隔: 100ms/500ms/2s"]
    Retry --> RetryCheck{"重试成功？"}
    RetryCheck -->|"✅"| Success
    RetryCheck -->|"❌"| Fallback["写入本地 SQLite 缓冲区"]
    
    Fallback --> LocalStore["📦 SQLite 缓冲表"]
    LocalStore --> RetryWorker["🔄 后台恢复 Worker<br/>每 30s 扫描 + 批量重发"]
    RetryWorker --> WorkerCheck{"恢复成功？"}
    WorkerCheck -->|"✅"| Clean["从 SQLite 删除已发送"]
    WorkerCheck -->|"❌"| AgedCheck{"积压 > 24h？"}
    AgedCheck -->|"是"| DeadLetter["☠️ 死信队列 + 人工告警"]
    AgedCheck -->|"否"| LocalStore
    
    Clean --> Start
    DeadLetter --> Start
    
    style Start fill:#2E7D32,stroke:#1B5E20,color:#fff
    style Success fill:#2E7D32,stroke:#1B5E20,color:#fff
    style Fallback fill:#FF6F00,stroke:#E65100,color:#fff
    style DeadLetter fill:#B71C1C,stroke:#7F0000,color:#fff
```

#### 4.1.6 MySQL 实时监控结果表建表 SQL

```sql
-- ============================================================
-- 实时弹幕发送速率统计表（DPM）
-- ============================================================
CREATE TABLE rt_dpm_stats (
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
-- 实时情感极性分布统计表
-- ============================================================
CREATE TABLE rt_sentiment_dist (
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
-- 实时高频词统计表（词云数据源）
-- ============================================================
CREATE TABLE rt_hotwords (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id        VARCHAR(32)     NOT NULL COMMENT '视频ID（ALL=全平台）',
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
-- 舆情异常报警事件表
-- ============================================================
CREATE TABLE rt_alarm_events (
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
-- UP主实时粉丝情感满意度指数表
-- ============================================================
CREATE TABLE rt_up_sentiment_index (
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
-- 实时水军/刷屏嫌疑检测表
-- ============================================================
CREATE TABLE rt_water_army_suspect (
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
```

---

### 4.2 离线分析与关联推荐模块

#### 4.2.1 深度离线分析指标

| 序号 | 指标名称 | 指标说明 | 计算周期 | 数据来源 | 输出形式 |
|---|---|---|---|---|---|
| 1 | **多视频历史情感走势对比** | 分视频/UP主/分区的长周期情感曲线对比（7日/30日/90日），识别情感趋势拐点和周期性规律 | T+1（凌晨 03:00） | rt_sentiment_dist 历史数据 | 多线对比图 + 趋势报告 |
| 2 | **UP主粉丝情感健康度趋势** | 每个UP主的综合情感满意度指数在 7日/30日/90日窗口内的变化趋势，标记持续恶化UP主 | T+1（凌晨 03:30） | rt_up_sentiment_index | 健康度评分表 + 预警名单 |
| 3 | **视频弹幕高频词云日聚合** | 对全天弹幕做TF-IDF全量计算，生成日级别的"分区热度关键词"和视频级关键词云 | T+1（凌晨 04:00） | rt_hotwords + bilibili.danmaku.nlp_result | 词云JSON + 趋势表 |
| 4 | **弹幕评论联动关联性分析** | 分析弹幕情感走势与视频点赞/投币/收藏量的联动关系，识别"弹幕好评但点赞率低"的异常视频 | T+1（凌晨 04:30） | rt_sentiment_dist + 视频元数据 | 联动分析表 |
| 5 | **流失高危UP主预警** | 综合满意度指数连续 7 天下降 >15%、且DPM持续下降的UP主标记为流失高危 | T+1（凌晨 05:00） | rt_up_sentiment_index + rt_dpm_stats | 高风险UP主名单 |
| 6 | **分区舆情排行榜与健康度报告** | 全平台各分区的综合舆情健康度得分排行（加权方式：满意度×0.4 + DPM增长率×0.3 + 弹幕质量×0.3） | T+1（凌晨 05:30） | 多表联合 | 分区排行榜 + 健康度报告 |
| 7 | **相似正能量视频推荐** | 基于视频标签和情感匹配度，找出与"高满意度视频"舆情走势相似的其他视频推荐给运营做正向推广 | T+1（凌晨 06:00） | 情感走势向量 + ALS协同过滤 | 推荐结果表 |
| 8 | **用户活跃度特征画像** | 按 sender_uid_hash 去重统计用户弹幕发送频次、情感倾向偏好、活跃时段分布等行为特征 | T+1（凌晨 06:30） | bilibili.danmaku.nlp_result | 用户画像标签表 |

#### 4.2.2 Mermaid 流程图

##### 4.2.2.1 视频舆情演变生命周期与运营干预策略图

```mermaid
flowchart LR
    subgraph Lifecycle["📹 视频舆情生命周期"]
        A["🌱 发布期<br/>发布后 0-2小时<br/><br/>特征：弹幕刚启动<br/>情感波动大<br/>目标：观察初期反馈"]
        B["🔥 爆发期<br/>发布后 2-24小时<br/><br/>特征：DPM达到峰值<br/>情感趋势成形<br/>目标：把握舆论方向"]
        C["📈 稳定期<br/>发布后 1-7天<br/><br/>特征：DPM回落稳定<br/>情感趋于均衡<br/>目标：维持正向口碑"]
        D["📉 衰退期<br/>发布后 7-30天<br/><br/>特征：DPM持续下降<br/>新弹幕多为考古党<br/>目标：长尾流量维护"]
        E["⚠ 危机期<br/>随时可能触发<br/><br/>特征：负面弹幕激增<br/>DPM异常飙升<br/>目标：快速响应止损"]
    end
    
    subgraph Operations["📋 运营干预策略"]
        OA["🎯 初期监控<br/>实时情感追踪<br/>关键词密度观察"]
        OB["📊 峰值运营<br/>投放推广资源<br/>引导正向弹幕<br/>互动话题设置"]
        OC["✅ 口碑维护<br/>置顶好评弹幕<br/>回应负面反馈<br/>社区互动强化"]
        OD["🔄 内容复用<br/>制作精华剪辑<br/>考古向引导<br/>系列联动"]
        OE["🚨 危机公关<br/>快速定位问题片段<br/>下架/编辑争议内容<br/>发布道歉声明"]
    end
    
    A -->|"DPM快速增长"| B
    B -->|"热度自然回落"| C
    C -->|"时间推移"| D
    A -.->|"情感暴跌触发"| E
    B -.->|"网暴/黑公关触发"| E
    C -.->|"负面情绪发酵触发"| E
    
    A -."触发".-> OA
    B -."触发".-> OB
    C -."触发".-> OC
    D -."触发".-> OD
    E -."触发".-> OE
    
    style A fill:#4CAF50,stroke:#2E7D32,color:#fff
    style B fill:#FF9800,stroke:#E65100,color:#fff
    style C fill:#2196F3,stroke:#1565C0,color:#fff
    style D fill:#9E9E9E,stroke:#424242,color:#fff
    style E fill:#F44336,stroke:#B71C1C,color:#fff
```

##### 4.2.2.2 舆情视频智能推荐引擎混合策略流转流程图

```mermaid
flowchart TB
    subgraph Input["📥 数据输入层"]
        I1["视频情感走势向量<br/>（日粒度Pos/Neg/Neu比例）"]
        I2["全站DPM飙升视频<br/>（实时热度 Top 50）"]
        I3["视频标签与分区<br/>（科技/生活/游戏等）"]
    end
    
    subgraph OfflineModel["🧠 离线 ALS 协同过滤 (SparkSQL)"]
        M1["构建视频-舆情相似度矩阵<br/>similarity = cosine(走势向量A, 走势向量B)"]
        M2["ALS 协同过滤训练<br/>输入：视频×UP主 评分矩阵<br/>评分 = 情感满意度指数"]
        M3["生成 Top-N 相似舆情视频候选<br/>为每个UP主推荐 Top 30 相似视频"]
        M4["写入离线推荐结果表<br/>offline_opinion_recommendation"]
    end
    
    subgraph RealtimeBoost["⚡ 实时增强层"]
        R1["获取全站 DPM 飙升视频<br/>Top 50（DPM增长率排行）"]
        R2["获取当前分区热点标签<br/>（高频词趋势）"]
        R3["规则过滤：<br/>1. 过滤低风险视频<br/>2. 过滤已处理视频<br/>3. 去重"]
    end
    
    subgraph HybridEngine["🎯 混合推荐引擎"]
        H1["策略融合：<br/>α×ALS相似舆情 + β×DPM热度<br/>+ γ×分区相关性<br/>默认 α=0.5, β=0.3, γ=0.2"]
        H2["多样性打散<br/>（按分区做 MMR 重排序）"]
        H3["最终推荐 Top 20<br/>写入 hybrid_opinion_recommend"]
    end
    
    subgraph Output["📤 输出与反馈层"]
        O1["Flask API 查询<br/>GET /api/v1/opinion/recommend/videos"]
        O2["前端展示：<br/>风险视频列表 / 相似舆情视频"]
        O3["运营处置反馈<br/>回流优化推荐权重"]
    end
    
    I1 --> M1 --> M2 --> M3 --> M4
    I3 --> M1
    I2 --> R1
    I3 --> R2
    R1 --> R3
    R2 --> R3
    M4 --> H1
    R3 --> H1
    H1 --> H2 --> H3
    H3 --> O1 --> O2
    O2 -->|"行为反馈闭环"| O3
    O3 -.-> I1
    
    style Input fill:#1565C0,stroke:#0D47A1,color:#fff
    style OfflineModel fill:#2E7D32,stroke:#1B5E20,color:#fff
    style RealtimeBoost fill:#FF6F00,stroke:#E65100,color:#fff
    style HybridEngine fill:#6A1B9A,stroke:#4A148C,color:#fff
    style Output fill:#C62828,stroke:#B71C1C,color:#fff
```

##### 4.2.2.3 离线统计与模型调度执行流程图

```mermaid
flowchart TB
    Scheduler["⏰ SparkSQL 离线任务调度器"]
    
    subgraph TaskFlow["📋 T+1 离线任务执行流"]
        T0300["03:00 - 多视频历史情感走势对比"]
        T0330["03:30 - UP主粉丝情感健康度趋势"]
        T0400["04:00 - 高频词云日聚合统计"]
        T0430["04:30 - 弹幕评论联动关联性分析"]
        T0500["05:00 - 流失高危UP主预警"]
        T0530["05:30 - 分区舆情排行榜"]
        T0600["06:00 - ALS相似舆情推荐训练"]
        T0630["06:30 - 用户活跃度特征画像"]
    end
    
    Scheduler --> T0300 --> T0330 --> T0400 --> T0430 --> T0500 --> T0530 --> T0600 --> T0630
    
    subgraph Storage["🗄️ 离线结果表 (MySQL)"]
        S1["opinion_trend_history"]
        S2["up_health_daily"]
        S3["wordcloud_daily"]
        S4["danmaku_engagement_link"]
        S5["up_churn_risk"]
        S6["partition_ranking_daily"]
        S7["offline_opinion_recommendation"]
        S8["user_activity_profile"]
    end
    
    T0300 --> S1
    T0330 --> S2
    T0400 --> S3
    T0430 --> S4
    T0500 --> S5
    T0530 --> S6
    T0600 --> S7
    T0630 --> S8
    
    style Scheduler fill:#1A237E,stroke:#000,color:#fff
    style TaskFlow fill:#1B5E20,stroke:#000,color:#fff
    style Storage fill:#4A148C,stroke:#000,color:#fff
```

##### 4.2.2.4 舆情分类特征模型训练流程图

```mermaid
flowchart TB
    subgraph DataPrep["📊 数据预处理"]
        DP1["从 MySQL 加载历史弹幕<br/>（过去 90 天 NLP 标注数据）"]
        DP2["构建训练集：<br/>正样本：满意度指数>70<br/>负样本：满意度指数<30<br/>中性样本：30≤满意度≤70"]
        DP3["特征工程：<br/>1. TF-IDF 文本特征<br/>2. DPM 趋势特征<br/>3. 攻击性弹幕比例<br/>4. 发送者等级分布"]
    end
    
    subgraph ModelTrain["🧠 情感分类模型训练"]
        MT1["选择模型：<br/>BERT fine-tuned on B站弹幕<br/>+ 轻量级 TextCNN 作为备选"]
        MT2["训练集/验证集 = 8:2<br/>训练 10 epochs"]
        MT3{"验证集 F1 ≥ 0.85？"}
        MT4["导出模型权重<br/>替换线上模型"]
        MT5["调参：调整 learning rate<br/>增加训练轮数 / 扩充数据"]
    end
    
    subgraph Deploy["🚀 模型上线"]
        D1["模型转换：PyTorch → ONNX<br/>→ Spark 可加载格式"]
        D2["部署至 Spark Streaming<br/>NLP Worker 子进程"]
        D3["A/B Test灰度验证<br/>新模型 vs 旧模型"]
        D4["全量替换线上模型"]
    end
    
    DP1 --> DP2 --> DP3
    DP3 --> MT1 --> MT2 --> MT3
    MT3 -->|"✅ 是"| MT4 --> D1
    MT3 -->|"❌ 否"| MT5 --> MT2
    D1 --> D2 --> D3 --> D4
    
    style DataPrep fill:#1565C0,stroke:#0D47A1,color:#fff
    style ModelTrain fill:#2E7D32,stroke:#1B5E20,color:#fff
    style Deploy fill:#C62828,stroke:#B71C1C,color:#fff
```

#### 4.2.3 离线分析结果表建表 SQL

```sql
-- ============================================================
-- 多视频历史情感走势对比表
-- ============================================================
CREATE TABLE opinion_trend_history (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date       DATE            NOT NULL,
    video_id        VARCHAR(32)     NOT NULL,
    video_title     VARCHAR(256)    NOT NULL,
    video_partition VARCHAR(64)     NOT NULL,
    up_id           BIGINT          NOT NULL,
    up_name         VARCHAR(64)     NOT NULL,
    total_danmaku   INT             NOT NULL DEFAULT 0,
    positive_ratio  DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    neutral_ratio   DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio  DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    sentiment_index DECIMAL(6,2)    NOT NULL DEFAULT 50.00,
    dpm_daily_avg   DECIMAL(10,2)   NOT NULL DEFAULT 0.00 COMMENT '日平均DPM',
    dpm_peak        INT             NOT NULL DEFAULT 0 COMMENT '日DPM峰值',
    trend_7d        DECIMAL(5,2)    NULL COMMENT '7日情感趋势变化值',
    trend_30d       DECIMAL(5,2)    NULL COMMENT '30日情感趋势变化值',
    created_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_video (stat_date, video_id),
    INDEX idx_up_date (up_id, stat_date),
    INDEX idx_partition_date (video_partition, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='多视频历史情感走势对比表 - SparkSQL T+1 凌晨 03:00';

-- ============================================================
-- UP主粉丝情感健康度日报表
-- ============================================================
CREATE TABLE up_health_daily (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    total_videos        INT             NOT NULL DEFAULT 0 COMMENT '当日活跃视频数',
    total_danmaku       INT             NOT NULL DEFAULT 0 COMMENT '当日总弹幕量',
    avg_satisfaction    DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '日均满意度指数',
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    neutral_ratio       DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio    DECIMAL(5,4)    NOT NULL DEFAULT 0.0000 COMMENT '攻击性弹幕比例',
    dpm_daily_avg       DECIMAL(10,2)   NOT NULL DEFAULT 0.00,
    health_score        DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '综合健康度评分0-100',
    health_level        VARCHAR(16)     NOT NULL DEFAULT 'NORMAL' COMMENT 'HEALTHY/NORMAL/RISK/CRITICAL',
    satisfaction_7d     DECIMAL(5,2)    NULL COMMENT '7日满意度均值',
    satisfaction_30d    DECIMAL(5,2)    NULL COMMENT '30日满意度均值',
    trend_7d_pct        DECIMAL(6,2)    NULL COMMENT '7日趋势变化百分比',
    trend_30d_pct       DECIMAL(6,2)    NULL COMMENT '30日趋势变化百分比',
    churn_risk_flag     TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '流失高危标记 0=正常 1=高危',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_up (stat_date, up_id),
    INDEX idx_health (health_level, stat_date),
    INDEX idx_churn (churn_risk_flag, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='UP主粉丝情感健康度日报表 - SparkSQL T+1 凌晨 03:30';

-- ============================================================
-- 视频弹幕高频词云日聚合表
-- ============================================================
CREATE TABLE wordcloud_daily (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date       DATE            NOT NULL,
    target_type     VARCHAR(16)     NOT NULL COMMENT 'VIDEO/PARTITION/GLOBAL',
    target_id       VARCHAR(32)     NOT NULL COMMENT 'video_id 或 partition_name 或 GLOBAL',
    target_name     VARCHAR(256)    NULL COMMENT '视频标题或分区名',
    keyword         VARCHAR(64)     NOT NULL,
    frequency       INT             NOT NULL DEFAULT 0 COMMENT '当日出现频次',
    tfidf_score     DECIMAL(10,4)   NOT NULL DEFAULT 0.0000 COMMENT 'TF-IDF权重值',
    sentiment_label VARCHAR(16)     NULL COMMENT '关联主情感 POSITIVE/NEUTRAL/NEGATIVE',
    first_appear_hour  TINYINT      NULL COMMENT '首次出现小时(0-23)',
    peak_hour        TINYINT        NULL COMMENT '峰值出现小时(0-23)',
    created_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_date_type (stat_date, target_type),
    INDEX idx_keyword (keyword),
    INDEX idx_type_target (target_type, target_id, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='视频弹幕高频词云日聚合表 - SparkSQL T+1 凌晨 04:00';

-- ============================================================
-- 弹幕评论联动关联性分析表
-- ============================================================
CREATE TABLE danmaku_engagement_link (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    video_id            VARCHAR(32)     NOT NULL,
    video_title         VARCHAR(256)    NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    danmaku_count       INT             NOT NULL DEFAULT 0,
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    sentiment_index     DECIMAL(6,2)    NOT NULL DEFAULT 50.00,
    like_count          INT             NOT NULL DEFAULT 0 COMMENT '点赞数',
    coin_count          INT             NOT NULL DEFAULT 0 COMMENT '投币数',
    collect_count       INT             NOT NULL DEFAULT 0 COMMENT '收藏数',
    share_count         INT             NOT NULL DEFAULT 0 COMMENT '分享数',
    view_count          INT             NOT NULL DEFAULT 0 COMMENT '播放量',
    like_per_danmaku    DECIMAL(8,4)    NULL COMMENT '每弹幕点赞比',
    coin_per_danmaku    DECIMAL(8,4)    NULL COMMENT '每弹幕投币比',
    engagement_anomaly  TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '联动异常标记：弹幕好评但互动低',
    anomaly_reason      VARCHAR(256)    NULL,
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_video (stat_date, video_id),
    INDEX idx_anomaly (engagement_anomaly, stat_date),
    INDEX idx_partition (video_partition, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='弹幕评论联动关联性分析表 - SparkSQL T+1 凌晨 04:30';

-- ============================================================
-- 流失高危UP主预警表
-- ============================================================
CREATE TABLE up_churn_risk (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    up_id               BIGINT          NOT NULL,
    up_name             VARCHAR(64)     NOT NULL,
    current_health      DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '当前健康度',
    health_7d_ago       DECIMAL(5,2)    NULL COMMENT '7日前健康度',
    health_drop_pct     DECIMAL(6,2)    NOT NULL DEFAULT 0.00 COMMENT '健康度下降百分比',
    current_dpm_avg     DECIMAL(10,2)   NOT NULL DEFAULT 0.00 COMMENT '当前日均DPM',
    dpm_7d_ago          DECIMAL(10,2)   NULL COMMENT '7日前日均DPM',
    dpm_drop_pct        DECIMAL(6,2)    NOT NULL DEFAULT 0.00 COMMENT 'DPM下降百分比',
    negative_ratio_now  DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio_now DECIMAL(5,4)   NOT NULL DEFAULT 0.0000,
    risk_level          VARCHAR(16)     NOT NULL DEFAULT 'NONE' COMMENT 'CRITICAL/HIGH/MEDIUM/LOW/NONE',
    risk_factors        VARCHAR(512)    NULL COMMENT '风险因素描述（JSON数组）',
    recommended_action  VARCHAR(512)    NULL COMMENT '建议干预措施',
    is_notified         TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '是否已通知运营',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_date_risk (stat_date, risk_level),
    INDEX idx_up (up_id, stat_date),
    INDEX idx_notified (is_notified, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='流失高危UP主预警表 - SparkSQL T+1 凌晨 05:00';

-- ============================================================
-- 分区舆情排行榜与健康度报告表
-- ============================================================
CREATE TABLE partition_ranking_daily (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    active_video_count  INT             NOT NULL DEFAULT 0,
    total_danmaku       INT             NOT NULL DEFAULT 0,
    avg_dpm             DECIMAL(10,2)   NOT NULL DEFAULT 0.00,
    positive_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio      DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio    DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    health_score        DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '综合健康度评分',
    health_rank         INT             NOT NULL COMMENT '全平台排名',
    quality_score       DECIMAL(5,2)    NOT NULL DEFAULT 50.00 COMMENT '弹幕质量评分',
    dpm_growth_pct      DECIMAL(6,2)    NULL COMMENT 'DPM较前日增长率',
    top_keywords        VARCHAR(1024)   NULL COMMENT '分区Top热词JSON',
    health_trend        VARCHAR(16)     NOT NULL DEFAULT 'STABLE' COMMENT 'RISING/FALLING/STABLE',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_partition (stat_date, video_partition),
    INDEX idx_rank (health_rank)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='分区舆情排行榜与健康度报告表 - SparkSQL T+1 凌晨 05:30';

-- ============================================================
-- 离线舆情相似视频推荐结果表
-- ============================================================
CREATE TABLE offline_opinion_recommendation (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date           DATE            NOT NULL,
    seed_video_id       VARCHAR(32)     NOT NULL COMMENT '源视频ID',
    seed_video_title    VARCHAR(256)    NOT NULL,
    rec_video_id        VARCHAR(32)     NOT NULL COMMENT '推荐视频ID',
    rec_video_title     VARCHAR(256)    NOT NULL,
    rec_video_partition VARCHAR(64)     NOT NULL,
    rec_up_id           BIGINT          NOT NULL,
    rec_up_name         VARCHAR(64)     NOT NULL,
    similarity_score    DECIMAL(8,6)    NOT NULL DEFAULT 0.000000 COMMENT '舆情走势余弦相似度',
    sentiment_correlation DECIMAL(6,4)  NULL COMMENT '情感相关系数',
    rec_type            VARCHAR(32)     NOT NULL COMMENT 'ALS_COLLABORATIVE / SENTIMENT_SIMILAR / TAG_RELEVANT',
    rec_rank            INT             NOT NULL COMMENT '推荐排名',
    rec_reason          VARCHAR(256)    NULL COMMENT '推荐理由',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_seed (seed_video_id, stat_date),
    INDEX idx_rec (rec_video_id, stat_date),
    INDEX idx_type_rank (rec_type, rec_rank)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='离线舆情相似视频推荐结果表 - SparkSQL T+1 凌晨 06:00';

-- ============================================================
-- 用户活跃度特征画像表
-- ============================================================
CREATE TABLE user_activity_profile (
    id                      BIGINT AUTO_INCREMENT PRIMARY KEY,
    stat_date               DATE            NOT NULL,
    sender_uid_hash         VARCHAR(64)     NOT NULL COMMENT '发送者UID哈希（匿名化）',
    total_danmaku           INT             NOT NULL DEFAULT 0 COMMENT '当日总弹幕量',
    active_videos           INT             NOT NULL DEFAULT 0 COMMENT '参与视频数',
    active_partitions       VARCHAR(512)    NULL COMMENT '活跃分区分布JSON',
    sentiment_preference    VARCHAR(32)     NULL COMMENT '情感偏好 POSITIVE_BIAS/NEUTRAL_BIAS/NEGATIVE_BIAS',
    positive_ratio          DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    negative_ratio          DECIMAL(5,4)    NOT NULL DEFAULT 0.0000,
    aggressive_ratio        DECIMAL(5,4)    NOT NULL DEFAULT 0.0000 COMMENT '攻击性弹幕占比',
    peak_active_hour        TINYINT         NULL COMMENT '活跃高峰时段(0-23)',
    avg_danmaku_length      DECIMAL(5,2)    NULL COMMENT '平均弹幕长度',
    top_keywords            VARCHAR(1024)   NULL COMMENT '常用关键词JSON',
    user_tag                VARCHAR(64)     NULL COMMENT '用户标签：PASSIVE_VIEWER/ACTIVE_FAN/CRITIC/TROLL/UNKNOWN',
    is_suspected_water_army TINYINT(1)      NOT NULL DEFAULT 0 COMMENT '是否疑似水军',
    created_at              DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_date_user (stat_date, sender_uid_hash),
    INDEX idx_tag (user_tag, stat_date),
    INDEX idx_suspect (is_suspected_water_army, stat_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='用户活跃度特征画像表 - SparkSQL T+1 凌晨 06:30';

-- ============================================================
-- 混合推荐最终结果表（供前端查询）
-- ============================================================
CREATE TABLE hybrid_opinion_recommend (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    rec_date            DATE            NOT NULL,
    up_id               BIGINT          NOT NULL,
    video_id            VARCHAR(32)     NOT NULL,
    video_title         VARCHAR(256)    NOT NULL,
    video_partition     VARCHAR(64)     NOT NULL,
    rec_score           DECIMAL(8,4)    NOT NULL DEFAULT 0.0000 COMMENT '混合推荐综合评分',
    als_similarity      DECIMAL(8,6)    NULL COMMENT 'ALS相似度权重',
    dpm_boost           DECIMAL(8,4)    NULL COMMENT '实时热度增强权重',
    partition_relevance DECIMAL(8,4)    NULL COMMENT '分区相关性权重',
    risk_warning        VARCHAR(64)     NULL COMMENT '风险警示标签',
    rec_rank            INT             NOT NULL COMMENT '最终排名',
    created_at          DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_up_date (up_id, rec_date),
    INDEX idx_rank (rec_date, rec_rank),
    UNIQUE KEY uk_date_up_video (rec_date, up_id, video_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='混合推荐最终结果表 - 离线+实时融合后写入，供Flask API查询';

-- ============================================================
-- 运营干预记录表
-- ============================================================
CREATE TABLE ops_intervention_log (
    id                  BIGINT AUTO_INCREMENT PRIMARY KEY,
    video_id            VARCHAR(32)     NOT NULL,
    up_id               BIGINT          NOT NULL,
    alarm_id            VARCHAR(64)     NULL COMMENT '关联报警ID',
    intervention_type   VARCHAR(32)     NOT NULL COMMENT 'MARK_REVIEWED/CONTACT_UP/ESCALATE/RESOLVE/IGNORE',
    operator_id         INT             NOT NULL COMMENT '操作人ID',
    operator_name       VARCHAR(64)     NOT NULL,
    intervention_note   TEXT            NULL COMMENT '处理备注',
    before_status       VARCHAR(32)     NULL COMMENT '干预前状态',
    after_status        VARCHAR(32)     NULL COMMENT '干预后状态',
    intervention_time   DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_video (video_id),
    INDEX idx_alarm (alarm_id),
    INDEX idx_operator (operator_id, intervention_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
COMMENT='运营干预记录表 - Flask API 写入';
```

---

### 4.3 后端管理与 API 模块（Python-Flask）

#### 4.3.1 模块总体设计

本模块基于 **Python 3.12 + Flask** 构建，作为整个舆情监控平台的后端核心服务。Flask 轻量灵活的特性使其非常适合作为 RESTful API 网关和业务逻辑中间层。后端模块负责以下核心职责：

| 职责领域 | 说明 |
|---|---|
| **用户认证与鉴权** | JWT Token 签发与验签、基于 RBAC 的 API 接口权限控制 |
| **业务数据接口** | 对 MySQL 中实时和离线分析结果提供 RESTful 查询 API，支持分页、排序、多条件组合过滤 |
| **舆情报警推送** | 主动查询 MySQL 中未被分发的报警记录，通过 WebSocket 推送给前端大屏 |
| **系统管理与配置** | 用户 CRUD、角色分配、报警规则阈值配置、审计日志记录 |
| **数据导出** | 支持 CSV/Excel 格式的舆情数据导出，供运营人员做进一步分析 |

#### 4.3.2 用户认证与 JWT 设计

##### 4.3.2.1 认证流程

```
用户登录 → POST /api/v1/auth/login {username, password}
          → Flask 验证 MySQL users 表中的密码哈希（bcrypt）
          → 签发 JWT Access Token（有效期 2h）+ Refresh Token（有效期 7d）
          → 后续请求携带 Authorization: Bearer <access_token>
          → 过期后使用 POST /api/v1/auth/refresh 换取新 Token
```

##### 4.3.2.2 JWT Token Payload 设计

```json
{
  "sub": 1001,
  "username": "up_zhangsan",
  "role": "UP",
  "up_id": 123456789,
  "permissions": ["video:view_own", "sentiment:view_own", "alarm:receive_own"],
  "iat": 1684746000,
  "exp": 1684753200,
  "iss": "bilibili-opinion-platform"
}
```

| 字段 | 说明 |
|---|---|
| `sub` | 用户 ID（整数） |
| `username` | 用户名 |
| `role` | 角色：ADMIN / AUDITOR / UP / OPERATOR |
| `up_id` | 如果角色为 UP，绑定其 UP 主 ID |
| `permissions` | 用户拥有的权限列表（由 RBAC 角色+自定义权限组合） |
| `iat` | token 签发时间戳 |
| `exp` | token 过期时间戳 |
| `iss` | token 签发者标识 |

#### 4.3.3 RBAC 权限体系设计

##### 4.3.3.1 RBAC 权限实体关系 ER 图

```mermaid
erDiagram
    USER {
        int id PK
        varchar username UK
        varchar password_hash
        varchar display_name
        varchar email
        bigint up_id "仅UP角色"
        tinyint is_active
        datetime created_at
    }
    
    ROLE {
        int id PK
        varchar role_code UK "ADMIN/AUDITOR/UP/OPERATOR"
        varchar role_name
        varchar description
    }
    
    USER_ROLE {
        int id PK
        int user_id FK
        int role_id FK
    }
    
    PERMISSION {
        int id PK
        varchar perm_code UK
        varchar perm_name
        varchar resource "功能资源标识"
        varchar action "view/create/edit/delete/export"
    }
    
    ROLE_PERMISSION {
        int id PK
        int role_id FK
        int perm_id FK
    }
    
    USER ||--o{ USER_ROLE : has
    ROLE ||--o{ USER_ROLE : assigned_to
    ROLE ||--o{ ROLE_PERMISSION : grants
    PERMISSION ||--o{ ROLE_PERMISSION : assigned_to
    
    AUDIT_LOG {
        int id PK
        int user_id FK
        varchar action
        varchar resource
        varchar detail
        varchar ip_address
        datetime created_at
    }
    
    USER ||--o{ AUDIT_LOG : generates
```

##### 4.3.3.2 四种预设角色权限矩阵流程图

```mermaid
flowchart TB
    subgraph Roles["👥 四种预设角色"]
        R1["🔴 Admin<br/>超级管理员"]
        R2["🟡 Auditor<br/>安全审核员"]
        R3["🟢 UP<br/>视频创作者"]
        R4["🔵 Operator<br/>运营专家"]
    end
    
    subgraph Perms["🔐 权限矩阵"]
        P1["全平台数据查看<br/>（跨UP主/跨分区）"]
        P2["自有视频数据查看<br/>（仅限绑定UP主）"]
        P3["舆情报警接收<br/>与处置"]
        P4["用户与角色管理<br/>（增删改查）"]
        P5["系统配置管理<br/>（NLP阈值/报警规则）"]
        P6["离线报表查看<br/>与导出"]
        P7["条件组合查询<br/>（多维度过滤）"]
        P8["视频智能推荐<br/>查看"]
        P9["审计日志查看"]
        P10["数据导出<br/>CSV/Excel"]
    end
    
    R1 --> P1 & P3 & P4 & P5 & P6 & P7 & P8 & P9 & P10
    R2 --> P1 & P3 & P6 & P7 & P8 & P10
    R3 --> P2 & P3 & P6 & P10
    R4 --> P1 & P3 & P6 & P7 & P8 & P10
    
    style R1 fill:#D32F2F,stroke:#B71C1C,color:#fff
    style R2 fill:#FF9800,stroke:#E65100,color:#fff
    style R3 fill:#4CAF50,stroke:#2E7D32,color:#fff
    style R4 fill:#2196F3,stroke:#1565C0,color:#fff
    style P1 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P2 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P3 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P4 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P5 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P6 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P7 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P8 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P9 fill:#ECEFF1,stroke:#90A4AE,color:#263238
    style P10 fill:#ECEFF1,stroke:#90A4AE,color:#263238
```

##### 4.3.3.3 RBAC 权限数据库建表 SQL

```sql
-- ============================================================
-- 用户表
-- ============================================================
CREATE TABLE users (
    id              INT AUTO_INCREMENT PRIMARY KEY,
    username        VARCHAR(64)     NOT NULL,
    password_hash   VARCHAR(256)    NOT NULL COMMENT 'bcrypt哈希',
    display_name    VARCHAR(64)     NOT NULL,
    email           VARCHAR(128)    NULL,
    up_id           BIGINT          NULL COMMENT 'UP主角色绑定的B站UID',
    is_active       TINYINT(1)      NOT NULL DEFAULT 1,
    last_login_at   DATETIME        NULL,
    created_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY uk_username (username),
    INDEX idx_up_id (up_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================
-- 角色表
-- ============================================================
CREATE TABLE roles (
    id              INT AUTO_INCREMENT PRIMARY KEY,
    role_code       VARCHAR(32)     NOT NULL COMMENT 'ADMIN/AUDITOR/UP/OPERATOR',
    role_name       VARCHAR(64)     NOT NULL,
    description     VARCHAR(256)    NULL,
    UNIQUE KEY uk_role_code (role_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 预置角色数据
INSERT INTO roles (role_code, role_name, description) VALUES
('ADMIN',    '超级管理员',   '系统全局管理，拥有所有权限'),
('AUDITOR',  '安全审核员',   '内容安全审核，全平台弹幕舆情监控'),
('UP',       '视频创作者',   '视频UP主，仅可查看自有视频舆情数据'),
('OPERATOR', '运营专家',     'MCN机构运营人员，可查看旗下UP主数据');

-- ============================================================
-- 用户角色关联表
-- ============================================================
CREATE TABLE user_roles (
    id              INT AUTO_INCREMENT PRIMARY KEY,
    user_id         INT             NOT NULL,
    role_id         INT             NOT NULL,
    UNIQUE KEY uk_user_role (user_id, role_id),
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
    FOREIGN KEY (role_id) REFERENCES roles(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================
-- 权限表
-- ============================================================
CREATE TABLE permissions (
    id              INT AUTO_INCREMENT PRIMARY KEY,
    perm_code       VARCHAR(64)     NOT NULL COMMENT 'video:view_all',
    perm_name       VARCHAR(128)    NOT NULL,
    resource        VARCHAR(64)     NOT NULL COMMENT '功能资源标识',
    action          VARCHAR(32)     NOT NULL COMMENT 'view/create/edit/delete/export',
    UNIQUE KEY uk_perm_code (perm_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 预置权限数据
INSERT INTO permissions (perm_code, perm_name, resource, action) VALUES
('video:view_all',           '全平台视频数据查看',    'video',     'view'),
('video:view_own',           '自有视频数据查看',      'video',     'view'),
('sentiment:view_all',       '全平台情感数据查看',    'sentiment', 'view'),
('sentiment:view_own',       '自有视频情感数据查看',  'sentiment', 'view'),
('alarm:receive_all',        '全平台报警接收',        'alarm',     'view'),
('alarm:receive_own',        '自有视频报警接收',      'alarm',     'view'),
('alarm:resolve',            '报警处置',              'alarm',     'edit'),
('user:manage',              '用户管理',              'user',      'edit'),
('role:manage',              '角色权限管理',          'role',      'edit'),
('system:config',            '系统配置管理',          'system',    'edit'),
('report:view_all',          '全平台报表查看',        'report',    'view'),
('report:view_own',          '自有视频报表查看',      'report',    'view'),
('report:export',            '报表导出',              'report',    'export'),
('recommend:view_all',       '全平台推荐查看',        'recommend', 'view'),
('recommend:view_own',       '自有视频推荐查看',      'recommend', 'view'),
('audit_log:view',           '审计日志查看',          'audit_log', 'view');

-- ============================================================
-- 角色权限关联表
-- ============================================================
CREATE TABLE role_permissions (
    id              INT AUTO_INCREMENT PRIMARY KEY,
    role_id         INT             NOT NULL,
    perm_id         INT             NOT NULL,
    UNIQUE KEY uk_role_perm (role_id, perm_id),
    FOREIGN KEY (role_id) REFERENCES roles(id) ON DELETE CASCADE,
    FOREIGN KEY (perm_id) REFERENCES permissions(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- ============================================================
-- 审计日志表
-- ============================================================
CREATE TABLE audit_logs (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id         INT             NOT NULL,
    username        VARCHAR(64)     NOT NULL,
    action          VARCHAR(64)     NOT NULL COMMENT '操作类型：LOGIN/QUERY/EXPORT/MANAGE',
    resource        VARCHAR(128)    NOT NULL COMMENT '操作资源',
    detail          TEXT            NULL COMMENT '操作详情JSON',
    ip_address      VARCHAR(45)     NULL,
    user_agent      VARCHAR(512)    NULL,
    response_status INT             NULL COMMENT 'HTTP响应状态码',
    created_at      DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    INDEX idx_user (user_id, created_at),
    INDEX idx_action (action, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

##### 4.3.3.4 JWT 认证与鉴权完整交互时序图

```mermaid
sequenceDiagram
    participant Browser as "🌐 浏览器 (Vue 3)"
    participant Flask as "🔧 Flask API 网关"
    participant MySQL as "🗄️ MySQL"
    participant Decorator as "🔐 @require_auth 装饰器"
    
    Note over Browser,Decorator: ===== 登录阶段 =====
    
    Browser->>Flask: POST /api/v1/auth/login<br/>{username, password}
    Flask->>MySQL: SELECT * FROM users WHERE username=?
    MySQL-->>Flask: 返回用户记录
    Flask->>Flask: bcrypt.checkpw(password, hash)
    
    alt 密码正确
        Flask->>MySQL: SELECT p.perm_code FROM users u<br/>JOIN user_roles ur ON u.id=ur.user_id<br/>JOIN role_permissions rp ON ur.role_id=rp.role_id<br/>JOIN permissions p ON rp.perm_id=p.id<br/>WHERE u.id=?
        MySQL-->>Flask: 权限列表
        Flask->>Flask: 生成 JWT<br/>{sub, role, permissions, exp}
        Flask->>MySQL: INSERT INTO audit_logs<br/>(action='LOGIN', status=200)
        Flask-->>Browser: {access_token, refresh_token,<br/>user_info}
        Browser->>Browser: 存储 token 到 localStorage
    else 密码错误
        Flask->>MySQL: INSERT INTO audit_logs<br/>(action='LOGIN', status=401)
        Flask-->>Browser: 401 {error: "用户名或密码错误"}
    end
    
    Note over Browser,Decorator: ===== 鉴权访问阶段 =====
    
    Browser->>Flask: GET /api/v1/opinion/realtime/sentiment<br/>Authorization: Bearer <jwt>
    Flask->>Decorator: @require_auth 拦截请求
    Decorator->>Decorator: jwt.decode(token, SECRET_KEY)
    
    alt Token 有效
        Decorator->>Decorator: 检查权限：sentiment:view_own
        Decorator->>Flask: 注入 g.current_user
        Flask->>MySQL: SELECT * FROM rt_sentiment_dist<br/>WHERE up_id=? ORDER BY window_end DESC
        MySQL-->>Flask: 查询结果
        Flask->>MySQL: INSERT INTO audit_logs<br/>(action='QUERY', status=200)
        Flask-->>Browser: 200 {data: [...], total: 1234}
    else Token 过期
        Decorator-->>Flask: TokenExpiredError
        Flask-->>Browser: 401 {error: "Token已过期，请刷新"}
        Browser->>Flask: POST /api/v1/auth/refresh<br/>{refresh_token}
        Flask->>Flask: 验证 refresh_token → 签发新 access_token
        Flask-->>Browser: {access_token}
        Browser->>Browser: 更新 localStorage → 重试原请求
    else 权限不足
        Decorator-->>Flask: ForbiddenError
        Flask-->>Browser: 403 {error: "权限不足"}
    end
```

#### 4.3.4 核心 API 接口清单设计

所有 API 接口均以 `/api/v1/opinion/` 作为基础前缀。

##### 4.3.4.1 认证接口

| 方法 | 路径 | 说明 | 鉴权 |
|---|---|---|---|
| POST | `/api/v1/auth/login` | 用户登录，返回 access_token + refresh_token | 无 |
| POST | `/api/v1/auth/refresh` | 使用 refresh_token 换新 access_token | 无（仅需 refresh_token） |
| POST | `/api/v1/auth/logout` | 退出登录（Token加入黑名单或前端清除） | JWT |
| GET | `/api/v1/auth/me` | 获取当前登录用户信息和权限 | JWT |

##### 4.3.4.2 实时舆情数据接口

| 方法 | 路径 | 说明 | 权限 |
|---|---|---|---|
| GET | `/api/v1/opinion/realtime/sentiment` | 获取实时情感分布数据 | sentiment:view_own / sentiment:view_all |
| GET | `/api/v1/opinion/realtime/dpm` | 获取实时 DPM 趋势数据 | video:view_own / video:view_all |
| GET | `/api/v1/opinion/realtime/hotwords` | 获取实时高频词 Top 20 | video:view_own / video:view_all |
| GET | `/api/v1/opinion/realtime/alarms` | 获取实时报警事件列表 | alarm:receive_own / alarm:receive_all |
| GET | `/api/v1/opinion/realtime/up-satisfaction` | 获取 UP 主实时粉丝满意度 | video:view_own / video:view_all |
| GET | `/api/v1/opinion/realtime/hot-videos` | 获取全服突发热点视频 Top 20 | video:view_all |
| GET | `/api/v1/opinion/realtime/water-army` | 获取水军嫌疑检测结果 | video:view_all |

##### 4.3.4.3 离线分析与报表接口

| 方法 | 路径 | 说明 | 权限 |
|---|---|---|---|
| GET | `/api/v1/opinion/offline/trend` | 获取历史情感走势对比数据 | report:view_own / report:view_all |
| GET | `/api/v1/opinion/offline/up-health` | 获取 UP 主情感健康度趋势 | report:view_own / report:view_all |
| GET | `/api/v1/opinion/offline/wordcloud` | 获取日级词云数据 | report:view_own / report:view_all |
| GET | `/api/v1/opinion/offline/engagement-link` | 获取弹幕评论联动分析结果 | report:view_all |
| GET | `/api/v1/opinion/offline/churn-risk` | 获取流失高危 UP 主预警名单 | report:view_all |
| GET | `/api/v1/opinion/offline/partition-ranking` | 获取分区舆情排行榜 | report:view_all |
| GET | `/api/v1/opinion/offline/user-profile` | 获取用户活跃度画像 | report:view_all |

##### 4.3.4.4 推荐引擎接口

| 方法 | 路径 | 说明 | 权限 |
|---|---|---|---|
| GET | `/api/v1/opinion/recommend/videos` | 获取混合推荐视频列表（舆情相似视频） | recommend:view_own / recommend:view_all |
| GET | `/api/v1/opinion/recommend/similar-opinion` | 获取与指定视频舆情走势相似的视频 | recommend:view_own / recommend:view_all |

##### 4.3.4.5 管理配置接口

| 方法 | 路径 | 说明 | 权限 |
|---|---|---|---|
| GET | `/api/v1/admin/users` | 获取用户列表 | user:manage |
| POST | `/api/v1/admin/users` | 创建新用户 | user:manage |
| PUT | `/api/v1/admin/users/{id}` | 修改用户信息与角色 | user:manage |
| DELETE | `/api/v1/admin/users/{id}` | 删除用户 | user:manage |
| GET | `/api/v1/admin/roles` | 获取角色与权限列表 | role:manage |
| GET | `/api/v1/admin/config/alarm-rules` | 查看当前报警规则配置 | system:config |
| PUT | `/api/v1/admin/config/alarm-rules` | 更新报警规则阈值 | system:config |
| GET | `/api/v1/admin/audit-logs` | 查看审计日志 | audit_log:view |

##### 4.3.4.6 通用查询参数规范

所有 GET 列表接口统一支持以下查询参数：

| 参数名 | 类型 | 说明 | 示例 |
|---|---|---|---|
| `video_id` | String | 按视频 ID 筛选 | `?video_id=BV1xx411c7mD` |
| `video_partition` | String | 按视频分区筛选 | `?video_partition=科技区` |
| `up_id` | Integer | 按 UP 主 ID 筛选 | `?up_id=123456789` |
| `sentiment_label` | String | 按情感标签筛选 | `?sentiment_label=POSITIVE` |
| `severity` | String | 按报警等级筛选 | `?severity=CRITICAL` |
| `date_from` | String | 起始日期（YYYY-MM-DD） | `?date_from=2026-05-15` |
| `date_to` | String | 截止日期（YYYY-MM-DD） | `?date_to=2026-05-22` |
| `dpm_min` | Integer | 最低 DPM 阈值 | `?dpm_min=5000` |
| `page` | Integer | 页码（从 1 开始） | `?page=1` |
| `page_size` | Integer | 每页条数（默认 20，最大 100） | `?page_size=50` |
| `sort_by` | String | 排序字段 | `?sort_by=window_end` |
| `sort_order` | String | 排序方向 asc/desc | `?sort_order=desc` |

##### 4.3.4.7 标准 API 响应格式

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "items": [...],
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

错误响应格式：

```json
{
  "code": 401,
  "message": "Token已过期，请刷新",
  "error": "TOKEN_EXPIRED",
  "timestamp": "2026-05-22T16:45:32.500Z"
}
```

##### 4.3.4.8 WebSocket 实时推送设计

```mermaid
sequenceDiagram
    participant Browser as "🌐 Vue大屏"
    participant Flask as "🔧 Flask (Flask-SocketIO)"
    participant MySQL as "🗄️ MySQL"
    
    Browser->>Flask: WebSocket 连接建立<br/>ws://host:5000/ws/opinion
    Flask-->>Browser: 连接确认 {type:"CONNECTED"}
    
    Browser->>Flask: 订阅频道<br/>{action:"subscribe", channel:"alarm_global"}
    Flask-->>Browser: 订阅确认 {type:"SUBSCRIBED", channel:"alarm_global"}
    
    loop 每 2 秒轮询
        Flask->>MySQL: SELECT * FROM rt_alarm_events<br/>WHERE is_notified=0 AND severity IN ('CRITICAL','HIGH')
        MySQL-->>Flask: 新报警记录
        
        alt 有新报警
            Flask-->>Browser: WebSocket Push<br/>{type:"ALARM", severity:"CRITICAL",<br/>video_title:"...", trigger_value:{...}}
            Flask->>MySQL: UPDATE rt_alarm_events SET is_notified=1
        end
    end
    
    Note over Browser,Flask: 浏览器端：收到报警 → 弹出红色弹窗 + 音效告警
```

---


### 4.4 前端展示与舆情大屏模块（Vue 3 + ECharts 5）

> **设计版本**: V3.0 — "Bilibili Native" 粉蓝轻奢明亮风
> **设计原则**: 沉浸式三幕入场 → 品牌粉蓝渐变 → Bilibili 原生视觉语言
> **设计参考**: Bilibili 品牌 VI 系统 / Galaxy 开源动效库 / 数字孪生大屏
> **⚠️ API契约**: 后端接口字段、入参、出参完全不变，纯前端重构

---

#### 4.4.1 设计理念与视觉语言

##### 4.4.1.1 "Bilibili Native" 设计系统

前端整体采用 Bilibili 品牌粉蓝渐变作为核心视觉语言，走**轻奢明亮风**——浅色底 + 毛玻璃卡片 + 微动效装饰，区别于传统暗色监控大屏的"黑客感"，更贴合 B 站年轻化、社区化的产品调性。

| 维度 | 设计决策 |
|---|---|
| **色彩基调** | 品牌粉 (`#FB7299`) + 品牌蓝 (`#23ADE5`) 双主色，浅灰底 (`#F5F6FA`)，白色卡片 |
| **卡片质感** | 毛玻璃 (`backdrop-filter: blur(16px)`) + 半透明白底 + 微光边框 |
| **字体** | 系统默认字体栈 (`-apple-system, PingFang SC, Microsoft YaHei`)，数值指标用等宽样式防抖动 |
| **动效理念** | Galaxy-inspired 动画系统：微光扫过、扫描线、粒子浮动、辉光环、数字弹跳、报警脉冲 |
| **空间感知** | 3 层深度：粒子背景层 → 毛玻璃卡片内容层 → Toast 报警覆盖层 |

##### 4.4.1.2 色彩空间精确定义

```
品牌粉：    #FB7299 (主按钮/强调色) → #FCD5E0 (浅粉)
品牌蓝：    #23ADE5 (辅助色)       → #C9EEFB (浅蓝)
背景：      #F5F6FA (页面底)       → #FFFFFF (卡片/面板)
文字：      #1A1A2E (主)           → #5A5A7A (辅) → #9CA3AF (弱)
正面情感：  #10B981 (极光绿)
负面情感：  #EF4444 (霓虹珊瑚)
警告：      #F59E0B (琥珀)
中性：      #9CA3AF (冷灰)
边框：      #E5E7EB (细)           → #D1D5DB (默认) → rgba(251,114,153,0.4) (辉光)
```

##### 4.4.1.3 Element Plus 组件覆写

全局 SCSS 对 Element Plus 默认样式做了品牌化覆写：

- 菜单激活项：粉蓝渐变背景 + 粉字加粗
- 输入框聚焦：粉红边框 + 3px 粉色扩散光晕
- 主按钮：品牌粉 (`#FB7299`)，hover 加深至 `#E8618A`
- 表格：圆角 (`14px`)，浅色表头，hover 行淡粉底色
- 滚动条：5px 宽度，浅灰 thumb

---

#### 4.4.2 用户旅程设计（三幕式体验）

前端采用三幕式叙事结构，从登录到指挥舱形成完整的仪式感流：

```
┌──────────┐      ┌──────────────────┐      ┌─────────────────────────────┐
│  Act I   │ ───→ │      Act II      │ ───→ │          Act III            │
│ 认证网关 │      │   系统初始化序列   │      │      Sentinel 指挥舱         │
│          │      │  (Boot Sequence)  │      │                             │
│ 粉蓝渐变 │      │  4步进度动画      │      │  三剖面: 全景 / 热点 / UP主  │
│ 毛玻璃卡 │      │  银河轨道光环     │      │  + 管理后台子页面             │
│ 网格背景 │      │  Logo SVG 描边    │      │                             │
└──────────┘      └──────────────────┘      └─────────────────────────────┘
```

##### Act I: 认证网关 — `Login.vue`

- 粉蓝渐变全屏背景 (`bg-gradient-soft`)
- 3 个浮动装饰圆 (`deco-circle`) 营造空间感
- CSS 网格纹理背景 (`grid-bg`)
- 毛玻璃登录卡片 (`card-glass`) 居中，品牌 SVG Logo（粉蓝渐变描边）
- 涟漪按钮 (`btn-ripple`) + loading spinner
- 登录成功 → `ElMessage.success('鉴权通过')` → 路由跳转 `/boot`

##### Act II: 系统初始化序列 — `BootSequence.vue`（3~4 秒）

这是前端体验的"仪式感"环节：

| 步骤 | 显示内容 | 动画效果 | 持续时间 |
|---|---|---|---|
| 1 | `⟳ 建立安全通道` | 旋转图标 + 进度条填充 | 0.8s |
| 2 | `◉ 接入实时数据流` | 脉冲波纹式图标 | 1.0s |
| 3 | `⬡ 校准情感分析引擎` | 六边形旋转 | 1.0s |
| 4 | `✓ 系统就绪 · 进入指挥舱` | 勾选 + 进入按钮淡入 | 0.6s |

视觉增强：
- Logo SVG 圆形描边动画 (`stroke-dasharray` + `stroke-dashoffset`)
- 银河轨道旋转光环 (`glow-ring`) 围绕 Logo
- 步骤间渐变连接线，active 步骤粉色辉光
- 序列完成后 "进入指挥舱" 按钮涟漪淡入
- 预热加载：序列期间后台调用 `GET /api/v1/opinion/realtime/dpm`

##### Act III: Sentinel 指挥舱 — `Dashboard.vue`

大屏采用**三剖面切换**架构，复用 Vue `<Transition mode="out-in">` 确保切换流畅：

```
┌─────────────────────────────────────────────┐
│  ┌─ 顶部指令栏 ────────────────────────────┐│
│  │ SENTINEL // ACTIVE · 实时时间 · WS ●    ││
│  │ [剖面1:全景] [剖面2:热点] [剖面3:UP主]   ││
│  │                    报警铃铛 + 用户菜单   ││
│  └────────────────────────────────────────┘│
│  ┌───────────────────┐ ┌──────────────────┐│
│  │                   │ │                  ││
│  │  6卡片网格布局    │ │  报警Toast队列   ││
│  │  (根据剖面切换)   │ │  (右上角滑入)    ││
│  │                   │ │                  ││
│  │  交错入场动画     │ │  CRITICAL红发光  ││
│  └───────────────────┘ └──────────────────┘│
└─────────────────────────────────────────────┘
```

**剖面1「全景」** — 全局态势感知（6 卡片网格）：
| 卡片 | 组件 | 说明 |
|---|---|---|
| DPM 实时趋势 | `DpmLineChart` | 粉色平滑面积图，LIVE 呼吸灯徽章 |
| 情感分布 | `SentimentPieChart` | 正/中/负三色环形图 |
| 突发热点 TOP10 | 排行列表 | 排名数字 + 视频名 + CountUp 数字 |
| 高频词云 | `WordCloudChart` | 词云可视化 |
| 情感热力图 | `SentimentHeatmap` | 点击跳转视频详情 |
| UP 满意度 | 健康度排行 | 6 个 UP 主 + 彩色进度条 |

**剖面2「热点」** — 舆情聚焦：
- 实时报警聚焦：`AlarmList` 组件 + 等级色标
- 水军嫌疑排行
- UP 情绪指数排行
- 带 `card-shimmer` 微光扫过效果

**剖面3「UP主」** — UP 主健康度：
- UP 健康度日趋势
- 流失风险排行
- 满意度对比

视觉增强：
- 粒子浮动背景 (`particles-container`)
- CRT 扫描线叠加 (`scan-line-overlay`)
- 6 卡片交错入场动画 (`card-stagger-1` ~ `card-stagger-6`)
- DPM 卡片粉色渐变边框 (`BorderBox` 组件)
- 顶部 LIVE 呼吸指示灯 (`indicator-breathe`)
- 报警铃铛脉冲动画 (`alarm-pulse`)

---

#### 4.4.3 交互设计规范

##### 4.4.3.1 报警通知系统（Toast 队列）

WebSocket 实时推送报警事件，前端以 Toast 队列形式展示：

1. **右上角滑入** 毛玻璃 Toast 卡片
2. 卡片展示：等级色条 + 视频标题 + 报警类型
3. 6 秒自动消失
4. CRITICAL 级别：红色发光阴影 (`alarm-pulse`)
5. 顶部报警计数徽章带数字弹跳动画 (`number-bounce`)
6. WebSocket 断线时自动降级为 polling 模式

##### 4.4.3.2 数据刷新策略

| 数据 | 刷新间隔 | 动画策略 |
|---|---|---|
| DPM 趋势 | 5 秒 | ECharts 增量更新，平滑平移 |
| 情感分布 | 5 秒 | 环形图弧长渐变过渡 |
| 热点视频 | 30 秒 | 排名变化行高亮闪烁 (`rank-flash`) |
| 热词云 | 5 秒 | 词频渐进迭代 |
| 报警流 | WebSocket 实时 | TransitionGroup 列表动画 |

##### 4.4.3.3 微交互细节

- **卡片悬浮**: 上浮 4px + 粉蓝辉光 (`card-lift-glow`)
- **微光扫过**: 卡片伪元素倾斜光带周期性扫过 (`card-shimmer`)
- **数字弹跳**: 数值变化时 `number-bounce` 弹性动画
- **排名变动**: 行背景粉色闪烁 2 次 (`rank-flash`)
- **按钮涟漪**: 点击时径向渐变扩散 (`btn-ripple`)
- **剖面切换**: `profile-in` (0.35s 上浮淡入) / `profile-out` (0.15s 淡出)
- **页面过渡**: Vue Router 全局 `page-enter/leave` 动画

---

#### 4.4.4 动画系统（Galaxy-inspired）

前端从 uiverse-io/galaxy 开源项目中提取了以下动画模式，统一注入到 `global.scss`：

| 动画 keyframe | 用途 | 来源 |
|---|---|---|
| `fade-in-up` | 页面/卡片入场 | 基础 |
| `card-shimmer` | 卡牌微光扫过 | Galaxy Cards |
| `scan-line-drift` | CRT 扫描线漂移 | Galaxy Patterns |
| `particle-drift` | 粒子浮动背景 | Galaxy Patterns |
| `glow-ring` | 辉光环脉冲 | Galaxy Cards |
| `number-bounce` | 数字弹性弹跳 | Galaxy Buttons |
| `alarm-pulse` | 报警红色脉冲扩散 | Galaxy Notifications |
| `indicator-breathe` | LIVE 指示器绿色呼吸灯 | 自定义 |
| `border-beam-rotate` | 流光边框旋转 | Galaxy Cards |
| `text-reveal` | 文字渐入带模糊 | 自定义 |
| `rank-flash` | 排名变化闪烁 | 自定义 |

| 工具类 | 效果 |
|---|---|
| `.border-beam` | 旋转渐变边框 |
| `.scan-line-overlay` | 全屏扫描线叠加 |
| `.particles-container` | 浮动粒子容器 |
| `.card-lift-glow` | 卡片悬浮粉蓝辉光 |
| `.card-shimmer` | 微光扫过效果 |
| `.glow-ring` | 辉光脉冲环 |
| `.btn-ripple` | 按钮涟漪扩散 |
| `.indicator-live` | LIVE 呼吸指示灯 |

---

#### 4.4.5 核心图表组件

| 组件 | 文件 | 说明 |
|---|---|---|
| **DpmLineChart** | `components/charts/DpmLineChart.vue` | DPM 粉色平滑面积图，渐变填充，LIVE 角标 |
| **SentimentPieChart** | `components/charts/SentimentPieChart.vue` | 情感分布环形图，正/中/负三色，中心总计 |
| **WordCloudChart** | `components/charts/WordCloudChart.vue` | 词云图 (echarts-wordcloud)，颜色映射情感 |
| **SentimentHeatmap** | `components/charts/SentimentHeatmap.vue` | 视频时间轴情感热力图，点击跳转详情，tooltip 智能翻转 |
| **TrendLineChart** | `components/charts/TrendLineChart.vue` | 通用情感趋势折线图，OfflineReport + VideoDetail 复用 |

所有图表统一使用粉蓝渐变背景 (`linear-gradient`)，Canvas 渲染器，增量更新策略。

---

#### 4.4.6 通用组件

| 组件 | 文件 | 说明 |
|---|---|---|
| **ChartPanel** | `components/common/ChartPanel.vue` | 图表面板外套：glass-panel + scan-line 叠加 + 标题栏，消除 10+ 处重复 |
| **AlarmList** | `components/common/AlarmList.vue` | 报警列表：等级色标 + 延迟入场动画，Dashboard + RealtimeSentiment 复用 |
| **RankingList** | `components/common/RankingList.vue` | 通用排行列表模板：序号 + 名称 + 数值 + 高亮 |
| **BorderBox** | `components/common/BorderBox.vue` | 粉蓝渐变装饰边框容器 |
| **CountUp** | `components/common/CountUp.vue` | 数字滚动动画组件 |

---

#### 4.4.7 完整路由与页面清单

| 路由 | 页面文件 | 说明 | 权限 |
|---|---|---|---|
| `/login` | `views/auth/Login.vue` | 登录页（公开） | — |
| `/boot` | `views/BootSequence.vue` | 系统初始化序列 | 已登录 |
| `/dashboard` | `views/Dashboard.vue` | Sentinel 指挥舱主屏（三剖面） | `sentiment:view_all` |
| `/opinion/realtime` | `views/opinion/RealtimeSentiment.vue` | 实时情感分析详情 | `sentiment:view_own` |
| `/opinion/video/:id` | `views/opinion/VideoDetail.vue` | 视频舆情详情 | `video:view_own` |
| `/opinion/report` | `views/opinion/OfflineReport.vue` | 离线报表中心 | `report:view_own` |
| `/opinion/recommend` | `views/opinion/RecommendList.vue` | 推荐视频列表 | `recommend:view_own` |
| `/admin/users` | `views/admin/UserManagement.vue` | 用户管理 (CRUD) | `user:manage` |
| `/admin/audit` | `views/admin/AuditLog.vue` | 审计日志 | `audit:read` |

路由守卫：`router.beforeEach` 检查 JWT 登录状态 + 权限匹配，未登录重定向 `/login`，无权限重定向 `/dashboard`。

---

#### 4.4.8 前端页面 → API 映射

| 页面 | 调用的 API 端点 |
|---|---|
| 登录 | `POST /api/v1/auth/login` |
| 系统初始化 | `GET /api/v1/auth/me` + `GET /api/v1/opinion/realtime/dpm` (预热) |
| 全景剖面 | `/realtime/sentiment` + `/realtime/dpm` + `/realtime/hotwords` + `/realtime/hot-videos` + `/offline/wordcloud` + `/offline/up-health` |
| 热点剖面 | `/realtime/alarms` + `/realtime/water-army` + `/realtime/up-index` |
| UP主剖面 | `/offline/up-health` + `/offline/churn-risk` + `/offline/trend` |
| 实时情感分析 | `/realtime/sentiment` + `/realtime/dpm` + `/realtime/hotwords` + `/realtime/alarms` + `/realtime/water-army` |
| 离线报表 | `/offline/trend` + `/offline/up-health` + `/offline/wordcloud` + `/offline/engagement-link` + `/offline/churn-risk` + `/offline/partition-ranking` + `/offline/user-profile` |
| 视频详情 | `/realtime/sentiment?video_id=` + `/offline/trend?video_id=` + `/recommend/similar-opinion?video_id=` |
| 推荐管理 | `/recommend/videos` + `/recommend/similar-opinion` |
| 用户管理 | `/admin/users` CRUD |
| 审计日志 | `/admin/audit-logs` |
| WebSocket | `alarm` 事件 → Toast 队列 (fallback: polling) |

Pinia Store 架构：
- `store/auth.js` — 认证状态：login / fetchMe / refresh / logout + JWT localStorage 持久化
- `store/opinion.js` — 舆情数据：16 个 API 调用方法，与接口文档端点一一对齐
- `store/websocket.js` — WebSocket：报警实时推送 + polling fallback

---

#### 4.4.9 验收标准

| # | 标准 | 要求 |
|---|---|---|
| 1 | 三幕式体验 | Act I→II→III 完整流转，Boot Sequence 3~4 秒自动过渡 |
| 2 | Toast 报警 | 右上角滑入，6 秒自动消失，CRITICAL 红色发光脉冲 |
| 3 | 剖面切换 | 三个剖面 `<Transition mode="out-in">` 平滑过渡，数据按需加载 |
| 4 | 图表动画 | DPM 增量更新无闪烁，ECharts Canvas 渲染 |
| 5 | 品牌色一致 | 严格遵循 Bilibili 粉 (#FB7299) + 蓝 (#23ADE5) 色板 |
| 6 | API 不变 | 所有接口调用保持原有字段和参数，Pinia store 16 个方法与接口文档对齐 |
| 7 | WebSocket 鲁棒 | 断线自动降级 polling，重连后恢复 WS |
| 8 | 管理后台 | 用户 CRUD + 审计日志 + 权限路由守卫 + 页面过渡动画 |

## 5. 非功能需求、技术选型约束、风险与假设

### 5.1 性能需求

| 指标 | 目标值 | 实现策略 |
|---|---|---|
| **弹幕流接入吞吐量** | 稳定 50,000 ~ 200,000 条/秒，峰值 500,000 条/秒 | Kafka 64 分区并行写入 + 批量压缩（gzip） |
| **Spark Streaming 处理延迟** | P99 ≤ 2 秒（含 NLP 处理） | batch interval = 2s + mapPartitions 并行 NLP |
| **前端大屏刷新延迟** | ≤ 2 秒（数据链路：Kafka→Spark→MySQL→API→Vue） | 增量查询 + 前端缓存 + WebSocket 推送推送 |
| **API 查询响应时间** | P95 ≤ 200ms（简单查询），P95 ≤ 500ms（复杂组合查询） | MySQL 索引优化 + 查询结果缓存 + Flask 连接池 |
| **MySQL 写入吞吐** | 支持 ≥ 5,000 rows/s 批量写入 | 批量 INSERT（每批 500 行）+ InnoDB 优化 |
| **NLP 处理吞吐** | 单 Worker ≥ 500 条/秒 | 多进程 NLP Worker + jieba 并行分词 |
| **WebSocket 并发连接** | 支持 ≥ 500 并发大屏连接 | Flask-SocketIO + gevent 异步 |
| **系统可用性** | ≥ 99.9%（年故障时间 ≤ 8.76 小时） | 多节点部署 + 故障自动切换 |

### 5.2 安全性需求

| 需求 | 目标值 | 实现策略 |
|---|---|---|
| **用户认证** | JWT Token，有效期 2h，支持 Refresh Token 续期 | Flask + PyJWT，HS256 签名 |
| **密码存储** | bcrypt 哈希，cost factor = 12 | Python bcrypt 库 |
| **API 访问控制** | 基于 RBAC 的细粒度权限校验 | Flask 装饰器 `@require_auth` + `@require_permission` |
| **SQL 注入防护** | 100% 使用参数化查询 | PyMySQL execute(query, params) |
| **XSS 防护** | 前端输出编码 + CSP Header | Vue 默认转义 + Flask-Talisman |
| **CORS 配置** | 仅允许白名单域名跨域 | Flask-CORS 配置 origin 白名单 |
| **审计日志** | 记录所有敏感操作（登录/查询/导出/配置修改） | MySQL audit_logs 表 + Flask after_request 钩子 |
| **敏感数据脱敏** | sender_uid → hash、IP 脱敏 | SHA256 哈希处理 |
| **HTTPS 传输** | 生产环境全站 HTTPS | Nginx 反向代理 + SSL 证书 |
| **速率限制** | API ≥ 100 req/s per IP、登录 ≥ 5 次/min per IP | Flask-Limiter |

### 5.3 高可用与容错性

| 场景 | 应对策略 |
|---|---|
| **Kafka Broker 宕机** | 集群 node1:9092 至少配置 3 个 Broker，2 副本保证数据不丢失。Spark Streaming DirectStream 自动重连。 |
| **Spark Streaming 故障重启** | 启用 Spark Checkpoint（HDFS本地路径），恢复后从 Checkpoint 继续消费，WAL 日志保证 exactly-once 语义。 |
| **MySQL 主库宕机** | MySQL 主从复制 + 故障自动切换（Keepalived/MHA），切换时间 ≤ 30 秒。Spark Streaming 写入失败自动缓存到 Kafka `nlp_result` 重试。 |
| **Flask API 服务宕机** | 多进程 Gunicorn + Nginx 负载均衡，单个 Worker 异常不影响其他 Worker。 |
| **弹幕采集器网络中断** | 采集器本地缓冲队列 + 重试，Kafka 持久化保证数据不丢失（retention=24h）。 |
| **NLP Worker 内存溢出** | 限制单批处理文本量 ≤ 1000 条/批 + 超时 5 秒强制重启子进程。 |
| **前端大屏断连** | WebSocket 心跳 + 自动重连 + 断连期间从 MySQL 补拉缺失数据。 |

### 5.4 技术选型约束

本平台严格遵循以下技术选型约束，文档中不包含任何不相关的技术：

| 技术组件 | 约束说明 | 版本 |
|---|---|---|
| **消息队列** | 仅使用 Apache Kafka，集群地址 `node1:9092` | Kafka 3.x |
| **实时流计算** | **仅使用 Spark Streaming（DStream API）**，严禁使用 Structured Streaming！ | Scala 2.13.10 / Spark 3.3.1 |
| **离线计算与数仓** | 使用 SparkSQL，所有计算结果统一落盘至 MySQL | Scala 2.13.10 / Spark 3.3.1 |
| **后端服务** | Python + Flask 框架，提供 RESTful API 与 WebSocket | Python 3.12 / Flask 2.3.x |
| **前端展示** | Vue + ECharts，响应式暗黑科技风设计 | Vue 3 / ECharts 5.x |
| **数据库** | MySQL 关系型数据库，所有业务数据和管理数据统一存储 | MySQL 8.0 |

**明确排除的技术（严禁使用）：**

| 排除技术 | 排除原因 |
|---|---|
| **Redis** | 统一使用 MySQL 存储，不引入额外缓存中间件以降低架构复杂度 |
| **Hadoop HDFS** | 离线计算统一使用 SparkSQL + MySQL，不引入 Hadoop 生态 |
| **Docker / Kubernetes** | 当前阶段采用裸机/虚拟机部署，容器化属于后续迭代范围 |
| **Flink** | 统一使用 Spark Streaming 做实时流计算，保持技术栈一致性 |
| **Structured Streaming** | 严格按照需求仅使用 DStream API（Spark Streaming），不使用 Structured Streaming |

### 5.5 项目风险与应对假设

| 序号 | 风险类型 | 风险描述 | 影响程度 | 发生概率 | 应对策略与假设 |
|---|---|---|---|---|---|
| 1 | **数据源风险** | B站弹幕 API 接口限流或关闭，导致数据采集中断 | 高 | 中 | **假设**：B站开放平台 API 持续可用且额度充足。**应对**：实现多 API Key 轮换调用 + 请求间隔动态调整（自适应限流窗口），备选方案为 WebSocket 模拟接入 |
| 2 | **NLP 准确率风险** | 通用情感分析模型（SnowNLP）在B站弹幕场景下准确率不达标（< 70%） | 高 | 中高 | **应对**：使用标注好的 B站弹幕语料（≥ 10 万条）对模型做 Domain Adaptation 微调；设立人工标注持续反馈闭环（Active Learning） |
| 3 | **性能瓶颈风险** | Spark Streaming 单节点 NLP 处理能力不足，导致 Kafka Lag 持续增大 | 高 | 中 | **应对**：Kafka 按 video_id hash 分区，Spark Streaming 增加 Executor 并行度；NLP Worker 采用 Python 多进程池（ProcessPoolExecutor）；极端情况下可降级处理（采样 50% 弹幕做 NLP，全量做统计） |
| 4 | **MySQL 读写冲突** | Spark Streaming 高频率写入 MySQL 与 Flask API 高频查询之间产生锁冲突，影响读写性能 | 中 | 中 | **应对**：实时写入表（rt_*）与离线报表表（opinion_*）物理分离；实时写入使用 INSERT DELAYED 或批量 INSERT；API 查询使用只读从库，主库仅写入 |
| 5 | **网络延迟风险** | 弹幕采集器 → Kafka → Spark Streaming → MySQL → Flask → Vue 链路过长，端到端延迟超 3 秒 | 中 | 低 | **应对**：Spark Streaming batch interval 设为 2s（非默认的更长间隔）；Kafka 和 Spark 集群部署在同一网络区域内，避免跨机房传输 |
| 6 | **前端大屏性能风险** | 2 秒刷新频率 + 大量 ECharts 图表同时渲染，导致浏览器页面卡顿或内存泄漏 | 中 | 中 | **应对**：Vue 组件按需渲染（仅可视区域图表更新）；ECharts 使用 Canvas 渲染器（非 SVG）；图表数据增量更新而非全量替换；5 分钟后自动降低刷新频率至 5 秒 |
| 7 | **ALS 推荐冷启动风险** | 新视频或新 UP 主缺乏历史弹幕数据，ALS 协同过滤无法生成有效推荐 | 低 | 高 | **应对**：冷启动期使用基于标签+分区的 Content-Based 推荐兜底；ALS 推荐结果与实时热度推荐做加权混合，确保始终有推荐内容 |
| 8 | **权限越权风险** | RBAC 权限配置错误，导致 UP 主可查看其他 UP 主的弹幕数据 | 高 | 低 | **应对**：API 层实现双层校验（装饰器声明式 + Service 层编程式）；审计日志记录所有数据查询操作；定期做权限矩阵审查 |
| 9 | **数据安全合规风险** | 弹幕发送者 UID 明文存储可能违反数据隐私法规 | 中 | 中 | **假设**：数据采集层已做 UID → SHA256 哈希匿名化处理。**应对**：sender_uid 字段仅存储哈希值，不存储明文 UID；定期审计数据存储合规性 |
| 10 | **运维人力风险** | 团队缺乏 Kafka/Spark Streaming 集群运维经验，故障恢复时间过长 | 中 | 中 | **假设**：核心开发人员具备 Spark 和 Kafka 运维基础技能。**应对**：编制详细运维手册（含常见故障排查 SOP）+ 核心组件配置自动化脚本 |

### 5.6 关键假设条件

| 序号 | 假设领域 | 假设内容 | 假设失效后的备案 |
|---|---|---|---|
| 1 | **数据采集** | B站弹幕数据可通过合法合规的 API 接口持续稳定获取，单视频弹幕采集延迟 ≤ 1 秒 | 切换至 WebSocket 模拟采集方案或第三方付费数据服务 |
| 2 | **B站平台稳定性** | B站平台 API 不出现超过 10 分钟的全局不可用状态 | Kafka 持久化缓存（retention=24h），恢复后 Spark Streaming 从 Offset 追赶消费 |
| 3 | **NLP 模型效果** | 微调后的情感分析模型在 B站弹幕短文本场景下的三分类 F1 ≥ 0.85 | 降级为规则+关键词匹配兜底方案，同时加快人工标注→模型迭代周期 |
| 4 | **弹幕采集合规性** | 弹幕数据采集符合B站开放平台服务协议，不触及反爬风控阈值 | 接入B站官方开放平台正式接口，签署数据合作协议 |
| 5 | **资源充足性** | Kafka 集群 ≥ 3 节点、Spark 集群 ≥ 5 Executor（每节点 8C32G）、MySQL 主从 ≥ 2 节点 | 不足时优先保证核心实时指标链路（DPM + 情感占比），弱化离线分析频率 |
| 6 | **用户接受度** | UP 主和运营人员认可弹幕情感分析结果，对 NLP 准确率 ≥ 85% 表示可接受 | 提供"弹幕原文对照"功能，允许用户手动纠偏并反馈，持续优化模型 |
| 7 | **Schema 演化** | 弹幕 JSON 数据字段在项目周期内不发生破坏性变更 | 数据采集层和 Spark Streaming 解析层均采用"忽略未知字段 + 默认值填充"策略 |

---

> **文档结束**
>
> *本文档由舆情大数据架构团队编制，版本 V1.0（草稿），适用于项目需求评审、技术方案设计和开发排期参考。如有疑问，请联系项目技术负责人。*