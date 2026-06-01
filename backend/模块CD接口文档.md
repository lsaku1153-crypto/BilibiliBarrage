# 模块CD接口文档

## 模块4.3（Flask后端API）对接下游模块4.4的完整接口规范

---

## 1. 文档概述

### 1.1 文档信息

| 属性 | 内容 |
|---|---|
| **文档名称** | 模块CD接口文档 — 模块4.3（Flask后端API）→ 模块4.4（Vue前端） 接口规范 |
| **文档版本** | V1.0 |
| **创建日期** | 2026-06-01 |
| **前置文档** | 模块AB接口文档.md、模块BC接口文档.md |
| **适用范围** | 模块4.4（Vue前端大屏 + 管理后台）的开发人员 |

### 1.2 文档目的

本文档定义**模块4.3（Flask后端API）**对外暴露的全部HTTP接口和WebSocket事件，作为前端开发的唯一数据契约。模块4.4开发人员无需了解MySQL表结构或后端实现细节即可完成对接。

### 1.3 BRD模块编号对照

| BRD编号 | 模块 | 状态 | 本文档角色 |
|---|---|---|---|
| 4.1 | 数据采集与实时分析 | 已完成 | 上游数据源 |
| 4.2 | 离线分析与推荐 | 已完成 | 上游数据源 |
| **4.3** | **后端管理与API** | **已完成** | **接口提供方** |
| 4.4 | 前端展示与舆情大屏 | 待开发 | 接口消费方 |

---

## 2. 系统架构与数据流

```
模块4.1 (collector)          模块4.2 (Spark离线)          模块4.3 (Flask API)        模块4.4 (Vue前端)
─────────────────          ──────────────────          ──────────────────        ──────────────────
Kafka → MySQL rt_* 表       MySQL opinion_* 表          查询 MySQL               调用 REST API
                                                         │                        │
                                                         ├── JWT 认证 + RBAC       ├── localStorage Token
                                                         ├── 16 个 REST 端点  ──→  ├── 大屏轮询 (2~30s)
                                                         ├── WebSocket 报警  ──→  └── 管理后台按需请求
                                                         └── 统一 JSON 响应格式
```

---

## 3. 通用规范

### 3.1 请求规范

```
Base URL: http://{host}:5000/api/v1
Content-Type: application/json
Authentication: Authorization: Bearer <access_token>
```

### 3.2 通用查询参数

| 参数 | 类型 | 说明 | 示例 |
|---|---|---|---|
| `video_id` | String | B站视频ID | `BV1xx411c7mD` |
| `up_id` | Integer | UP主ID | `123456789` |
| `video_partition` | String | 分区名 | `科技区` |
| `date_from` | String | 起始日期 | `2026-05-15` |
| `date_to` | String | 截止日期 | `2026-05-30` |
| `page` | Integer | 页码(从1开始) | `1` |
| `page_size` | Integer | 每页条数(上限100) | `20` |
| `sort_by` | String | 排序字段(白名单校验) | `window_end` |
| `sort_order` | String | asc / desc | `desc` |

### 3.3 标准响应格式

**成功：**
```json
{
  "code": 200,
  "message": "success",
  "data": {
    "items": [...],
    "pagination": { "page": 1, "page_size": 20, "total": 156, "total_pages": 8 }
  },
  "timestamp": "2026-06-01T17:30:00.000Z"
}
```

**错误：**
```json
{
  "code": 401,
  "message": "令牌已过期",
  "error": "TOKEN_EXPIRED",
  "timestamp": "2026-06-01T17:30:00.000Z"
}
```

### 3.4 HTTP状态码

| Code | 含义 | 前端处理 |
|---|---|---|
| 200 | 成功 | — |
| 201 | 创建成功 | — |
| 400 | 参数错误 | 提示用户修正 |
| 401 | Token过期/无效 | 自动调用 `/auth/refresh`，失败跳登录页 |
| 403 | 权限不足 | 提示"无权限访问" |
| 404 | 资源不存在 | 提示"数据不存在" |
| 429 | 请求频率超限 | 等待后重试 |

### 3.5 时间格式

所有时间字段统一 **UTC ISO 8601** 传输：`2026-06-01T17:30:00.000Z`，前端用 `dayjs` 转换为本地时区展示。

---

## 4. 认证接口

### 4.1 POST /api/v1/auth/login — 登录

**请求体：**
```json
{
  "username": "admin",
  "password": "admin123"
}
```

**响应：**
```json
{
  "code": 200,
  "data": {
    "access_token": "eyJhbGci...",
    "refresh_token": "eyJhbGci...",
    "user": { "user_id": 1, "username": "admin", "role": "ADMIN", "up_id": null }
  }
}
```

### 4.2 POST /api/v1/auth/refresh — 刷新Token

**请求体：**
```json
{ "refresh_token": "eyJhbGci..." }
```

**响应：**
```json
{
  "code": 200,
  "data": { "access_token": "eyJhbGci..." }
}
```

### 4.3 GET /api/v1/auth/me — 当前用户信息

**请求头：** `Authorization: Bearer <access_token>`

**响应：**
```json
{
  "code": 200,
  "data": {
    "id": 1, "username": "admin", "role": "ADMIN", "up_id": null,
    "is_active": 1, "created_at": "2026-05-01T00:00:00Z"
  }
}
```

---

## 5. 实时舆情接口

> 数据源：模块4.1 Spark Streaming 写入的 MySQL `rt_*` 表
> 刷新频率：大屏 2~30 秒轮询，高频接口有 2 秒短缓存

### 5.1 情感分布

```
GET /api/v1/opinion/realtime/sentiment
权限: sentiment:view_own / sentiment:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_id` | 否 | 视频ID |
| `up_id` | 否 | UP主ID |
| `video_partition` | 否 | 分区名 |
| `window_type` | 否 | 窗口类型 `10s` / `30s` / `5min`，默认 `30s` |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "video_id": "BV1xx411c7mD",
      "video_title": "【深度解析】2026年AI大模型技术趋势",
      "video_partition": "科技区",
      "up_id": 123456789,
      "up_name": "科技观察家",
      "total_danmaku": 1250,
      "positive_count": 978,
      "neutral_count": 163,
      "negative_count": 109,
      "positive_ratio": 0.7824,
      "neutral_ratio": 0.1304,
      "negative_ratio": 0.0872,
      "sentiment_index": 78.50,
      "aggressive_count": 15,
      "aggressive_ratio": 0.0120,
      "video_time_start": 0.00,
      "video_time_end": 30.00,
      "window_start": "2026-06-01T17:29:30.000Z",
      "window_end": "2026-06-01T17:30:00.000Z",
      "window_type": "30s"
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 120, "total_pages": 6 }
  },
  "timestamp": "2026-06-01T17:30:00.000Z"
}
```

**前端用法：**
- 大屏情感环形图 → 取最后一组 `{positive_ratio, neutral_ratio, negative_ratio}`
- 情感走势折线图 → 取所有 item，按 `window_end` 排序画时间轴
- 视频热力图 → `?group_by=video_time`，用 `video_time_start/end` 画纵向热力

### 5.2 弹幕密度 (DPM)

```
GET /api/v1/opinion/realtime/dpm
权限: video:view_own / video:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_id` | 否 | 视频ID |
| `up_id` | 否 | UP主ID |
| `video_partition` | 否 | 分区名 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "video_id": "BV1xx411c7mD",
      "video_title": "【深度解析】2026年AI大模型技术趋势",
      "video_partition": "科技区",
      "up_id": 123456789,
      "up_name": "科技观察家",
      "dpm": 850,
      "unique_senders": 420,
      "avg_video_time": 310.50,
      "window_start": "2026-06-01T17:29:58.000Z",
      "window_end": "2026-06-01T17:30:00.000Z"
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 180, "total_pages": 9 }
  }
}
```

**前端用法：** 大屏 DPM 实时趋势线 → `dpm` 值 + `window_end` 时间轴

### 5.3 突发热点视频

```
GET /api/v1/opinion/realtime/hot-videos
权限: video:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `limit` | 否 | 返回条数，默认20，上限50 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "videos": [{
      "video_id": "BV1xx411c7mD",
      "video_title": "【争议】某品牌实测翻车",
      "video_partition": "科技区",
      "up_id": 987654321,
      "up_name": "数码测评师",
      "peak_dpm": 12500,
      "max_senders": 3200
    }]
  }
}
```

**前端用法：** 大屏右侧"突发热点视频 Top10"列表

### 5.4 高频词

```
GET /api/v1/opinion/realtime/hotwords
权限: video:view_own / video:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_id` | 否 | 视频ID（同时返回该视频+全平台热词） |
| `video_partition` | 否 | 分区名 |
| `limit` | 否 | 返回条数，默认20，上限50 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "words": [{
      "video_id": "BV1xx411c7mD",
      "keyword": "退钱",
      "frequency": 156,
      "sentiment_avg": 0.1234,
      "is_negative_trend": true,
      "window_start": "2026-06-01T17:29:58.000Z",
      "window_end": "2026-06-01T17:30:00.000Z"
    }]
  }
}
```

**前端用法：** 大屏词云图 → `keyword` + `frequency`，`is_negative_trend=true` 标红色

### 5.5 报警事件

```
GET /api/v1/opinion/realtime/alarms
权限: alarm:receive_own / alarm:receive_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_id` | 否 | 视频ID |
| `up_id` | 否 | UP主ID |
| `severity` | 否 | CRITICAL / HIGH / MEDIUM / LOW |
| `is_handled` | 否 | 0=未处理 1=处理中 2=已处理 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "alarm_id": "alarm_20260601_173000_001",
      "alarm_type": "SENTIMENT_CRASH",
      "video_id": "BV1xx411c7mD",
      "video_title": "【争议】某品牌实测翻车",
      "video_partition": "科技区",
      "up_id": 987654321,
      "up_name": "数码测评师",
      "severity": "CRITICAL",
      "alarm_time": "2026-06-01T17:30:00.000Z",
      "trigger_condition": "negative_ratio > 0.6 within 10s window",
      "trigger_value_json": "{\"negative_ratio\":0.73,\"dpm\":8500,\"baseline_dpm\":1200}",
      "video_time_start": 180.00,
      "video_time_end": 190.00,
      "sample_danmaku_json": "[\"退钱！\",\"这也太坑了\",\"取关\"]",
      "top_keywords_json": "[\"退钱\",\"取关\",\"太坑\"]",
      "estimated_audience": 25000,
      "is_notified": 0,
      "is_handled": 0
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 42, "total_pages": 3 }
  }
}
```

### 5.6 UP主满意度

```
GET /api/v1/opinion/realtime/up-index
权限: video:view_own / video:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `up_id` | 否 | UP主ID（UP角色自动限制为自身） |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "up_id": 123456789,
      "up_name": "科技观察家",
      "video_count": 5,
      "total_danmaku": 8500,
      "satisfaction_score": 78.50,
      "positive_ratio": 0.7824,
      "negative_ratio": 0.0872,
      "aggressive_ratio": 0.0120,
      "trend_direction": "RISING",
      "window_end": "2026-06-01T17:30:00.000Z"
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 1, "total_pages": 1 }
  }
}
```

### 5.7 水军嫌疑

```
GET /api/v1/opinion/realtime/water-army
权限: video:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_id` | 否 | 视频ID |
| `suspect_level` | 否 | HIGH / MEDIUM / LOW / NONE |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "video_id": "BV1xx411c7mD",
      "video_title": "某热门视频",
      "up_id": 123456789,
      "up_name": "某UP主",
      "total_danmaku": 5000,
      "unique_text_count": 1200,
      "duplicate_ratio": 0.7600,
      "unique_sender_count": 800,
      "sender_dedup_ratio": 0.1600,
      "suspect_level": "HIGH",
      "suspect_reason": "文本重复率76% + 发送者去重率16%",
      "window_end": "2026-06-01T17:30:00.000Z"
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 3, "total_pages": 1 }
  }
}
```

---

## 6. 离线分析接口

> 数据源：模块4.2 SparkSQL T+1 写入的 MySQL `opinion_*` 表
> 默认查询昨日数据，可通过 `date_from/date_to` 指定日期范围

### 6.1 历史情感走势

```
GET /api/v1/opinion/offline/trend
权限: report:view_own / report:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_id` | 否 | 视频ID |
| `up_id` | 否 | UP主ID |
| `video_partition` | 否 | 分区名 |
| `date_from` | 否 | 起始日期 YYYY-MM-DD |
| `date_to` | 否 | 截止日期 YYYY-MM-DD |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "stat_date": "2026-05-31",
      "video_id": "BV1xx411c7mD",
      "video_title": "【深度解析】2026年AI大模型技术趋势",
      "video_partition": "科技区",
      "up_id": 123456789,
      "up_name": "科技观察家",
      "total_danmaku": 85600,
      "positive_ratio": 0.7824,
      "neutral_ratio": 0.1304,
      "negative_ratio": 0.0872,
      "sentiment_index": 78.50,
      "dpm_daily_avg": 1250.50,
      "dpm_peak": 8500,
      "trend_7d": 5.20,
      "trend_30d": -2.10
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 30, "total_pages": 2 }
  }
}
```

**前端用法：** 管理后台"视频舆情详情"页 → 30 天情感走势折线图，红绿标注涨跌

### 6.2 UP主健康度

```
GET /api/v1/opinion/offline/up-health
权限: report:view_own / report:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `up_id` | 否 | UP主ID |
| `health_level` | 否 | HEALTHY / NORMAL / RISK / CRITICAL |
| `date_from` | 否 | 起始日期 |
| `date_to` | 否 | 截止日期 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "stat_date": "2026-05-31",
      "up_id": 123456789,
      "up_name": "科技观察家",
      "total_videos": 12,
      "total_danmaku": 256000,
      "avg_satisfaction": 78.50,
      "positive_ratio": 0.7824,
      "negative_ratio": 0.0872,
      "aggressive_ratio": 0.0120,
      "dpm_daily_avg": 1250.50,
      "health_score": 82.30,
      "health_level": "HEALTHY",
      "satisfaction_7d": 76.80,
      "satisfaction_30d": 74.20,
      "trend_7d_pct": 2.21,
      "trend_30d_pct": 5.51,
      "churn_risk_flag": 0
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 7, "total_pages": 1 }
  }
}
```

**前端用法：** 管理后台"UP主健康度详情"页 → 7/30天趋势，`health_level` 决定卡片颜色

### 6.3 词云

```
GET /api/v1/opinion/offline/wordcloud
权限: report:view_own / report:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `target_type` | 否 | VIDEO / PARTITION / GLOBAL |
| `target_id` | 否 | video_id 或 partition_name |
| `stat_date` | 否 | 日期，默认昨天 |
| `limit` | 否 | 返回条数，默认50，上限100 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "words": [{
      "keyword": "退钱",
      "frequency": 156,
      "tfidf_score": 0.8521,
      "sentiment_label": "NEGATIVE",
      "first_appear_hour": 8,
      "peak_hour": 20
    }]
  }
}
```

**前端用法：** 管理后台词云图 → `keyword` + `tfidf_score` 决定字体大小

### 6.4 弹幕评论联动

```
GET /api/v1/opinion/offline/engagement-link
权限: report:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_id` | 否 | 视频ID |
| `engagement_anomaly` | 否 | 异常标记 0/1 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "video_id": "BV1xx411c7mD",
      "video_title": "某视频",
      "danmaku_count": 8500,
      "positive_ratio": 0.8200,
      "like_count": 12000,
      "coin_count": 3500,
      "like_per_danmaku": 1.4118,
      "coin_per_danmaku": 0.4118,
      "engagement_anomaly": 0,
      "anomaly_reason": null
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 50, "total_pages": 3 }
  }
}
```

### 6.5 流失风险预警

```
GET /api/v1/opinion/offline/churn-risk
权限: report:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `risk_level` | 否 | CRITICAL / HIGH / MEDIUM / LOW / NONE |
| `up_id` | 否 | UP主ID |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "up_id": 123456789,
      "up_name": "某UP主",
      "current_health": 45.20,
      "health_7d_ago": 78.50,
      "health_drop_pct": 42.42,
      "current_dpm_avg": 320.50,
      "dpm_7d_ago": 1250.00,
      "dpm_drop_pct": 74.36,
      "risk_level": "CRITICAL",
      "risk_factors": "[\"健康度7日暴跌42%\",\"DPM下降74%\"]",
      "recommended_action": "建议立即联系UP主了解情况，排查是否为内容争议导致"
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 5, "total_pages": 1 }
  }
}
```

**前端用法：** 管理后台红色预警列表，CRITICAL/HIGH 条目高亮闪烁

### 6.6 分区排行榜

```
GET /api/v1/opinion/offline/partition-ranking
权限: report:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `video_partition` | 否 | 分区名筛选 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "video_partition": "科技区",
      "active_video_count": 1250,
      "total_danmaku": 5200000,
      "avg_dpm": 850.50,
      "positive_ratio": 0.7200,
      "negative_ratio": 0.1200,
      "health_score": 85.60,
      "health_rank": 1,
      "quality_score": 78.50,
      "dpm_growth_pct": 15.20,
      "top_keywords": "[\"AI\",\"芯片\",\"大模型\"]",
      "health_trend": "RISING"
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 12, "total_pages": 1 }
  }
}
```

**前端用法：** 大屏左侧分区排行柱状图 → `health_score` + `health_trend`

### 6.7 用户画像

```
GET /api/v1/opinion/offline/user-profile
权限: report:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `sender_uid_hash` | 否 | 用户UID哈希 |
| `user_tag` | 否 | PASSIVE_VIEWER / ACTIVE_FAN / CRITIC / TROLL / UNKNOWN |

**响应：**
```json
{
  "code": 200,
  "data": {
    "items": [{
      "sender_uid_hash": "a1b2c3d4e5f6a7b8",
      "total_danmaku": 156,
      "active_videos": 23,
      "active_partitions": "{\"科技区\":80,\"游戏区\":45,\"生活区\":31}",
      "sentiment_preference": "POSITIVE_BIAS",
      "positive_ratio": 0.7200,
      "negative_ratio": 0.0800,
      "aggressive_ratio": 0.0100,
      "peak_active_hour": 21,
      "avg_danmaku_length": 12.50,
      "user_tag": "ACTIVE_FAN",
      "is_suspected_water_army": 0
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 1, "total_pages": 1 }
  }
}
```

---

## 7. 推荐接口

> 数据源：模块4.2 ALS协同过滤 + 混合推荐结果

### 7.1 混合推荐

```
GET /api/v1/opinion/recommend/videos
权限: recommend:view_own / recommend:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `up_id` | 否 | UP主ID |
| `rec_date` | 否 | 推荐日期，默认昨天 |

**响应：**
```json
{
  "code": 200,
  "data": {
    "recommendations": [{
      "rec_rank": 1,
      "video_id": "BV2yy522d8nE",
      "video_title": "推荐视频标题",
      "video_partition": "游戏区",
      "rec_score": 0.8750,
      "als_similarity": 0.920000,
      "dpm_boost": 0.7500,
      "partition_relevance": 0.5000,
      "risk_warning": null
    }],
    "pagination": { "page": 1, "page_size": 20, "total": 20, "total_pages": 1 }
  }
}
```

### 7.2 相似舆情推荐

```
GET /api/v1/opinion/recommend/similar-opinion
权限: recommend:view_own / recommend:view_all
```

| 参数 | 必填 | 说明 |
|---|---|---|
| `seed_video_id` | **是** | 源视频ID |
| `rec_type` | 否 | ALS_COLLABORATIVE / SENTIMENT_SIMILAR，默认 ALS |

**响应：**
```json
{
  "code": 200,
  "data": {
    "recommendations": [{
      "rec_video_id": "BV3zz633e9oF",
      "rec_video_title": "舆情走势相似的视频",
      "rec_video_partition": "科技区",
      "rec_up_name": "某UP主",
      "similarity_score": 0.934200,
      "sentiment_correlation": 0.8721,
      "rec_rank": 1,
      "rec_reason": "30天情感走势余弦相似度93.42%"
    }],
    "pagination": { "page": 1, "page_size": 10, "total": 10, "total_pages": 1 }
  }
}
```

**前端用法：** 视频详情页底部"相关推荐"列表

---

## 8. 管理接口

> 数据源：模块4.3自管理的 `bilibili_mgmt` 库 RBAC 表

### 8.1 GET /api/v1/admin/users — 用户列表

**权限：** `user:read`

### 8.2 POST /api/v1/admin/users — 创建用户

**权限：** `user:create`

**请求体：**
```json
{ "username": "up_zhangsan", "password": "123456", "role": "UP", "up_id": 123456789 }
```

### 8.3 PUT /api/v1/admin/users/{user_id}/status — 启用/禁用用户

**权限：** `user:update`

### 8.4 DELETE /api/v1/admin/users/{user_id} — 删除用户

**权限：** `user:delete`（不能删除自己）

### 8.5 GET /api/v1/admin/roles — 角色列表

**权限：** `role:read`

### 8.6 GET /api/v1/admin/audit-logs — 审计日志

**权限：** `audit:read`

---

## 9. WebSocket 报警推送

### 9.1 连接方式

```javascript
// 前端 SocketIO 连接
const socket = io('ws://{host}:5000/ws/opinion', {
  transports: ['websocket'],
  auth: { token: 'Bearer <access_token>' }
});
```

### 9.2 客户端 → 服务端事件

| 事件 | Payload | 说明 |
|---|---|---|
| `subscribe` | `{"channel": "alarm_global"}` | 订阅全局报警 |
| `subscribe` | `{"channel": "alarm_video", "video_id": "BVxx"}` | 订阅指定视频报警 |
| `subscribe` | `{"channel": "alarm_up", "up_id": 123}` | 订阅指定UP主报警 |
| `unsubscribe` | `{"channel": "alarm_global"}` | 取消订阅 |

### 9.3 服务端 → 客户端事件

| 事件 | Payload | 触发条件 |
|---|---|---|
| `connected` | `{"type": "CONNECTED", "client_id": "..."}` | 连接建立 |
| `subscribed` | `{"type": "SUBSCRIBED", "channel": "alarm_global"}` | 订阅确认 |
| `alarm` | 完整 Alarm JSON 对象 | 新报警产生 |
| `heartbeat` | `{"type": "PONG", "server_time": "..."}` | 心跳响应 |

### 9.4 报警消息格式

```json
{
  "alarm_id": "alarm_20260601_173000_001",
  "alarm_type": "SENTIMENT_CRASH",
  "video_id": "BV1xx411c7mD",
  "video_title": "【争议】某品牌产品实测翻车",
  "video_partition": "科技区",
  "up_id": 987654321,
  "up_name": "数码测评师",
  "severity": "CRITICAL",
  "alarm_time": "2026-06-01T17:30:00.000Z",
  "trigger_condition": "negative_ratio > 0.6 within 10s window",
  "trigger_value": {
    "negative_ratio": 0.73,
    "positive_ratio": 0.12,
    "dpm": 8500,
    "baseline_dpm": 1200
  },
  "sample_danmaku": ["退钱！", "这也太坑了！！", "取关"],
  "top_keywords": ["退钱", "取关", "太坑"],
  "estimated_affected_viewers": 25000
}
```

### 9.5 前端处理建议

```
收到 alarm 事件
  ├── severity == 'CRITICAL'
  │     → 红色闪烁弹窗 (右上角固定) + 浏览器 Notification + 声音
  ├── severity == 'HIGH'
  │     → 橙色弹窗 + 声音
  ├── severity == 'MEDIUM'
  │     → 黄色通知条
  └── severity == 'LOW'
        → 蓝色信息条
```

---

## 10. 权限体系

### 10.1 四种角色

| 角色 | 权限范围 | 数据隔离 |
|---|---|---|
| 👑 ADMIN | 全局管理 | 无限制 |
| 🛡️ AUDITOR | 全平台查看 | 无限制 |
| 👤 UP | 仅自有视频 | 自动注入 `AND up_id = ?` |
| 📊 OPERATOR | 旗下UP主 | 无限制 |

### 10.2 权限码列表

| 权限码 | 说明 | 所属角色 |
|---|---|---|
| `user:manage` | 用户管理 CRUD | ADMIN |
| `sentiment:view_own` | 查看自有情感数据 | UP |
| `sentiment:view_all` | 查看全平台情感数据 | ADMIN, AUDITOR, OPERATOR |
| `video:view_own` | 查看自有视频数据 | UP |
| `video:view_all` | 查看全平台视频数据 | ADMIN, AUDITOR, OPERATOR |
| `alarm:receive_own` | 接收自有报警 | UP |
| `alarm:receive_all` | 接收全平台报警 | ADMIN, AUDITOR, OPERATOR |
| `report:view_own` | 查看自有报表 | UP |
| `report:view_all` | 查看全平台报表 | ADMIN, AUDITOR, OPERATOR |
| `recommend:view_own` | 查看自有推荐 | UP |
| `recommend:view_all` | 查看全平台推荐 | ADMIN, AUDITOR, OPERATOR |
| `audit:read` | 查看审计日志 | ADMIN |
| `system:config` | 系统配置 | ADMIN |

---

## 11. 前端页面 → API 映射速查

### 11.1 舆情监控大屏

| 大屏区域 | 图表 | API | 刷新 |
|---|---|---|---|
| 实时 DPM 趋势 | 折线图 | `GET /realtime/dpm` | 2s |
| 情感分布 | 环形图 | `GET /realtime/sentiment` | 5s |
| 热点视频 Top10 | 排行榜 | `GET /realtime/hot-videos` | 30s |
| 高频词云 | 词云 | `GET /realtime/hotwords` | 2s |
| 报警弹窗 | Notification | WebSocket `alarm` | 实时 |
| 分区排行 | 柱状图 | `GET /offline/partition-ranking` | 页面加载 |

### 11.2 管理后台

| 页面 | API |
|---|---|
| 登录 | `POST /auth/login` |
| 视频舆情详情 | `/realtime/sentiment` + `/realtime/dpm` + `/offline/trend` + `/recommend/similar-opinion` |
| 离线报表中心 | `/offline/up-health` + `/offline/wordcloud` + `/offline/engagement-link` |
| 流失预警 | `/offline/churn-risk` |
| 用户画像 | `/offline/user-profile` |
| 推荐管理 | `/recommend/videos` |
| 用户管理 | `/admin/users` CRUD |
| 审计日志 | `/admin/audit-logs` |

---

## 12. 前端开发建议

| 关注点 | 建议 |
|---|---|
| Token 管理 | localStorage 存储，axios 拦截器自动附加 `Authorization` 头，401 时自动调 `/auth/refresh` |
| 大屏轮询 | `setInterval` 轮询，页面切出时 `clearInterval`。5分钟后降频至 5s |
| WebSocket 重连 | 断线指数退避重连 (1s→2s→4s→8s→最大30s)，重连后重新订阅 |
| 图表性能 | ECharts Canvas 渲染，`notMerge: true` 避免累积 |
| 权限路由 | Vue Router `beforeEach` 检查角色，无权限页面隐藏入口 |
| 时区 | 所有时间字段 UTC ISO 8601，`dayjs.utc()` 转本地 |
| 分页 | 列表页统一用 `pagination` 对象渲染分页组件 |

---

## 13. 附录：API端点总表

| # | 方法 | 路径 | 权限 | 分类 |
|---|---|---|---|---|
| 1 | POST | `/api/v1/auth/login` | 无 | 认证 |
| 2 | POST | `/api/v1/auth/refresh` | 无 | 认证 |
| 3 | GET | `/api/v1/auth/me` | JWT | 认证 |
| 4 | GET | `/api/v1/opinion/realtime/sentiment` | view_own/all | 实时 |
| 5 | GET | `/api/v1/opinion/realtime/dpm` | view_own/all | 实时 |
| 6 | GET | `/api/v1/opinion/realtime/hot-videos` | view_all | 实时 |
| 7 | GET | `/api/v1/opinion/realtime/hotwords` | view_own/all | 实时 |
| 8 | GET | `/api/v1/opinion/realtime/alarms` | receive_own/all | 实时 |
| 9 | GET | `/api/v1/opinion/realtime/up-index` | view_own/all | 实时 |
| 10 | GET | `/api/v1/opinion/realtime/water-army` | view_all | 实时 |
| 11 | GET | `/api/v1/opinion/offline/trend` | report_own/all | 离线 |
| 12 | GET | `/api/v1/opinion/offline/up-health` | report_own/all | 离线 |
| 13 | GET | `/api/v1/opinion/offline/wordcloud` | report_own/all | 离线 |
| 14 | GET | `/api/v1/opinion/offline/engagement-link` | report_all | 离线 |
| 15 | GET | `/api/v1/opinion/offline/churn-risk` | report_all | 离线 |
| 16 | GET | `/api/v1/opinion/offline/partition-ranking` | report_all | 离线 |
| 17 | GET | `/api/v1/opinion/offline/user-profile` | report_all | 离线 |
| 18 | GET | `/api/v1/opinion/recommend/videos` | recommend_own/all | 推荐 |
| 19 | GET | `/api/v1/opinion/recommend/similar-opinion` | recommend_own/all | 推荐 |
| 20 | GET | `/api/v1/admin/users` | user:manage | 管理 |
| 21 | POST | `/api/v1/admin/users` | user:manage | 管理 |
| 22 | PUT | `/api/v1/admin/users/:id/status` | user:manage | 管理 |
| 23 | DELETE | `/api/v1/admin/users/:id` | user:manage | 管理 |
| 24 | GET | `/api/v1/admin/roles` | role:read | 管理 |
| 25 | GET | `/api/v1/admin/audit-logs` | audit:read | 管理 |

---

**文档结束**
