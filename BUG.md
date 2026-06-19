# BUG.md — 推荐视频 & UP流失风险 问题分析报告

> **分析日期**: 2026-06-19
> **来源**: 前端三个展示模块数据为空排查

---

## Bug #13: 推荐视频前端不显示

### 现象

前端「推荐视频」页面显示“等待推荐数据...”，API 返回 `total: 0`。

### 根因（三层）

| 层 | 问题 | 详情 |
|---|---|---|
| ① SQL 日期过滤 | `opinion_service.py:1222` 默认 `DATE_SUB(CURDATE(), INTERVAL 1 DAY)` | 查 2026-06-18，但表中数据最新为 2026-06-17，0 命中 |
| ② 前端 baseURL | `axios.js` 使用相对路径 `/api/v1` | 启动器用 `python -m http.server 4173` 无代理，请求发到 4173 而非 Flask 5000，404 |
| ③ DECIMAL 类型 | PyMySQL 将 DECIMAL 列以字符串返回（`356.0000`） | 前端构建 minify 优化掉 `Number()` → `str.toFixed()` 报 `TypeError` |

### 修复

| 层 | 文件 | 改动 |
|---|---|---|
| ① | `backend/services/opinion_service.py` | `CURDATE()-1` → `(SELECT MAX(rec_date) FROM hybrid_opinion_recommend)` |
| ② | `frontend/src/utils/axios.js` | `baseURL: '/api/v1'` → `baseURL: 'http://localhost:5000/api/v1'` |
| ③ | `backend/services/opinion_service.py` | 返回前将 `rec_score/als_similarity/dpm_boost/partition_relevance` 转 `float` |
| ③ | `frontend/src/views/opinion/RecommendList.vue` | `Number()` → `parseFloat()` 防止构建优化丢失 |

### 状态

✅ 已修复，API 返回 28 条，前端正常渲染。

---

## Bug #14: 推荐视频 `.toFixed is not a function`

### 现象

浏览器控制台报错：`TypeError: (t.dpm_boost || 0).toFixed is not a function`

### 根因

PyMySQL 对 MySQL DECIMAL 类型默认返回 `str`，经 Flask jsonify 保留为字符串传到前端。Rollup/Vite 构建 minify 阶段将 `Number(v.dpm_boost || 0).toFixed(1)` 优化为 `(v.dpm_boost || 0).toFixed(1)`，字符串无 `.toFixed()` 方法。

### 修复

- 后端 `opinion_service.py`：查询返回前 4 个 DECIMAL 列显式转 `float`
- 前端 `RecommendList.vue`：`Number()` → `parseFloat()`（minifier 不会优化掉）

### 状态

✅ 已修复。

---

## Bug #12: UP 流失风险数据为空

### 现象

前端「UP 流失风险」模块显示“暂无风险数据”，`up_churn_risk` 表 0 行。

### 数据链路

    Spark ChurnRiskTask
      ├─ 读 up_health_daily(T-1) ─┐
      ├─ 读 up_health_daily(T-7) ─┤ LEFT JOIN → 计算 health_drop_pct
      └─ .filter(risk_level != NONE) → 写入 up_churn_risk

    Flask query_churn_risk() → 查 up_churn_risk → API → 前端

### 根因

| 环节 | 状态 | 说明 |
|---|---|---|
| `up_health_daily` | 28 行，仅 `2026-06-19`（1天） | Spark Streaming 产出，只有当天数据 |
| `up_churn_risk` | **0 行** | T-7 数据不存在 → `health_7d_ago` 全 null → `health_drop_pct = 0` → `risk_level = NONE` → 全部被 `.filter()` 过滤 |

**核心矛盾**：ChurnRiskTask 设计为“7日环比流失预测”，需要至少 7 天历史数据；但 Spark Streaming 刚运行不久，`up_health_daily` 只有 1 天数据。

### 改造方案（已实施 ✅ 2026-06-19）

将”7日环比流失预测”改为”本次抓取即时健康评估”：

| | 原设计 | 改造后 |
|---|---|---|
| 数据需求 | `up_health_daily` × 7天 | `up_health_daily` × 1天 |
| 判定逻辑 | `health_drop_pct` 环比降幅 | `health_score` + `negative_ratio` 绝对值 |
| Spark 改动 | — | ChurnRiskTask.scala 去掉 LEFT JOIN，单表即时分级 |
| 表 DDL | — | 不改，`health_7d_ago` 等列置 null |
| 后端 API | — | 默认日期改用 `MAX(stat_date)` |
| 前端 | — | 进度条数据源换 `current_health` |
| 文档 | — | 离线任务 #5 语义从“流失预测”改为“健康预警” |

### 状态

✅ 已修复 (2026-06-19)。

**实施内容**:
| 层 | 文件 | 改动 |
|---|---|---|
| Spark | `ChurnRiskTask.scala` | 去掉 LEFT JOIN T-7，改用 `health_score` 绝对值分级 (CRITICAL<30, HIGH<50, MEDIUM<65, LOW<75) |
| 后端 | `opinion_service.py` | 默认日期改为 `MAX(stat_date)`，默认排序改为 `current_health ASC`，新增 `current_health` 到排序白名单 |
| 后端 | `blueprints/offline.py` | sort_by 默认值 `health_drop_pct`→`current_health`，sort_order `desc`→`asc` |
| 前端 | `OfflineReport.vue` | 进度条数据源 `health_drop_pct`→`100 - current_health`，颜色函数改为基于 health_score |
| 前端 | `Dashboard.vue` | 同上，标题"UP流失风险"→"UP健康预警" |

---

## 汇总

| Bug # | 模块 | 问题 | 状态 |
|---|---|---|---|
| 12 | UP 流失风险 | 7 日环比依赖历史数据，表为空 | ✅ 已修复 (改为即时健康评估) |
| 13 | 推荐视频 | 三层阻断（日期/baseURL/DECIMAL类型） | ✅ 已修复 |
| 14 | 推荐视频 | `.toFixed is not a function` 前端报错 | ✅ 已修复 |