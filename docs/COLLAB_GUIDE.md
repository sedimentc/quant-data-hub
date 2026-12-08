# Quant Data Hub 协作说明（数据湖 · 跨所雷达 · 妖币 OI 监控）

> **更新日期**：2026-12-08  
> **脱敏说明**：本文已隐藏全部密钥、服务器 IP、SSH 账号与 Webhook，可直接发给同事或粘贴给任意 AI（Claude / Codex / Antigravity / Cursor）用于理解与修改本项目。

---

## 第一部分：给人看（3 分钟快速上手）

### 1. 这套系统是干什么的？
这是一套**多资产投研数据底座 + 加密货币实时异动监控系统**，前端统一在一个导航栏里，分成三大板块：

| 板块 | 页面入口 | 一句话定位 | 数据来源 |
| :--- | :--- | :--- | :--- |
| **🔥 妖币 OI 异常监控** | `/oi-monitor/` | 盯「高控盘 / 逼空 / 异常加仓」山寨币与股票代币：实时聚合 11 家交易所**单边 OI**、OI/流通量占比、跨所价差与资金费率、1500 根可翻页 K 线+OI 副图、6 所+Binance Alpha 充提开关巡检、链上 DEX/Web3 持币集中度与飞书告警。 | ECS 实时拉取 11 家交易所 + 本地 1m/5m OI Parquet |
| **📡 跨所价差雷达** | `/oi-monitor/radar` | 盯跨所套利与稳定币脱锚：表一看 12–17 渠道**真可吃单价差（Bid1–Ask1）与扣费净利**，表二看各所独立成交/OI，表三看观察池深度档案（融合历史 ATH、52W 分位、10.11 暴跌回撤、大户多空比），支持飞书四档净利预警。 | 表一/二实时拉取；表三历史指标从 NAS 同步 |
| **🗄️ 数据湖总控台** | `/oi-monitor/console` | 查看全资产历史数据湖（加密 17 所 1d/1m/L2、国内期货 100 品种+中证 1000 500ms Tick/MO 期权、A/港/美股日K分K与 PIT 财报）的落盘体量（热湖 ~155GB、冷湖 ~146GB）和后台补齐进度；配套 `/docs` 统一 `/v1` REST API（支持 JSON / CSV / Parquet 流直读）。 | 本地 NAS（ECS 侧 30 秒缓存同步真实状态） |

### 2. 两台机器怎么分工？
理解下面这张图，就不会改错地方：

```text
[办公室 / 本地 NAS + Mac Mini（重型数据底座）]
  ├── 4TB NVMe 热盘 + 8TB HDD 冷盘（~300GB 全市场历史 Parquet）
  ├── 5 个常驻 Docker 容器：历史回补、每日增量、中证1000实盘、统一 /v1 API
  └── 通过 Tailscale 内网免密访问，并通过公网加密隧道提供只读上游接口
            ▲
            │ (ECS 服务端带 Key 拉取 /v1/status 与 /v1/live/dossier，30秒缓存 + 路径脱敏)
            ▼
[公网 ECS 轻量云主机（对外展示与 7×24 实时监控）]
  ├── 单进程 FastAPI（内存硬限 550MB）+ Nginx 反代挂在 /oi-monitor/ 子路径
  ├── 独立跑 11–17 所实时行情、OI 5m/1m 录制、3 分钟充提巡检与飞书告警
  └── 权限模型：所有看盘页与 GET 只读公开；修改观察池/高频池/备注/飞书等 POST 写操作需右上角「🔑 运营解锁」（浏览器填一次 Key 记住，OI 页与雷达页互通）
```

> **重要提醒**：如果公网总控台顶部出现「**NAS 离线**」横幅，说明家里/办公室 NAS 暂时断网，ECS 会隐藏空表而不是显示假 0%；OI 监控和跨所雷达表一/二依然 7×24 正常运行。

### 3. 同事参与修改的推荐方式
1. **想改前端展示 / 交互 / 排版**：直接改单文件 HTML（无需打包构建，改完刷新即生效）：
   - 妖币 OI 看板：`src/quant_hub/api/oi_monitor_board.html`
   - 跨所价差雷达：`src/quant_hub/api/radar_board.html`
   - 数据湖总控台：内嵌在 `src/quant_hub/api/server.py` 的 `index_dashboard()`
2. **想改交易口径 / 合并规则 / 告警阈值**：
   - 行情抓取与跨所币名合并：`src/quant_hub/api/live_radar.py`
   - OI 聚合、K 线、充提巡检、链上持币：`src/quant_hub/api/oi_monitor.py`
   - 历史 OI 录制与变化率：`src/quant_hub/collectors/oi_anomaly_collector.py`
   - 飞书预警规则与卡片：`src/quant_hub/api/alert_engine.py`
3. **改完怎么上线**：
   - 仅改 `.html`：上传对应 HTML 文件到 ECS 即可立即生效（服务端每次请求动态读盘，无需重启）。
   - 改了 `.py`：先本地跑通编译与接口测试，确认后再同步到 ECS 并重启 `oi-monitor.service`（涉及 NAS 历史采集器改动时再同步 NAS 容器）。

---

## 第二部分：给 AI 看（Agent 协作与开发规范）

> 可直接将本节（或整篇文档）作为上下文交给 AI 助手。

### 1. 工程结构与核心文件地图
工程根目录：`quant-data-hub/`（Python 3.12 + FastAPI + DuckDB + Polars + PyArrow + 原生 HTML/JS，无前端构建链）。

| 文件路径 | 规模 | 职责边界 |
| :--- | :---: | :--- |
| `src/quant_hub/api/server.py` | ~5,030 行 | FastAPI 入口、公网鉴权中间件 `_api_key_guard`、独立模式白名单 `_OI_STANDALONE_ALLOWED_PATHS`、ECS→NAS 30s 缓存代理（`/v1/status`、`/v1/live/dossier`）、全部 `/v1/*` 路由、数据湖总控台 HTML |
| `src/quant_hub/api/oi_monitor.py` | ~5,150 行 | OI 看板核心业务：总览/详情聚合、1500 根 K 线与 `before` 翻页、6 所+Binance Alpha 充提 3 分钟巡检、DEX/Web3/TonAPI 链上持币、流通量核对 |
| `src/quant_hub/api/live_radar.py` | ~3,800 行 | 11–17 家交易所永续+现货并发拉取、跨所别名自动合并（含 TradFi 股票代币归一化与价格聚类防误并）、冷启动单飞锁、观察池与深度档案 |
| `src/quant_hub/collectors/oi_anomaly_collector.py` | ~2,250 行 | 1m 高频录制池 / 5m 全市场快照 / 4h 原生历史回补落盘 Parquet，以及 15m/1h/4h OI 变化率计算 |
| `src/quant_hub/api/alert_engine.py` | ~1,240 行 | 跨所四档净利预警 + OI 异动告警规则、去重冷却与飞书卡片发送 |
| `src/quant_hub/api/oi_monitor_board.html` | ~3,890 行 | 妖币 OI 看板前端（原生 JS + 内置 `assets/lightweight-charts.standalone.production.js`） |
| `src/quant_hub/api/radar_board.html` | ~1,950 行 | 跨所价差雷达前端（三表 Tab 切换、稳定币锚定条、运营 Key 解锁弹窗） |
| `src/quant_hub/config.py` / `schemas.py` / `storage.py` | ~485 行 | 路径配置、10 张核心 Parquet Schema、原子写盘（`.tmp.<pid>` + `os.replace`） |
| `src/quant_hub/collectors/*.py` & `jobs/daily_sync.py` | 后台任务 | NAS 侧加密/股票/期货/中证 1000 历史回补与每日自动增量压实 |

> **上下文卫生**：`server.py`、`oi_monitor.py`、`live_radar.py`、`oi_monitor_board.html` 均为数千行大文件，**禁止整篇盲读**；请先按符号/正则定位行号，再分段读取 `<=200` 行。

### 2. 硬性架构与安全约束（修改前必读）
1. **ECS 550MB 内存红线**：
   - 线上 `oi-monitor.service` 运行在单 worker（`--workers 1`）+ systemd `MemoryMax=550M` 环境中。
   - 新增任何缓存必须设**条数上限 / TTL**；避免在请求路径全量加载多天 Parquet；网络拉取必须加超时与单飞锁/失败冷却。
2. **ECS 子路径与独立模式鉴权（`OI_STANDALONE_BOARD=1`）**：
   - 线上通过 Nginx 挂在 `/oi-monitor/` 子路径，前端所有导航与请求必须基于 `API_BASE = location.pathname.startsWith('/oi-monitor/') ? '/oi-monitor' : ''`，禁止写死根路径 `/v1/...`。
   - `_api_key_guard` 对 `_OI_STANDALONE_ALLOWED_PATHS` **仅放行 `GET/HEAD`**；所有 `POST` 写接口与 `/v1/oi/auth-check`、`/v1/auth/info`、`/v1/bars`、`/v1/catalog` 等私密/重查询接口对外必须保持 `X-API-Key` / `Authorization: Bearer` 鉴权（禁止恢复 `?api_key=` URL 参数鉴权）。
   - 前端写操作统一从 `localStorage.getItem('quant_api_key')` 读取 Key 放入 `X-API-Key` 请求头；遇 `401` 应回滚乐观 UI 并弹出解锁对话框。
3. **ECS → NAS 上游代理规范**：
   - 依赖环境变量 `NAS_UPSTREAM_URL`、`NAS_UPSTREAM_API_KEY`（存放于服务端受控 env 文件，权限 `0640`，**严禁硬编码或打印到日志/返回值**）。
   - 返回给公网前必须脱敏路径（如 `hot_root="nas-hot"`、`cold_root="nas-cold"`），失败必须走冷却（15s）并在前端显式标离线，不得回退展示本机空盘假 `0%`。
4. **NAS 节点约束**：
   - NAS 仅 8GB RAM，严禁在 NAS 上跑高并发全表回测（重计算在 64GB Mac Mini 执行）。
   - 严禁修改 Mac Mini 上非本项目的端口映射（如 `:443` / `:8443`）。

### 3. 核心业务与数据口径红线（防回退）
- **统一单边 OI 口径**：全市场统一按单边 OI 计算（Bybit 优先取原生 `singleOpenInterest`，回退 `openInterest * 0.5`；Gate 统一单边换算），修改采集或回补逻辑时禁止混入双边 OI。
- **跨所合并与同名防碰撞**：别名归一化必须保留价格聚类/价差阈值保护，防止同名不同资产（如不同平台的 `AI`）被误合并。
- **诚实呈现缺失值**：
  - 某交易所无资金费率或盘口为空/陈旧时返回 `null` 而非假 `0`；前端渲染所有数值前必须用 `Number.isFinite(...)` 防护，避免 `null.toFixed()` 崩溃。
  - 无历史数据湖记录时 `ath_price` / `ath_drawdown_pct` 必须为 `null`，严禁把当前价误标为 ATH（`0.0%`）。
- **Binance Alpha 充提隔离**：已上币安现货的币种不得被旧 Alpha 通道污染；充提状态变更为后台每 3 分钟巡检落盘，区分「首次观测基线」与「真实开关切换」。
- **时间与存储规范**：分钟级及以下统一 `ts_utc_ms: int64`（UTC 毫秒），日线统一 `trade_date`；所有 Parquet/JSON 状态文件落盘必须先写临时文件再 `os.replace` 原子替换；前端所有动态字符串插入 HTML 前必须做 XSS 转义。

### 4. 标准改动与验收清单（给 AI 执行）
1. **静态检查**：
   - Python：`python -m py_compile <modified_py>`
   - 前端内联 JS：提取 `<script>` 块运行 `node --check`
2. **本地隔离验证（不依赖外网直接改生产）**：
   - 用 FastAPI `TestClient` 设 `OI_STANDALONE_BOARD=1` + `QUANT_API_KEY` + 模拟外网头 `X-Forwarded-For: 203.0.113.10`，验证只读白名单 `200`、全部 `POST` 与私密接口 `401/403`、脱敏字段无泄露。
   - 若改了前端：用 Playwright 真浏览器验证 **桌面端（1280px）与移动端（390px）** `0` JS/控制台报错、`0px` 横向溢出、关键交互可用。
3. **上线与审批红线**：
   - **严禁**未经人工确认直接重启线上服务（`systemctl restart oi-monitor.service`）、修改生产环境变量或执行破坏性命令。
   - 获批发布后，需实测公网接口返回码、服务内存（确保远低于 550MB 且 `NRestarts=0`）与真机页面渲染，区分「改了源码」「单测通过」「线上实测跑通」如实汇报。
