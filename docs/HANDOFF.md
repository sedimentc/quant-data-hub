# Quant Data Hub — 完整工程交接文档 (Project Handoff & Operations Guide)

- **交接基准时间**：`2026-12-03 15:38 CST`
- **本地开发工程路径**：`/Users/sediment/.gemini/antigravity/scratch/quant-data-hub`
- **NAS 线上部署路径**：`/volume2/docker/quant-data-hub`（挂载进各 Docker 容器 `/app/src`）
- **核心架构定位**：基于 **绿联 DXP4800 Plus NAS（4TB NVMe 热盘 + 8TB HDD 冷盘）+ 办公室 Mac Mini M4 Pro（64GB RAM 计算与双网网关）** 构建的多资产本地投研数据湖与实时行情平台，统一采用 **Apache Parquet (`ZSTD`) + DuckDB + Polars + FastAPI (`/v1`)**，向任何上层语言（Rust / Python / C++ / Go）提供零转换数据底座。

---

## 一、 当前完成度与运行实况总览（接手先看这张表）

> **铁律**：接手新窗口时请先请求 `http://100.108.78.8:8088/v1/status` 查看最新实时进度，切勿把已完成步骤重复重跑。

| 模块 / 阶段 | 当前状态 | 实测落盘规模与关键指标（截至 `2026-12-03 15:38`） |
| :--- | :---: | :--- |
| **1. 加密货币历史库 (`1d` + `1m` + 衍生品)** | ✅ **100% 完成** | • **币安**：`975` 永续 + `784` 现货全历史 `1d` & `1m`（含近 8 天增量封口，`44.93 GB`）+ 历年资金费率 & `5m` OI/多空比 (`9.53 GB`)；<br>• **二线与链上 16 所**：OKX(`807`)、Bybit(`1,012`)、Gate(`1,352`)、Bitget(`1,074`)、MEXC(`1,125`)、Coinbase+Deribit(`577`)、HL/dYdX/GMX/DEX(`856`) 全历史 `1d` & `1m` (`56.78 GB`)。 |
| **2. 极值行情微观取证专库 (`2025-10-11` 37h)** | ✅ **100% 完成** | 落盘于 8TB 冷盘（共 **`137.32 GB`**）：OKX 400档 L2 (`59.37 GB`) + Bybit 200档 L2 (`40.12 GB`) + Gate L2 (`29.62 GB`) + 币安 1,057 对全市场逐笔成交 (`7.82 GB`)。 |
| **3. 中证 1000 全系 (`IM` + `MO` + 现货/ETF)** | ✅ **100% 验收 + 实盘录制** | `IM` 全部 56 个合约日线、`1m`（含持仓量 `oi`）、**`1.00 亿笔` `500ms` Tick 快照** + `MO` 期权 3,454 合约日线 + `000852/512100/159845` 日K/分K（共 **`1.57 GB`**，零缺天校验通过）。`quant-csi1000` 容器盘中每 `3s` 刷实时 `1m`+基差、每 `10s` 落盘 Tick（`12-03` 单日自动录制 `145,071` 笔）。 |
| **4. 加密实时行情与跨所价差雷达** | ✅ **已上线运行** | • `/v1/bars` 已接通币安永续/现货实时 `1m..1d` REST 热尾无缝拼接；<br>• `/radar` 跨所价差面板已接通 13 渠道实时 Bid1/Ask1 盘口、稳定币脱锚监控与飞书四档净利提醒。 |
| **5. 双网统一 `/v1` API 网关** | ✅ **已上线运行** | • **Tailscale 内网（免密）**：`http://100.108.78.8:8088`<br>• **公网 HTTPS（API-Key 鉴权）**：`https://mac-mini-1.tail3e8fb9.ts.net:10000`（Tailscale Funnel 独立 `:10000` 端口）。 |
| **6. 全球股票 `1d` + PIT 财报 + 港股 `1m`** | ✅ **100% 完成** | A/港/美 `5.93万只`（含退市）22年不复权日K + 美股 `20,613` 家 SEC 财报 + A股 `5,925` 家三表分红 (`1.23 GB`)；**港股核心高流动性 `500` 只** 6年 `1m` 已 100% 完成 (`1.22 GB`)。 |
| **7. A股正常上市票 `1m` (`p4_cn_active_1m`)** | 🔄 **后台自动运行中** | `quant-phase1-runner` 严格按 `list_status='L'` 过滤出 **`5,582` 只在市票**（剔除退市，按成交额降序优先拉大票），已完成 **`1,545 / 5,582` (`27.7%`, `8.53 GB`)**，速率约 `90~100 只/小时`，预计约 40 小时自然收官。 |
| **8. 候补 #1：国内其余 99 个期货品种 `1d+1m`** | ⏳ **已编排自动接棒** | 代码已内置于 `phase1_and_queue_runner.py` (`p5_futures_all_1d_1m`)，等 `p4` 跑完 `100%` 后**零人工干预自动启动**（预估新增 `4.5~6.5 GB`）。 |
| **9. 已知待补项 / 下一阶段任务** | ⚠️ **需后续跟进** | ① **`eq_us` 美股 700 只 `1m`**：`p3_us_core_1m` 因 Yahoo Finance v8 无 Cookie/Crumb 在代理下返回空（当前落盘 `0` 文件），需补 Yahoo Crumb 握手或切换 Polygon/iTick 源重跑 `p3`；<br>② **候补 #2（商品期货全月 `500ms` Tick）**：待股票 `1m` 跑完后，按 **10 天低压风控模式**（每日限 `12~14 GB`、`1~2` 并发）启动；<br>③ **与朱老师敲定周五 GitHub 框架示例 + 四大品类实时流扩展**。 |

---

## 二、 物理节点、硬件配置与网络/凭证说明（脱敏）

### 1. 节点清单与硬件规格
1. **数据湖存储主节点 —— 绿联 DXP4800 Plus NAS**
   - **局域网 IP**：`192.168.110.79`（SSH 账号：`pfg`，密码与 sudo 凭据见团队密码库，**严禁写入代码或文档**）
   - **硬件配置**：`Intel Pentium Gold 8505`（5核6线程） / **`8 GB DDR5 RAM`**（常驻容器后余 `~2.9 GiB`，**严禁在 NAS 上直接跑高内存并发回测**） / 双 `2.5GbE` 网口（协商速率 `2,500 Mbps`）
   - **磁盘挂载**：
     - `/volume1`（容器内 `/data/hot`）：**宏碁掠夺者 `GM7 4TB` PCIe NVMe SSD**（已用 `753 GB`，其中量化库 `128 GB`，**剩余可用 `3.0 TB`**）
     - `/volume2`（容器内 `/data/cold`）：**西数红盘 `WD80EFPX 8TB` SATA CMR HDD**（已用 `142 GB`，**剩余可用 `7.1 TB`**；另有空盘位支持插 16TB/20TB 硬盘扩展）
2. **内网计算与双网网关节点 —— 办公室 `Mac Mini 1`（电脑3，`mac-mini-1`）**
   - **Tailscale 内网 IP**：`100.108.78.8`（SSH 账号：`liu3`）
   - **硬件配置**：**`Apple M4 Pro`（12核） + `64 GB` 统一内存**（内置 SSD 余 `35 GiB`；作为当前阶段主回测与实时计算节点，通过 `2.5GbE` 局域网直读 NAS）
   - **常驻转发与公网网关**：
     - 内网端口转发：`~/Library/LaunchAgents/com.quanthub.apiproxy.plist`（将 `0.0.0.0:8088` 转发至 `192.168.110.79:8088`）
     - 公网 HTTPS 隧道：Tailscale Funnel 监听 **`:10000`**（`https://mac-mini-1.tail3e8fb9.ts.net:10000` -> `http://192.168.110.79:8088`）。**注意：严禁触碰 `mac-mini-1` 上的 `:443` 与 `:8443` 端口，以免影响其他在跑业务！**

### 2. 密钥与环境变量存放位置（安全红线：切勿入库）
- NAS 容器环境变量文件：`/volume2/docker/quant-data-hub/.env`（含 `MIANA_API_TOKEN`、`TQ_USER`、`TQ_PASSWORD`、`QUANT_API_KEY` 等）
- 公网网关访问密钥文件：`/volume1/quant_hot/meta/api_access_key.txt`（在 Tailscale 内网可直接请求 `GET http://100.108.78.8:8088/v1/auth/info` 查看当前密钥与调用示例，公网请求访问该接口会自动拦截返回 `403`）。

---

## 三、 NAS 常驻 Docker 容器与运维手册

编排文件位于 `docker/docker-compose.nas.yml`（NAS 侧位于 `/volume2/docker/quant-data-hub/docker/docker-compose.nas.yml`）：

| 容器名 | 内存上限 | 入口模块 / 命令 | 核心职责与状态文件 |
| :--- | :---: | :--- | :--- |
| **`quant-api`** | `1536m` | `uvicorn quant_hub.api.server:app --port 8088` | 统一 `/v1` 数据网关、回补监控总控台 `/`、跨所实时价差雷达 `/radar` |
| **`quant-proxy`** | `256m` | `/proxy/mihomo -d /proxy` (`:7890`) | 容器内网合规代理专线池（锁定港/日/台节点，供海外加密交易所请求使用；国内 Miana/东财/天勤一律直连不走代理） |
| **`quant-csi1000`** | `1024m` | `python -m quant_hub.collectors.csi1000_backfill` | 盘中实时采集 `IM` 全活跃合约+主连+`000852`（天勤）及 `512100/159845`（东财），每 `3s` 刷实时 `1m` 与期现基差，每 `10s` 落盘 `500ms` Tick；状态见 `meta/csi1000_status.json` |
| **`quant-phase1-runner`** | `1024m` | `python -m quant_hub.collectors.phase1_and_queue_runner` | 串并联执行 `P1 币安1m补缺` -> `P2 港股500只1m` -> `P3 美股700只1m` -> `P4 A股正常在市5582只1m` -> `P5 国内其余99期货品种1d+1m`；状态见 `meta/phase1_queue_status.json` |
| **`quant-daily-scheduler`** | `512m` | `python -m quant_hub.jobs.daily_sync --daemon` | 每日 UTC `00:20` & `10:30` 自动压实缓冲碎片、同步汇率/财报/日K/币安近3日1m/中证1000增量，并执行 `SSD -> HDD` 跨盘 `rsync` 冷备 |

---

## 四、 数据湖目录结构、存储策略与 Schema 规范

### 1. 六条核心存储策略
1. **冷热双盘分层**：回测高频读取表放 `/volume1/quant_hot`（NVMe），超百 GB 原始深度包与每日灾备镜像放 `/volume2/quant_cold`（HDD）。
2. **列式压缩 + 仅存原子周期**：统一采用 **`Parquet + ZSTD (level=3)` + 字典编码 + RowGroup 统计索引**（`src/quant_hub/storage.py`）；分钟线仅存 `1m`，查询时由 DuckDB 动态聚合成 `5m/15m/30m/1h/4h`。
3. **自适应目录分片**：日K按单币或按市场年份存；`1m` 加密按 `币+年` 存、股票与期货按 `单标的/单合约` 存；Tick 老合约整包封存、活跃合约按 `symbol={SYM}/date={YYYY-MM-DD}.parquet` 存。
4. **流批一体（盘中热缓冲 + 凌晨压实）**：盘中实时流只写 `buffer/` 或 `futures_1m_live/`，`/v1/bars` 查询时在内存自动 `UNION ALL + QUALIFY ROW_NUMBER()` 去重合并历史主表与实时热尾。
5. **原始不复权底表 (`bfq`) + PIT 防未来函数**：K 线永存原始成交价，拆股分红存 `corporate_actions` / `adj_factors`，财报强制保留真实披露日 `ann_date`。
6. **临时文件原子替换**：所有写入先落 `.parquet.tmp.<pid>`，校验无误后 `os.replace` 原子覆盖，断电绝不产生坏文件。

### 2. 标准目录树速查
```text
/volume1/quant_hot/
├── buffer/
│   └── csi1000_live_quotes.json               # IM 全合约+000852+ETF 实时盘口与年化基差快照 (3s刷新)
├── meta/
│   ├── api_access_key.txt                     # 公网 API-Key (严禁入库)
│   ├── {cn,hk}_stock_basic.parquet            # 股票基础信息字典
│   └── {phase1_queue,csi1000,tier2_klines,...}_status.json
└── lake/clean/
    ├── bars_1d/                               # 全资产日K (asset=crypto / eq_cn / eq_hk / eq_us / futures_cn / index_cn / etf_cn)
    ├── bars_1m/                               # 全资产1m分K (asset=crypto / eq_cn / eq_hk / eq_us / index_cn / etf_cn)
    ├── futures_daily_ext/product={PROD}/      # 期货含结算价(settle)与持仓量(oi)扩展日线
    ├── futures_1m_oi/product={PROD}/          # 期货含每分钟持仓量(oi)历史1m表
    ├── futures_1m_live/{CODE}.parquet         # 期货盘中实时1m热表
    ├── futures_ticks/product={PROD}/          # 期货 500ms Tick 快照库 (历史整包 + 在市 symbol=*/date=*.parquet)
    ├── options_daily/product={PROD}/          # 期权日线库 (MO 2022..2026)
    ├── trades/ & book_depth_pct/              # 加密逐笔成交(带 aggressor_side) & 30s 盘口百分比深度
    ├── deriv_metrics/ & funding_rates/ & bvol_index/
    └── financials_pit/ & corporate_actions/ & adj_factors/ & fx_rates/

/volume2/quant_cold/
├── events/crash_20251011_36h/                 # 2025-10-11 暴跌37h全市场逐笔 + OKX/Bybit/Gate L2 专库 (137.3 GB)
└── backup_from_ssd/                           # 每日自动从固态盘同步过来的防丢备份
```

### 3. 全局 `SID` 编码与核心表头规范（见 `src/quant_hub/schemas.py`）
- **加密**：`CRYPTO:BINANCE:BTCUSDT-PERP`、`CRYPTO:BINANCE:ETHUSDT-SPOT`、`CRYPTO:OKX:SOLUSDT-PERP`
- **国内期货 / 期权 / 指数 / ETF**：`FUT:CFFEX:IM`（主连）、`FUT:CFFEX:IM2612`、`FUT:SHFE:RB2610`、`OPT:CFFEX:MO2612-C-6200`、`IDX:SSE:000852`、`ETF:SSE:512100`
- **全球股票**：`EQ:CN:600519.SH`、`EQ:HKEX:00700`、`EQ:US:NVDA`
- **统一时间戳**：所有分钟级及以下表统一为 `ts_utc_ms: int64`（UTC 毫秒），日频表统一为 `trade_date: date32`。

---

## 五、 统一 `/v1` API 接口速查与调用示例

- **回补监控大盘（浏览器直开）**：`http://100.108.78.8:8088/`
- **跨所实时行情与套利价差雷达（浏览器直开）**：`http://100.108.78.8:8088/radar`
- **Swagger 交互式接口文档**：`http://100.108.78.8:8088/docs`

| 接口路径 | 用途说明 | 典型示例参数 |
| :--- | :--- | :--- |
| `GET /v1/status` | 全局落盘体积、文件数与所有后台容器实时进度百分比 | — |
| `GET /v1/symbols` | 按关键词模糊检索全资产标准 `SID` | `?q=IM` / `?asset=eq_hk&q=00700` |
| `GET /v1/bars` | **全资产统一 K 线查询**（支持 `1s,5s,1m,5m,15m,30m,1h,4h,1d` 及 `format=json\|csv\|parquet`，自动拼接币安与中证1000盘中实时热尾） | `?sid=CRYPTO:BINANCE:BTCUSDT-PERP&interval=1m&start=2026-12-03T00:00:00Z&end=2026-12-03T08:00:00Z` |
| `GET /v1/live/csi1000` | 中证 1000 期现全家族（IM主连+在市4合约+000852+双ETF）3秒级实时报价与年化基差 | 别名 `/v1/futures/quotes` |
| `GET /v1/futures/ticks` | 期货历史+实盘 `500ms` Tick 高速查询（支持二进制 Parquet 流） | `?symbol=IM2612&start=2026-12-03T01:30:00Z&end=2026-12-03T02:00:00Z` |
| `GET /v1/ticks` | 统一逐笔成交 / L2 百分比深度 / `500ms` Tick 查询 | `?sid=FUT:CFFEX:IM2612&kind=tick_500ms&...` |
| `GET /v1/derivatives` | 加密衍生品历年资金费率、`5m` 持仓量多空比、`BVOL` 指数 | `?sid=CRYPTO:BINANCE:BTCUSDT-PERP&kind=metrics_5m&...` |
| `GET /v1/factors` | 股票 PIT 财报三表与估值因子查询 | `?sid=EQ:US:AAPL&start=2020-01-01&end=2026-12-01` |
| `GET /v1/live/radar` | 13 家交易所/DEX 实时买卖一档盘口、稳定币锚定与跨所可吃净价差 | 单币全维透视见 `/v1/live/dossier?syms=BTC,EVAA&focus=EVAA` |

**Python 零拷贝直读 Parquet 流示例（内网免密 / 公网加 `headers={"X-API-Key": "..."}`）**：
```python
import polars as pl

url = "http://100.108.78.8:8088/v1/bars?sid=EQ:HKEX:00700&interval=5m&start=2026-11-01&end=2026-12-03&format=parquet"
df = pl.read_parquet(url)
print(df.tail(5))
```

---

## 六、 源码核心模块地图 (`src/quant_hub/`)

- `config.py` & `schemas.py` & `storage.py`：路径环境配置、10 张核心 PyArrow 强类型表定义、原子 Parquet `ZSTD` 读写与跨盘备份工具。
- `api/server.py`：FastAPI `/v1` 全部路由、公网 API-Key 鉴权中间件、币安/中证1000盘中热尾内存拼接、监控大盘 HTML。
- `api/live_radar.py` & `api/alert_engine.py` & `api/radar_board.html`：13 渠道实时盘口并发采集、稳定币 USD 归一化偏离监控、飞书四档扣费净利告警引擎与 `/radar` 前端页面。
- `collectors/phase1_and_queue_runner.py`：当前主回补流水线（币安近8天1m补缺 + 港股500只1m + 美股700只1m + A股正常上市5,582只1m + 自动接棒国内99个期货品种1d/1m）。
- `collectors/csi1000_backfill.py` & `collectors/qpro_im_tick_puller.py`：中证 1000 历史回补、天勤+东财盘中实时 `1m/Tick/基差` 双源录制器、快期 QPro 历史 Tick 拉取与校验器。
- `collectors/crypto_kline_universe.py` & `tier2_multi_exchange_klines.py` & `tier1_*.py`：币安全量、二线/链上 16 所全量、SEC/A/港/美日线与 `10.11` 极值行情采集器。
- `jobs/daily_sync.py`：每日定时碎片压实、增量同步与 `SSD -> HDD` 灾备守护进程。

---

## 七、 已踩过的关键坑与运维红线（接手必读！）

1. **绿联 NAS 传大文件必用 `scp -O` + Footer 校验**：绿联系统默认 SFTP 子系统在 `expect` 短超时下曾截断 `40~70 MB` 大 Parquet 文件；向 NAS 传文件一律用 `scp -q -O`（传统 SCP 协议），传完必须核对 `stat -c %s` 字节数并运行 `pyarrow.parquet.read_metadata()` 校验尾部索引。
2. **macOS SSH 防 20 秒卡顿**：从开发机或 `mac-mini-1` SSH/SCP 连内网机器时，务必加上 `-o PreferredAuthentications=password -o PubkeyAuthentication=no`，连接耗时从 20s 降至 `0.8s`。
3. **天勤免费版权限边界与 `1m` 时间戳对齐**：
   - 天勤免费版不支持订阅 ETF（如 `SSE.512100` 会报错），`csi1000_backfill.py` 已将天勤严格限定在期货+`SSE.000852`，双 ETF 实时 `1m` 走东财 HTTP 直连，切勿把 ETF 加回天勤订阅列表；
   - 天勤原生 `1m` K 线时间戳是**分钟起始时刻 (`09:30:00`)**，而 Miana 历史库是**分钟结束时刻 (`09:31:00`)**，`csi1000_backfill.py` 已做 `+ 60_000 ms` 对齐，修改时严禁删掉该偏移。
4. **DuckDB `>=1.1` 连接状态锁**：在同一 `duckdb` 连接上调用 `con.register("_tmp", arrow_tbl)` 前，前序 `con.execute(...)` 必须用 `.fetchall()` 彻底读完结果集（不能只调 `.fetchone()`），否则会抛 `ResourceInUseException`。
5. **`BTCUSDT` 分区兼容**：`BTCUSDT` 早期全量 `1m` 存在 `bars_1m/asset=crypto/year=*/month=*/BTCUSDT_{spot,perp}.parquet`，其余币种存在 `exchange=binance/market=*/symbol=*/year=*.parquet`；查询与增量同步必须保留对 `BTCUSDT` 月度目录的兼容，防止遮蔽 2017~2025 历史。
6. **端口与内存红线**：严禁占用或改动 `mac-mini-1` 的 `:443` / `:8443`；严禁在 `8GB` 内存的绿联 NAS 上开高并发 DuckDB 大表全扫（重型回测统一放到 `64GB` 内存的 `mac-mini-1` 上跑）。

---

## 八、 待办事项与下一窗口接力顺序

1. **跟进 `quant-phase1-runner` 自然收官并验证 `p5` 自动接棒**：
   - 观察 `/v1/status` 中 `p4_cn_active_1m` 从 `27.7%` 跑至 `100%`（无需人工干预），确认随后自动进入 `p5_futures_all_1d_1m` 拉取国内其余 99 个商品/金融期货品种 `1d + 1m`。
2. **修复 `p3_us_core_1m`（美股核心 700 只 `1m`）**：
   - 定位：`src/quant_hub/collectors/phase1_and_queue_runner.py` 中 `sync_us_core_1m_yahoo`（`L399-L509`）。目前 Yahoo `v8/finance/chart` 需先请求 `https://fc.yahoo.com` 获取 Cookie 再调 `https://query1.finance.yahoo.com/v1/test/getcrumb` 带 `?crumb=...` 访问（或直接切换团队 iTick / Polygon 数据源），补齐后单独执行该函数即可落盘 `/data/hot/lake/clean/bars_1m/asset=eq_us/*.parquet`。
3. **启动「候补 #2」商品期货全月合约 `500ms` Tick（10 天风控慢拉）**：
   - 待股票 `1m` 跑完后，参考 `docs/BACKFILL_CANDIDATE_QUEUE.md` 严格执行四条防封风控：每日限额 `12~14 GB`（约 `800` 合约/天）、单客户端 `1~2` 并发 + `150~450ms` 随机抖动、早夜盘开盘洪峰（`08:55~09:35`、`20:55~21:15`）自动降速/暂停、落盘三重校验。
4. **对接朱老师反馈，落地「Mac Mini + NAS 回测与实盘框架 GitHub 示例 + 四大品类实时流扩展」**：
   - 根据朱老师对《对接简报》3 个问题的拍板结论（纯 Rust vs Rust+Python、AWS 东京实盘节点、GitHub 目标仓库），在 `mac-mini-1 (M4 Pro 64GB)` 上搭建直读 NAS Parquet 的极速回测与加密/股票/商品期货/期权实时流接收框架示例。

---

## 九、 新窗口接手 30 秒健康自检命令

在新窗口接手时，无需登录服务器，直接运行以下一条只读检查即可确认全链路健康度与最新进度：
```bash
curl -s http://100.108.78.8:8088/v1/status | python3 -m json.tool | head -n 60
```
