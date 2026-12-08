# Quant Data Hub (UGREEN DXP4800 Plus + Mac Mini)

面向个人 NAS（绿联 DXP4800 Plus：4TB GM7 NVMe `/volume1` + 8TB WD 红盘 `/volume2`）与 Mac Mini 投研端的多资产本地数据湖工程骨架。

## 目录分工（冷热分离 + 单盘灾备）
- **热数据湖（GM7 4TB NVMe）**：`/volume1/quant_hot`
  - `buffer/`：BTC 实时录制切片缓冲（每 5 分钟写盘一次，降低 SSD 写入放大）
  - `lake/clean/`：标准化 ZSTD Parquet 主数据湖（美港股不复权行情、SEC/米安纳财务、汇率、BTC 逐笔与 L2 深度）
  - `meta/`：水位线与校验元数据
- **冷归档与异盘灾备（WD Red 8TB HDD）**：`/volume2/quant_cold`
  - `raw_imports/`：淘宝/长尾猴网盘原始历史包、Binance 原始 zip 只读归档
  - `backup_from_ssd/`：每日自动 `rsync` 镜像备份 `/volume1` 上不可再生的自录 BTC 盘口深度与财务/除权表

## 快速启动

### 1. 初始化 NAS 目录（不触碰原有 626GB 资料）
```bash
bash scripts/init_nas_dirs.sh /volume1/quant_hot /volume2/quant_cold
```

### 2. 配置 `.env`
```bash
cp .env.example .env
# 填入 MIANA_API_TOKEN / IWENCAI_API_KEY / CRYPTO_PROXY_URL（实时 BTC WebSocket 需代理）
```

### 3. 免代理直接拉取历史数据（NAS 上已测通直连）
```bash
# 拉取 BTC 现货与永续 1 分钟 K 线与逐笔成交（data.binance.vision 免代理直连）
python -m quant_hub.collectors.binance_vision --dataset klines_1m --market spot --symbol BTCUSDT --start 2024-01 --end 2026-10
python -m quant_hub.collectors.binance_vision --dataset trades --market spot --symbol BTCUSDT --start 2026-11-01 --end 2026-11-23

# 拉取美股官方 PIT 财务三表与真实股本（SEC EDGAR 免代理直连）
python -m quant_hub.adapters.sec_edgar --symbols AAPL,MSFT,NVDA,AMZN,GOOGL,META,TSLA

# 跑一次每日同步（含汇率、米安纳日线、BTC 缓冲合并、SSD->HDD 异盘备份）
python -m quant_hub.jobs.daily_sync --once
```

### 4. 在 NAS 上启动 7×24 Docker 容器
```bash
docker compose -f docker/docker-compose.nas.yml up -d --build
```

### 5. 淘宝 / 长尾猴历史美股 CSV 入湖前四关验毒
```bash
python -m quant_hub.adapters.taobao_audit --glob "/volume2/quant_cold/raw_imports/taobao/*.csv"
```

### 6. 在 Mac Mini 上直接查询计算衍生指标
```python
from quant_hub.query.duck_client import QuantLakeClient

with QuantLakeClient(hot_root="/Volumes/quant_hot") as lake:
    dd = lake.ath_drawdown_daily("EQ:US:NVDA", market="us")
    val = lake.pit_valuation_us("EQ:US:NVDA")
    obi = lake.btc_orderbook_imbalance("2026-11-24", market="spot", top_k=5)
```
