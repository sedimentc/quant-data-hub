#!/usr/bin/env bash
# 安全初始化绿联 DXP4800 Plus 目录结构（绝不触碰 /volume1 原有文件夹）
set -euo pipefail

HOT_ROOT="${1:-/volume1/quant_hot}"
COLD_ROOT="${2:-/volume2/quant_cold}"

echo "Initializing Hot NVMe lake at: ${HOT_ROOT}"
mkdir -p \
  "${HOT_ROOT}/buffer" \
  "${HOT_ROOT}/lake/clean/bars_1s" \
  "${HOT_ROOT}/lake/clean/bars_1m" \
  "${HOT_ROOT}/lake/clean/bars_1d" \
  "${HOT_ROOT}/lake/clean/trades" \
  "${HOT_ROOT}/lake/clean/book_depth_pct" \
  "${HOT_ROOT}/lake/clean/deriv_metrics" \
  "${HOT_ROOT}/lake/clean/bvol_index" \
  "${HOT_ROOT}/lake/clean/orderbook_l2_snap" \
  "${HOT_ROOT}/lake/clean/orderbook_l2_delta" \
  "${HOT_ROOT}/lake/clean/financials_pit" \
  "${HOT_ROOT}/lake/clean/corporate_actions" \
  "${HOT_ROOT}/lake/clean/fx_rates" \
  "${HOT_ROOT}/lake/clean/funding_rates" \
  "${HOT_ROOT}/lake/derived" \
  "${HOT_ROOT}/meta"

echo "Initializing Cold HDD archive & cross-disk backup at: ${COLD_ROOT}"
mkdir -p \
  "${COLD_ROOT}/raw_imports/taobao" \
  "${COLD_ROOT}/raw_imports/binance_vision" \
  "${COLD_ROOT}/lake/archive" \
  "${COLD_ROOT}/backup_from_ssd"

echo "Done! Directory tree ready."
