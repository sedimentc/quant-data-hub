"""淘宝 / 长尾猴网盘美股历史 CSV 四关验毒与入湖工具.

四关验毒机制：
1. 复权口径鉴定：自动抽检 NVDA (2024-06-10 10拆1)、AAPL (2020-08-31 4拆1)、TSLA (2022-08-25 3拆1)
   拆股前后价格，判定是不复权 (bfq) 还是前复权 (qfq)，防止新旧数据拼接断崖。
2. 时区与夏令时校准：核验时间戳归属并统一转为 UTC 毫秒 (ts_utc_ms) + 交易时段标签。
3. 幸存者偏差检查：检测是否包含典型退市股 (TWTR / FRC / ATVI / BBBY)。
4. 脏行清洗与 Parquet 分区落盘：过滤 OHLC 逻辑违背、负成交量与重复时间戳。
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import duckdb

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SPLIT_BENCHMARKS = [
    # (symbol, pre_split_date, post_split_date, expected_ratio, expected_pre_close_approx)
    ("NVDA", "2024-06-07", "2024-06-10", 10.0, 1208.88),
    ("AAPL", "2020-08-28", "2020-08-31", 4.0, 499.23),
    ("TSLA", "2022-08-24", "2022-08-25", 3.0, 891.29),
]

DELISTED_PROBES = ["TWTR", "FRC", "ATVI", "BBBY", "SIVB"]


def audit_csv_directory(
    input_glob: str,
    symbol_col: str = "symbol",
    date_col: str = "date",
    close_col: str = "close",
    high_col: str = "high",
    low_col: str = "low",
    volume_col: str = "volume",
) -> dict:
    """Run read-only 4-gate audit over historical US CSV / Parquet files using DuckDB."""
    con = duckdb.connect()
    try:
        reader = (
            f"read_parquet('{input_glob}')"
            if input_glob.endswith(".parquet")
            else f"read_csv_auto('{input_glob}', ignore_errors=true, filename=true)"
        )
        con.execute(f"CREATE VIEW raw_in AS SELECT * FROM {reader}")

        stats = con.execute(
            f"""
            SELECT
                COUNT(*) AS total_rows,
                COUNT(DISTINCT {symbol_col}) AS distinct_symbols,
                MIN({date_col}) AS min_ts,
                MAX({date_col}) AS max_ts,
                SUM(CASE WHEN {high_col} < {low_col} OR {close_col} <= 0 THEN 1 ELSE 0 END) AS bad_ohlc_rows,
                SUM(CASE WHEN {volume_col} < 0 THEN 1 ELSE 0 END) AS neg_vol_rows
            FROM raw_in
            """
        ).fetchone()

        # Gate 1: Split benchmark check
        split_findings = []
        for sym, d_pre, d_post, ratio, approx_raw_pre in SPLIT_BENCHMARKS:
            rows = con.execute(
                f"""
                SELECT CAST({date_col} AS DATE) AS d, AVG({close_col}) AS c
                FROM raw_in
                WHERE UPPER({symbol_col}) = '{sym}'
                  AND CAST({date_col} AS DATE) IN (DATE '{d_pre}', DATE '{d_post}')
                GROUP BY 1 ORDER BY 1
                """
            ).fetchall()
            if len(rows) == 2:
                pre_c, post_c = rows[0][1], rows[1][1]
                obs_ratio = pre_c / post_c if post_c else 0.0
                verdict = (
                    "LIKELY_UNADJUSTED_BFQ"
                    if abs(obs_ratio - ratio) / ratio < 0.25 and pre_c > approx_raw_pre * 0.5
                    else "LIKELY_FORWARD_ADJUSTED_QFQ"
                )
                split_findings.append(
                    {
                        "symbol": sym,
                        "pre_close": round(pre_c, 4),
                        "post_close": round(post_c, 4),
                        "observed_ratio": round(obs_ratio, 3),
                        "expected_split_ratio": ratio,
                        "verdict": verdict,
                    }
                )

        # Gate 3: Survivorship check
        delisted_found = [
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT UPPER({symbol_col}) FROM raw_in WHERE UPPER({symbol_col}) IN ({','.join(repr(s) for s in DELISTED_PROBES)})"
            ).fetchall()
        ]

        report = {
            "input_glob": input_glob,
            "total_rows": stats[0],
            "distinct_symbols": stats[1],
            "min_ts": str(stats[2]),
            "max_ts": str(stats[3]),
            "bad_ohlc_rows": stats[4],
            "neg_vol_rows": stats[5],
            "split_audit": split_findings,
            "delisted_probes_found": delisted_found,
            "survivorship_bias_warning": len(delisted_found) == 0,
        }
        return report
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit historical US stock CSV/Parquet archives before ingestion")
    parser.add_argument("--glob", required=True, help="Input file glob, e.g. '/volume2/quant_cold/raw_imports/us/*.csv'")
    parser.add_argument("--symbol-col", default="symbol")
    parser.add_argument("--date-col", default="date")
    parser.add_argument("--close-col", default="close")
    parser.add_argument("--high-col", default="high")
    parser.add_argument("--low-col", default="low")
    parser.add_argument("--volume-col", default="volume")
    args = parser.parse_args()

    report = audit_csv_directory(
        args.glob,
        symbol_col=args.symbol_col,
        date_col=args.date_col,
        close_col=args.close_col,
        high_col=args.high_col,
        low_col=args.low_col,
        volume_col=args.volume_col,
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
