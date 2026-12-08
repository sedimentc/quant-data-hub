"""Print a quick summary of the Parquet data lake on NAS or mounted Mac Mini."""

from __future__ import annotations

import json
from pathlib import Path

from quant_hub.config import get_settings


def summarize_dir(root: Path) -> dict:
    if not root.exists():
        return {"exists": False, "files": 0, "size_mb": 0.0}
    files = list(root.rglob("*.parquet"))
    total_bytes = sum(f.stat().st_size for f in files)
    return {
        "exists": True,
        "parquet_files": len(files),
        "size_mb": round(total_bytes / (1024 * 1024), 2),
    }


def main() -> None:
    s = get_settings()
    report = {
        "hot_root": str(s.hot_root),
        "cold_root": str(s.cold_root),
        "clean_datasets": {
            "bars_1m": summarize_dir(s.clean_dir / "bars_1m"),
            "bars_1d": summarize_dir(s.clean_dir / "bars_1d"),
            "trades": summarize_dir(s.clean_dir / "trades"),
            "orderbook_l2_snap": summarize_dir(s.clean_dir / "orderbook_l2_snap"),
            "orderbook_l2_delta": summarize_dir(s.clean_dir / "orderbook_l2_delta"),
            "financials_pit": summarize_dir(s.clean_dir / "financials_pit"),
            "corporate_actions": summarize_dir(s.clean_dir / "corporate_actions"),
            "fx_rates": summarize_dir(s.clean_dir / "fx_rates"),
            "funding_rates": summarize_dir(s.clean_dir / "funding_rates"),
        },
        "active_buffer": summarize_dir(s.buffer_dir),
        "cold_backup": summarize_dir(s.backup_dir),
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
