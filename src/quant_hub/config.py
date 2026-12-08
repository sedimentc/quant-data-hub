from __future__ import annotations

import os
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

_MACOS_PROXY_CACHE: tuple[float, str | None] = (0.0, None)


def _detect_macos_system_proxy() -> str | None:
    global _MACOS_PROXY_CACHE
    if sys.platform != "darwin":
        return None
    now = time.monotonic()
    cached_ts, cached_val = _MACOS_PROXY_CACHE
    if cached_ts > 0.0 and (now - cached_ts) < 60.0:
        return cached_val
    detected: str | None = None
    try:
        proc = subprocess.run(
            ["scutil", "--proxy"],
            capture_output=True,
            text=True,
            timeout=0.8,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout:
            kv: dict[str, str] = {}
            for raw_line in proc.stdout.splitlines():
                if ":" in raw_line:
                    k, v = raw_line.split(":", 1)
                    kv[k.strip()] = v.strip()
            if kv.get("HTTPSEnable") == "1" and kv.get("HTTPSProxy") and kv.get("HTTPSPort"):
                detected = f"http://{kv['HTTPSProxy']}:{kv['HTTPSPort']}"
            elif kv.get("HTTPEnable") == "1" and kv.get("HTTPProxy") and kv.get("HTTPPort"):
                detected = f"http://{kv['HTTPProxy']}:{kv['HTTPPort']}"
    except Exception:
        detected = None
    _MACOS_PROXY_CACHE = (now, detected)
    return detected


def _resolve_crypto_proxy_url() -> str | None:
    explicit = (os.getenv("CRYPTO_PROXY_URL") or "").strip()
    if explicit:
        if explicit.lower() in ("none", "direct", "off", "false", "0"):
            return None
        return explicit
    for env_key in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"):
        val = (os.getenv(env_key) or "").strip()
        if val:
            return val
    return _detect_macos_system_proxy()


def _load_env() -> None:
    env_path = os.getenv("QUANT_ENV_FILE")
    if env_path and Path(env_path).exists():
        load_dotenv(env_path, override=False)
        return
    repo_env = Path(__file__).resolve().parents[2] / ".env"
    if repo_env.exists():
        load_dotenv(repo_env, override=False)
    else:
        load_dotenv(override=False)


def _split_csv(val: str, default: list[str]) -> list[str]:
    if not val:
        return default
    return [x.strip() for x in val.split(",") if x.strip()]


@dataclass(frozen=True)
class Settings:
    hot_root: Path
    cold_root: Path
    crypto_proxy_url: str | None = None
    miana_api_token: str | None = None
    iwencai_api_key: str | None = None
    itick_api_token: str | None = None
    sec_user_agent: str = "QuantDataHub/1.0 researcher@example.com"
    btc_exchange: str = "binance"
    btc_markets: list[str] = field(default_factory=lambda: ["spot", "perp"])
    btc_symbol: str = "BTCUSDT"
    btc_snapshot_interval_ms: int = 500
    btc_book_levels: int = 20
    btc_flush_interval_sec: int = 300
    us_watchlist: list[str] = field(
        default_factory=lambda: ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "BABA", "QQQ"]
    )
    hk_watchlist: list[str] = field(
        default_factory=lambda: ["00700.HK", "09988.HK", "03690.HK", "01810.HK"]
    )

    @property
    def buffer_dir(self) -> Path:
        return self.hot_root / "buffer"

    @property
    def clean_dir(self) -> Path:
        return self.hot_root / "lake" / "clean"

    @property
    def derived_dir(self) -> Path:
        return self.hot_root / "lake" / "derived"

    @property
    def meta_dir(self) -> Path:
        return self.hot_root / "meta"

    @property
    def raw_imports_dir(self) -> Path:
        return self.cold_root / "raw_imports"

    @property
    def archive_dir(self) -> Path:
        return self.cold_root / "lake" / "archive"

    @property
    def backup_dir(self) -> Path:
        return self.cold_root / "backup_from_ssd"

    def ensure_dirs(self) -> None:
        for p in (
            self.buffer_dir,
            self.clean_dir,
            self.derived_dir,
            self.meta_dir,
            self.raw_imports_dir,
            self.archive_dir,
            self.backup_dir,
        ):
            p.mkdir(parents=True, exist_ok=True)


def get_settings() -> Settings:
    _load_env()
    return Settings(
        hot_root=Path(os.getenv("QUANT_HOT_ROOT", "/volume1/quant_hot")),
        cold_root=Path(os.getenv("QUANT_COLD_ROOT", "/volume2/quant_cold")),
        crypto_proxy_url=_resolve_crypto_proxy_url(),
        miana_api_token=os.getenv("MIANA_API_TOKEN") or os.getenv("MIANA_TOKEN") or None,
        iwencai_api_key=os.getenv("IWENCAI_API_KEY") or None,
        itick_api_token=os.getenv("ITICK_API_TOKEN") or None,
        sec_user_agent=os.getenv("SEC_USER_AGENT", "QuantDataHub/1.0 researcher@example.com"),
        btc_exchange=os.getenv("BTC_EXCHANGE", "binance").lower(),
        btc_markets=_split_csv(os.getenv("BTC_MARKETS", "spot,perp"), ["spot", "perp"]),
        btc_symbol=os.getenv("BTC_SYMBOL", "BTCUSDT").upper(),
        btc_snapshot_interval_ms=int(os.getenv("BTC_SNAPSHOT_INTERVAL_MS", "500")),
        btc_book_levels=int(os.getenv("BTC_BOOK_LEVELS", "20")),
        btc_flush_interval_sec=int(os.getenv("BTC_FLUSH_INTERVAL_SEC", "300")),
        us_watchlist=_split_csv(
            os.getenv("US_WATCHLIST", ""),
            ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "BABA", "QQQ"],
        ),
        hk_watchlist=_split_csv(
            os.getenv("HK_WATCHLIST", ""),
            ["00700.HK", "09988.HK", "03690.HK", "01810.HK"],
        ),
    )
