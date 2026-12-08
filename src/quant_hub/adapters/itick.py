"""iTick API 适配器：港美股/美期行情快照、K 线与逐笔校验.

支持独立环境变量 ITICK_API_TOKEN，后续在 Mac 端也可扩展调用本机钥匙串 helper。
"""

from __future__ import annotations

from typing import Any

import httpx

from quant_hub.config import Settings, get_settings


class ITickAdapter:
    BASE_URL = "https://api0.itick.org"

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        if not self.settings.itick_api_token:
            raise ValueError("Missing ITICK_API_TOKEN in environment / .env")
        self.token = self.settings.itick_api_token

    def fetch_tick(self, region: str, code: str) -> dict[str, Any]:
        with httpx.Client(timeout=15.0) as client:
            resp = client.get(
                f"{self.BASE_URL}/stock/tick",
                params={"region": region.upper(), "code": code},
                headers={"token": self.token, "Accept": "application/json"},
            )
            resp.raise_for_status()
            payload = resp.json()
        if payload.get("code") != 0:
            raise RuntimeError(f"iTick error: {payload}")
        return payload["data"]

    def fetch_kline(self, region: str, code: str, ktype: int = 8, limit: int = 200) -> list[dict[str, Any]]:
        """ktype: 1=1m, 2=5m, 8=1d (refer to iTick API docs)."""
        with httpx.Client(timeout=20.0) as client:
            resp = client.get(
                f"{self.BASE_URL}/stock/kline",
                params={"region": region.upper(), "code": code, "kType": ktype, "limit": limit},
                headers={"token": self.token, "Accept": "application/json"},
            )
            resp.raise_for_status()
            payload = resp.json()
        if payload.get("code") != 0:
            raise RuntimeError(f"iTick kline error: {payload}")
        return payload.get("data") or []
