"""同花顺 i问财 (iWencai) API 适配器：市值、PE/PB 分位、一致预期与辅助交叉校验."""

from __future__ import annotations

import json
import secrets
from typing import Any, Iterator

import httpx

from quant_hub.config import Settings, get_settings


class WencaiAdapter:
    ENDPOINT = "https://openapi.iwencai.com/v1/query2data"

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        if not self.settings.iwencai_api_key:
            raise ValueError("Missing IWENCAI_API_KEY in environment / .env")
        self.api_key = self.settings.iwencai_api_key

    def query_raw(self, query: str, page: int = 1, limit: int = 20) -> dict[str, Any]:
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.api_key}",
            "X-Claw-Skill-Id": "hithink-finance-query",
            "X-Claw-Skill-Version": "1.0.0",
            "X-Claw-Plugin-Id": "none",
            "X-Claw-Plugin-Version": "none",
            "X-Claw-Call-Type": "normal",
            "X-Claw-Trace-Id": secrets.token_hex(32),
        }
        payload = {
            "query": query,
            "page": page,
            "limit": limit,
            "is_cache": "1",
            "expand_index": "true",
        }
        with httpx.Client(timeout=30.0) as client:
            resp = client.post(self.ENDPOINT, json=payload, headers=headers)
            resp.raise_for_status()
            return resp.json()

    @staticmethod
    def extract_records(node: Any) -> Iterator[dict[str, Any]]:
        """Recursively unwrap tables nested in data/chunks/JSON-strings returned by iWencai."""
        if isinstance(node, dict):
            if "股票代码" in node or "code" in node:
                yield node
            for v in node.values():
                yield from WencaiAdapter.extract_records(v)
        elif isinstance(node, list):
            for v in node:
                yield from WencaiAdapter.extract_records(v)
        elif isinstance(node, str) and node.lstrip().startswith(("{", "[")):
            try:
                child = json.loads(node)
            except ValueError:
                return
            yield from WencaiAdapter.extract_records(child)

    def query_records(self, query: str, limit: int = 20) -> list[dict[str, Any]]:
        raw = self.query_raw(query, limit=limit)
        return list(self.extract_records(raw))
