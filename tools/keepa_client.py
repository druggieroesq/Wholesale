#!/usr/bin/env python3
"""
tools/keepa_client.py — Shared Keepa API Client & Token-Bucket Circuit Breaker
Permanent single-source-of-truth for all scrapers, CrossCatalogMatcher, and hunters.
"""

import logging
import os
import time
from typing import Any, Dict, Optional

import requests

logger = logging.getLogger("KeepaClient")

KEEPA_BASE_URL = "https://api.keepa.com"


class KeepaRateLimitError(RuntimeError):
    """Raised immediately when Keepa tokens are depleted past the fast-fail threshold."""


class KeepaClient:
    def __init__(
        self,
        api_key: Optional[str] = None,
        max_retries: int = 2,
        max_wait_sec: int = 15,
        timeout_sec: int = 30,
    ):
        self.api_key = (api_key or os.getenv("KEEPA_API_KEY", "")).strip()
        self.max_retries = max_retries
        self.max_wait_sec = max_wait_sec
        self.timeout_sec = timeout_sec
        self.session = requests.Session()

    def get_json(self, endpoint: str, params: Dict[str, Any]) -> Dict[str, Any]:
        if not self.api_key:
            raise RuntimeError("KEEPA_API_KEY is missing.")

        full_params = dict(params)
        full_params["key"] = self.api_key
        url = f"{KEEPA_BASE_URL.rstrip('/')}/{endpoint.lstrip('/')}"

        for attempt in range(1, self.max_retries + 1):
            resp = self.session.get(url, params=full_params, timeout=self.timeout_sec)
            if resp.status_code == 429:
                wait_sec = 10
                try:
                    refill_ms = int(resp.json().get("refillIn") or 0)
                    if refill_ms > 0:
                        wait_sec = min(self.max_wait_sec, max(5, int(refill_ms / 1000) + 2))
                except Exception:
                    pass
                if attempt >= self.max_retries:
                    raise KeepaRateLimitError(
                        f"Keepa token bucket empty after {self.max_retries} attempts on {endpoint}"
                    )
                logger.warning(
                    "[KEEPA-429] Token bucket empty (%d/%d) on %s. Waiting %ds...",
                    attempt,
                    self.max_retries,
                    endpoint,
                    wait_sec,
                )
                time.sleep(wait_sec)
                continue

            resp.raise_for_status()
            return resp.json()

        raise KeepaRateLimitError(f"Keepa request exhausted retries on {endpoint}")

    def tokens_left(self) -> int:
        try:
            data = self.get_json("token", {})
            return int(data.get("tokensLeft") or 0)
        except Exception:
            return 0
