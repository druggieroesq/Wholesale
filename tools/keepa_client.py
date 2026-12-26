#!/usr/bin/env python3
"""
tools/keepa_client.py (v2.2) — Shared Keepa API Client & Token-Bucket Circuit Breaker
Permanent single-source-of-truth for all scrapers, CrossCatalogMatcher, and hunters.
- Supports both GET (token/product/search) and POST (query).
- Tuned for a 20 tokens/min bucket with optional min_tokens pacing.
- v2.2:
  - Adds `load_dotenv(ROOT_DIR / ".env", override=False)` so CLI/cron callers get `KEEPA_API_KEY`.
  - Redacts `api_key` from logged network exception messages (prevents leaking key in logs).
  - Preserves v2.1 retry handling for transient `requests.RequestException`.
"""

import logging
import os
import time
from pathlib import Path
from typing import Any, Dict, Optional

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=False)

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
        timeout_sec: int = 35,
        min_tokens_floor: int = 5,
        pace_sleep_sec: int = 15,
    ):
        self.api_key = (api_key or os.getenv("KEEPA_API_KEY", "")).strip()
        self.max_retries = max_retries
        self.max_wait_sec = max_wait_sec
        self.timeout_sec = timeout_sec
        self.min_tokens_floor = min_tokens_floor
        self.pace_sleep_sec = pace_sleep_sec
        self.session = requests.Session()

    def _safe_err(self, exc: Exception) -> str:
        msg = str(exc)
        if self.api_key:
            msg = msg.replace(self.api_key, "***")
        return msg

    def _request_json(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        if not self.api_key:
            raise RuntimeError("KEEPA_API_KEY is missing.")

        full_params = dict(params or {})
        full_params["key"] = self.api_key
        url = f"{KEEPA_BASE_URL.rstrip('/')}/{endpoint.lstrip('/')}"

        for attempt in range(1, self.max_retries + 1):
            try:
                if method == "POST":
                    resp = self.session.post(
                        url,
                        params=full_params,
                        json=json_body,
                        headers={"Content-Type": "application/json"},
                        timeout=self.timeout_sec,
                    )
                else:
                    resp = self.session.get(
                        url,
                        params=full_params,
                        timeout=self.timeout_sec,
                    )
            except requests.RequestException as exc:
                if attempt >= self.max_retries:
                    raise
                wait_sec = min(self.max_wait_sec, 3 * attempt)
                logger.warning(
                    "[KEEPA-NET] Transient error (%d/%d) on %s: %s. Retrying in %ds...",
                    attempt,
                    self.max_retries,
                    endpoint,
                    self._safe_err(exc),
                    wait_sec,
                )
                time.sleep(wait_sec)
                continue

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
            data = resp.json()

            tokens_left = data.get("tokensLeft")
            if (
                endpoint.lstrip("/") != "token"
                and isinstance(tokens_left, (int, float))
                and tokens_left <= self.min_tokens_floor
            ):
                logger.info(
                    "[KEEPA-PACE] tokensLeft=%s on %s; sleeping %ds...",
                    tokens_left,
                    endpoint,
                    self.pace_sleep_sec,
                )
                time.sleep(self.pace_sleep_sec)

            return data

        raise KeepaRateLimitError(f"Keepa request exhausted retries on {endpoint}")

    def get_json(self, endpoint: str, params: Dict[str, Any]) -> Dict[str, Any]:
        return self._request_json("GET", endpoint, params=params)

    def post_json(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        return self._request_json("POST", endpoint, params=params, json_body=json_body)

    def tokens_left(self) -> int:
        try:
            data = self.get_json("token", {})
            return int(data.get("tokensLeft") or 0)
        except Exception:
            return 0
