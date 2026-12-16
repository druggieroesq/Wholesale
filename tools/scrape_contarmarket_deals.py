#!/usr/bin/env python3
"""
tools/scrape_contarmarket_deals.py (v3.2 — Universal Credentials + Full Shopify/Collection Crawl + 30 u/mo Gate)
----------------------------------------------------------------------------------------------------------------
Contarmarket Wholesale Catalog Scraper:
- Authenticates using universal `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS` (with optional `CONTARMARKET_USER` /
  `CONTARMARKET_PASS` fallback) in HTTP/1.1 Chromium.
- Discovers Contarmarket SKUs via Shopify `/products.json?limit=250`, `/collections/<handle>/products.json`,
  XML sitemaps, and HTML fallback.
- Exports `incoming/Contarmarket_Catalog.csv`, `indexed/Contarmarket_Catalog.csv`, and
  `indexed/contarmarket_normalized.csv/.parquet` with canonical `mpn_clean`, `upc_gtin14`, `unit_cost`,
  and `pack_qty` columns, and registers SKUs in SQLite `catalog_ingest_queue`.
- Enforces inclusive distributor-tab thresholds (`>= 30 u/mo`, `>= $2.50/u` net profit, `>= $100.00/mo`
  on our rotational share) and triggers `auto_cross_catalog_matcher_daemon.py` + `push_full_backlog_to_sheet.py`.
"""

import argparse
import fcntl
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import unicodedata
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ContarmarketScraper: %(message)s"
)
logger = logging.getLogger("ContarmarketScraper")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

OUT_CSV = INCOMING_DIR / "Contarmarket_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Contarmarket_Catalog.csv"
NORM_CSV = INDEXED_DIR / "contarmarket_normalized.csv"
NORM_PQ = INDEXED_DIR / "contarmarket_normalized.parquet"
CACHE_FILE = DATA_DIR / "contarmarket_upc_cache.json"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
SCRAPER_LOCK = Path("/tmp/scrape_contarmarket.lock")

DISTRIBUTOR_USER = (os.getenv("DISTRIBUTOR_USER") or os.getenv("CONTARMARKET_USER") or "").strip()
DISTRIBUTOR_PASS = (os.getenv("DISTRIBUTOR_PASS") or os.getenv("CONTARMARKET_PASS") or "").strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv(
            "WEBHOOK_URL",
            "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
        ),
    ),
).strip()

BASE_SITE = "https://contarmarket.com"

COLLECTION_HANDLES = [
    "all",
    "grocery",
    "snacks",
    "beverages",
    "household",
    "personal-care",
    "office-supplies",
    "cleaning",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
}


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_BLOCKLIST_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_brand(b) for b in raw if isinstance(b, str) and b}
            elif isinstance(raw, dict):
                blocked |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if b}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(norm_brand(entry.get("brand", "")))
        except Exception:
            pass
    return blocked


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    b = norm_brand(brand)
