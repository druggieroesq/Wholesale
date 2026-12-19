#!/usr/bin/env python3
"""
tools/auto_cross_catalog_matcher_daemon.py (v3.3 — Deduped Catalogs + MPN-First Non-BCI + Keepa 429 Guard)
-----------------------------------------------------------------------------------------------------------
Universal Cross-Catalog Matcher & Keepa Hydration Daemon:
- Dynamically loads normalized distributor catalogs from data/catalogs/wholesale_catalogs/indexed/
  (*.parquet / *.csv), skipping Zoro, Midland Metal, and older short-name duplicate Parquet files.
- Policy split:
  * BCI: requires valid UPC/GTIN + COGS/Buy Box >= 15% to promote to ACTIVE (otherwise QUARANTINED_MISSING_UPC).
  * All other distributors (JB Tools, Atlantic Spice, LollicupStore, Ferguson, Marlo, Frontier, etc.):
    UPC is a BONUS (`[HAS UPC]`), NOT a requirement — rows pass via MPN/SKU (`[ORDER BY MPN]`)
    as long as COGS/Buy Box >= 15% and profit/velocity floors are met.
- Hydrates staged `NEEDS_KEEPA_HYDRATION` rows in batches of 100 via Keepa API with clean 429 early-exit.
- Preserves all terminal/audit statuses on `ON CONFLICT(asin) DO UPDATE`.
"""

import argparse
import fcntl
import html
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd
import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

try:
    from dotenv import load_dotenv
    load_dotenv(ROOT_DIR / ".env")
except Exception:
    pass

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

# Only these distributors require a valid UPC/GTIN to promote to ACTIVE
UPC_REQUIRED_VENDORS: Set[str] = {"BCI"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CrossCatalogMatcher: %(message)s"
)
logger = logging.getLogger("CrossCatalogMatcher")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
WHOLESALE_INDEXED = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
WHOLESALE_INDEXED.mkdir(parents=True, exist_ok=True)
LOCK_FILE = Path("/tmp/cross_catalog_matcher.lock")

VENDOR_ALIASES: Dict[str, str] = {
    "EEDISTRIBUTION": "EE DISTRIBUTION",
    "EE DISTRIBUTION": "EE DISTRIBUTION",
    "JB": "JB TOOLS",
    "JB TOOLS": "JB TOOLS",
    "FRONTIER": "FRONTIER CO-OP",
    "FRONTIER CO-OP": "FRONTIER CO-OP",
    "FRONTIER COOP": "FRONTIER CO-OP",
    "MARLO": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY SUPPLY": "MARLO BEAUTY SUPPLY",
    "MOTION": "MOTION INDUSTRIES",
    "MOTION INDUSTRIES": "MOTION INDUSTRIES",
    "GLOBAL": "GLOBAL INDUSTRIAL",
    "GLOBAL INDUSTRIAL": "GLOBAL INDUSTRIAL",
    "MSC": "MSC DIRECT",
    "MSC DIRECT": "MSC DIRECT",
    "ATLANTIC": "ATLANTIC SPICE",
    "ATLANTIC SPICE": "ATLANTIC SPICE",
    "LOLLICUP": "LOLLICUPSTORE",
    "LOLLICUPSTORE": "LOLLICUPSTORE",
    "PETEDGE": "PETEDGE",
    "IMPERIAL": "IMPERIAL DADE",
    "IMPERIAL DADE": "IMPERIAL DADE",
    "PRIME NATIONAL": "PRIME NATIONAL",
    "CLEARBRAND": "CLEARBRAND",
    "AFFIRMA": "AFFIRMA",
    "CONTARMARKET": "CONTARMARKET",
    "FASTENAL": "FASTENAL",
    "FERGUSON": "FERGUSON",
    "GRAINGER": "GRAINGER",
    "BCI": "BCI",
}

EXCLUDED_VENDORS = ("ZORO", "MIDLAND")

# Skip older short-name duplicate stems when the full canonical stem exists
DUPLICATE_STEM_PREFERENCES: Dict[str, str] = {
    "atlantic_normalized":
