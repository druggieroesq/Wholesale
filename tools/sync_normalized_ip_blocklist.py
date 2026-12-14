#!/usr/bin/env python3
"""
tools/sync_normalized_ip_blocklist.py (v20.69)
----------------------------------------------
1. Reads /app/data/ip_blocklist.json (supports both the {"version", "brands": [...]}
   schema and plain lists) and normalizes all PERMANENT_BLOCK entries via NFD
   accent-stripping (matching Code.gs v20.69 stripAccentsUpper()).
2. Logs matching ASINs into rejected_asins, marks verified_deals as BLOCKED_IP_BRAND,
   and deletes blocked rows from candidate_cache.
3. Updates /app/tools/push_full_backlog_to_sheet.py to use _norm_brand() + num_sellers >= 2.
4. Prints the Top 30 IP-clean, multi-seller wholesale brands (num_sellers >= 2).
"""

import json
import re
import sqlite3
import unicodedata
from pathlib import Path

DATA_DIR = Path("/app/data")
DB_PATH = DATA_DIR / "hunter_engine.db"
IP_FILE = DATA_DIR / "ip_blocklist.json"
PUSH_SCRIPT = Path("/app/tools/push_full_backlog_to_sheet.py")


def strip_accents_upper(s: str) -> str:
    if not s:
        return ""
    s = unicodedata.normalize("NFD", str(s))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_permanent_blocks(ip_path: Path) -> set[str]:
    if not ip_path.exists():
        raise FileNotFoundError(f"Missing blocklist file: {ip_path}")

    raw = json.loads(ip_path.read_text(encoding="utf-8"))
    blocks: set[str] = set()

    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, str):
                blocks.add(strip_accents_upper(item))
            elif isinstance(item, dict) and item.get("status", "PERMANENT_BLOCK") == "PERMANENT_BLOCK":
                blocks.add(strip_accents_upper(item.get("brand", "")))
    elif isinstance(raw, dict):
        for item in raw.get("permanent_blocks", []):
            blocks.add(strip_accents_upper(str(item)))
        for item in raw.get("brands", []):
            if isinstance(item, dict) and item.get("status") == "PERMANENT_BLOCK":
                blocks.add(strip_accents_upper(item.get("brand", "")))

    blocks.discard("")
    return blocks


def purge_sqlite_blocks(db_path: Path, normalized_block_set: set[str]) -> tuple[int, int]:
    conn = sqlite3.connect(str(db_path), timeout=3
