#!/usr/bin/env python3
"""
tools/ingest_bci_catalog.py (v3.1 — bcidist.com Direct URLs + DB Queue + Full 2026 Blocklist + Weight Guard)
-----------------------------------------------------------------------------------------------------------
Dedicated BCI Full Inventory Parser & Normalizer ('Inven5Full' schema):
- Reads BCI Full Inventory with Pricing *.xlsx (sheet 'Inven5Full')
- Maps exact BCI columns:
  - UPC12 / UPC10 -> normalized 12-digit UPC & 14-digit GTIN14 keys
  - MFGNUMBER / ITEM -> normalized manufacturer part number + BCI item number
  - PRICE / DEALERPRICE -> exact unit wholesale cost (uses lowest active tier price)
  - STD / CASEQTY / QTYONHAND / WEIGHT / ACTIVERECORDCODE
- Filters out:
  - Inactive records (ACTIVERECORDCODE != 'A')
  - Store displays / empty racks (STD == 'DS' or 'DISPLAY' in description)
  - Zero-stock items (QTYONHAND < min_qty_on_hand)
  - Heavy/oversize items (> 10.0 lbs standard-size ceiling)
  - NFD-normalized 2026.12.13 IP-blacklisted brands (permanent_blocks + structured entries)
- Generates direct `https://www.bcidist.com/search?q=...` lookup URLs (`direct_url`), writes
  `bci_normalized_index.csv` and `bci_normalized.csv`, registers SKUs directly in SQLite
  `catalog_ingest_queue`, runs `catalog_normalizer.py`, and triggers `auto_cross_catalog_matcher_daemon.py --run-once`.
"""

import argparse
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set

import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] BCICatalogIngest: %(message)s"
)
logger = logging.getLogger("BCICatalogIngest")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
CATALOG_DIR = DATA_DIR / "catalogs"
INDEXED_DIR = CATALOG_DIR / "wholesale_catalogs" / "indexed"
PRIMARY_IP_FILE = DATA_DIR / "ip_blocklist.json"


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (PRIMARY_IP_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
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
    if not b or b in ("BCI", "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def clean_upc12(val: Any) -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    s = str(val).strip()
    if "e+" in s.lower():
        try:
            s = f"{int(float(s))}"
        except Exception:
            pass
    if s.endswith(".0"):
        s = s[:-2]
    digits = re.sub(r"\D", "", s)
    if len(digits) < 8 or len(set(digits)) <= 1:
        return ""
    return digits.zfill(12) if len(digits) <= 12 else digits


def find_bci_workbook(explicit_path: str = "") -> Path:
    if explicit_path:
        p = Path(explicit_path)
        if p.exists():
            return p
    for search_dir in (CATALOG_DIR, DATA_DIR, ROOT_DIR):
        if not search_dir.exists():
            continue
        matches = sorted(search_dir.rglob("*BCI*Full*Inventory*.xlsx"), key=lambda x: x.stat().st_mtime, reverse=True)
        if matches:
            return matches[0]
        matches_any = sorted(search_dir.rglob("*BCI*.xlsx"), key=lambda x: x.stat().st_mtime, reverse=True)
        if matches_any:
            return matches_any[0]
    raise FileNotFoundError("No BCI Inventory .xlsx file found in data/catalogs/.")


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    if not records or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS catalog_ingest_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            vendor TEXT NOT NULL,
            gtin14 TEXT NOT NULL,
            raw_upc TEXT,
            mpn TEXT,
            title TEXT,
            wholesale_cost REAL DEFAULT 0,
            pack_qty INTEGER DEFAULT 1,
            direct_url TEXT,
            asin TEXT DEFAULT '',
            spapi_checked INTEGER DEFAULT 0,
            keepa_checked INTEGER DEFAULT 0,
            created_at TEXT,
            updated_at TEXT,
            UNIQUE(vendor, gtin14)
        )
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    inserted = 0
    for r in records:
        raw_upc = str(r.get("upc") or "").strip()
        mpn = str(r.get("mpn") or r.get("bci_item") or "").strip().upper()
        gtin14 = raw_upc.zfill(14) if len(raw_upc) in (12, 13, 14) else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "BCI",
            gtin14,
            raw_upc,
            mpn,
            str(r.get("title") or "").strip()[:180],
            round(float(r["unit_cost"]), 4),
            1,
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def ingest_bci_workbook(feed_path: str = "", min_qty_on_hand: int = 1, max_weight_lbs: float = 10.0) -> Path:
    xlsx_path = find_bci_workbook(feed_path)
    blocked_brands = load_blocked_brands()
    INDEXED_DIR.mkdir(parents=True, exist_ok=True)

    logger.info(f"Reading BCI workbook '{xlsx_path.name}' (sheet: Inven5Full)...")
    xl = pd.ExcelFile(xlsx_path, engine="openpyxl")
    target_sheet = "Inven5Full" if "Inven5Full" in xl.sheet_names else xl.sheet_names[0]
    df = xl.parse(target_sheet, dtype=str)
    df.columns = [str(c).strip().upper() for c in df.columns]

    normalized_rows: List[Dict[str, Any]] = []
    skipped_oos = 0
    skipped_display = 0
    skipped_ip = 0
    skipped_heavy = 0

    for _, row in df.iterrows():
        active_code = str(row.get("ACTIVERECORDCODE", "A")).strip().upper()
        if active_code and active_code != "A":
            continue

        std_code = str(row.get("STD", "EA")).strip().upper()
        desc50 = str(row.get("DESCRIPTION50", "")).strip()
        if std_code == "DS" or "DISPLAY" in desc50.upper():
            skipped_display += 1
            continue

        try:
            qty_on_hand = int(float(str(row.get("QTYONHAND", "0")).strip() or 0))
        except ValueError:
            qty_on_hand = 0

        if qty_on_hand < min_qty_on_hand:
            skipped_oos += 1
            continue

        brand = str(row.get("BRAND") or row.get("MANUFACTURER") or "").strip()
        if not brand or is_blocked(brand, blocked_brands):
            skipped_ip += 1
            continue

        try:
            weight_lbs = float(str(row.get("WEIGHT", "1.0")).strip() or 1.0)
        except ValueError:
            weight_lbs = 1.0

        if weight_lbs > max_weight_lbs:
            skipped_heavy += 1
            continue

        upc12 = clean_upc12(row.get("UPC12")) or clean_upc12(row.get("UPC10"))
        mfg_num = str(row.get("MFGNUMBER", "")).strip()
        bci_item = str(row.get("ITEM", "")).strip()
        if not upc12 and not mfg_num:
            continue

        tier_price = 0.0
        for p_col in ("PRICE", "DEALERPRICE"):
            raw_p = str(row.get(p_col, "")).replace("$", "").replace(",", "").strip()
            try:
                val_p = float(raw_p)
                if val_p > 0.05:
                    tier_price = val_p
                    break
            except ValueError:
                continue

        if tier_price <= 0.05:
            continue

        try:
            case_qty = int(float(str(row.get("CASEQTY", "1")).strip() or 1))
        except ValueError:
            case_qty = 1

        lookup_q = urllib.parse.quote_plus((bci_item or mfg_num or upc12).strip())
        direct_url = f"https://www.bcidist.com/search?q={lookup_q}"

        normalized_rows.append({
            "vendor": "BCI",
            "bci_item": bci_item,
            "upc": upc12,
            "gtin14": upc12.zfill(14) if upc12 else "",
            "mpn": mfg_num,
            "brand": norm_brand(brand),
            "title": desc50,
            "unit_cost": round(tier_price, 4),
            "wholesale_cost": round(tier_price, 4),
            "case_qty": max(1, case_qty),
            "qty_on_hand": qty_on_hand,
            "weight_lbs": round(weight_lbs, 2),
            "direct_url": direct_url,
        })

    out_csv = INDEXED_DIR / "bci_normalized_index.csv"
    out_norm_csv = INDEXED_DIR / "bci_normalized.csv"
    out_df = pd.DataFrame(normalized_rows)
    out_df.to_csv(out_csv, index=False)
    shutil.copy2(out_csv, out_norm_csv)

    enq = enqueue_to_sqlite(normalized_rows)
    logger.info(
        f"BCI Normalization Complete: {len(out_df):,} in-stock standard-size SKUs saved to {out_csv.name} "
        f"(enqueued {enq:,} into SQLite queue | Skipped: {skipped_oos:,} OOS, {skipped_display:,} displays, "
        f"{skipped_heavy:,} >{max_weight_lbs}lb, {skipped_ip:,} IP-blocked)."
    )

    norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
    if norm_script.exists() and len(out_df) > 0:
        subprocess.run(
            [sys.executable, str(norm_script), str(out_csv), str(INDEXED_DIR), "BCI"],
            check=False,
        )

    matcher_script = ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"
    if matcher_script.exists() and len(out_df) > 0:
        logger.info("Triggering CrossCatalogMatcher against fresh BCI index...")
        subprocess.Popen([sys.executable, "-u", str(matcher_script), "--run-once"])

    return out_csv


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="BCI Full Inventory ('Inven5Full') Normalizer v3.1")
    parser.add_argument("--feed", type=str, default="", help="Optional path to BCI .xlsx file")
    parser.add_argument("--min-qty", type=int, default=1, help="Minimum QTYONHAND required")
    parser.add_argument("--max-weight", type=float, default=10.0, help="Maximum unit weight in lbs")
    args = parser.parse_args()
    ingest_bci_workbook(feed_path=args.feed, min_qty_on_hand=args.min_qty, max_weight_lbs=args.max_weight)
