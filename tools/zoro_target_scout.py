#!/usr/bin/env python3
"""
tools/ingest_zoro_csv.py
------------------------
Ingests a manually exported Zoro CSV/Excel catalog (e.g., from a home/office browser
session, bypassing DataDome 403 blocks) into:
  1. indexed/zoro_normalized.parquet & indexed/zoro_normalized.csv
  2. incoming/Zoro_Catalog.csv & indexed/Zoro_Catalog.csv
  3. hunter_engine.db -> catalog_ingest_queue (with SQLite busy-lock retries)
  4. Optional immediate Google Sheets push for any matched rows in verified_deals.
"""

import argparse
import fcntl
import logging
import os
import re
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ZoroCSVIngest: %(message)s",
)
logger = logging.getLogger("ZoroCSVIngest")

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

DEFAULT_IN = INCOMING_DIR / "Zoro_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Zoro_Catalog.csv"
NORM_CSV = INDEXED_DIR / "zoro_normalized.csv"
NORM_PQ = INDEXED_DIR / "zoro_normalized.parquet"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv("WEBHOOK_URL", ""),
    ),
).strip()


def safe_execute(
    conn: sqlite3.Connection,
    sql: str,
    params: tuple = (),
    retries: int = 10,
    commit: bool = False,
) -> None:
    """Execute a SQLite write with exponential backoff on busy/locked errors."""
    for attempt in range(1, retries + 1):
        try:
            conn.execute(sql, params)
            if commit:
                conn.commit()
            return
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < retries:
                time.sleep(0.5 * attempt)
                continue
            raise


def clean_alnum(val: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(val or "").upper())


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def pick_col(cols: List[str], candidates: List[str]) -> str:
    low_map = {c.lower().strip(): c for c in cols}
    for cand in candidates:
        if cand in low_map:
            return low_map[cand]
    for c in cols:
        cl = c.lower()
        for cand in candidates:
            if cand in cl:
                return c
    return ""


def parse_price(val: Any) -> float:
    m = re.search(r"(\d[\d,]*\.?\d*)", str(val or ""))
    return round(float(m.group(1).replace(",", "")), 4) if m else 0.0


def push_leads_safe(leads: List[Dict[str, Any]]) -> None:
    if not WEBHOOK_URL or not leads:
        return
    s_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(s_lock, fcntl.LOCK_EX)
        for i in range(0, len(leads), 40):
            chunk = leads[i : i + 40]
            is_last = (i + 40) >= len(leads)
            for attempt in range(1, 6):
                try:
                    resp = requests.post(
                        WEBHOOK_URL,
                        json={
                            "action": "APPEND_LEADS",
                            "preserve_formulas": True,
                            "preserve_tab_order": True,
                            "sort_ungated_roi": is_last,
                            "leads": chunk,
                            "skip_sync": not is_last,
                        },
                        timeout=180,
                    )
                    if resp.status_code == 200 and resp.text.strip().startswith("{"):
                        break
                except Exception:
                    pass
                time.sleep(6 * attempt)
            time.sleep(2.0)
    finally:
        try:
            fcntl.flock(s_lock, fcntl.LOCK_UN)
            s_lock.close()
        except Exception:
            pass


def ingest_zoro_file(input_path: Path, sync_sheet: bool = False) -> int:
    if not input_path.exists():
        logger.error(f"Input file not found: {input_path}")
        return 0

    if input_path.suffix.lower() in (".xlsx", ".xls"):
        raw_df = pd.read_excel(input_path, dtype=str).fillna("")
    else:
        raw_df = pd.read_csv(input_path, dtype=str).fillna("")

    cols = list(raw_df.columns)
    c_mpn = pick_col(cols, ["mpn", "part number", "mfr model", "model", "sku", "zoro #", "item #"])
    c_upc = pick_col(cols, ["upc", "gtin", "ean", "barcode"])
    c_brand = pick_col(cols, ["brand", "manufacturer", "mfr"])
    c_title = pick_col(cols, ["title", "description", "product name", "name"])
    c_cost = pick_col(cols, ["wholesale_cost", "unit_cost", "price", "cost", "your price", "contract price"])
    c_pack = pick_col(cols, ["pack_qty", "case_qty", "pack", "qty", "quantity"])
    c_url = pick_col(cols, ["direct_url", "url", "link"])

    if not c_cost or (not c_mpn and not c_upc):
        logger.error(f"Could not detect required columns in {input_path}. Found: {cols}")
        return 0

    records: List[Dict[str, Any]] = []
    for _, row in raw_df.iterrows():
        cost = parse_price(row[c_cost])
        if cost <= 0.10:
            continue
        mpn = str(row[c_mpn]).strip().upper() if c_mpn else ""
        upc = normalize_upc(row[c_upc]) if c_upc else ""
        if not mpn and not upc:
            continue
        pack = 1
        if c_pack:
            m_pk = re.search(r"(\d+)", str(row[c_pack]))
            if m_pk:
                pack = max(1, min(int(m_pk.group(1)), 48))
        records.append({
            "vendor": "ZORO",
            "brand": str(row[c_brand]).strip().upper() if c_brand else "",
            "sku": mpn or upc,
            "mpn": mpn,
            "clean_mpn": clean_alnum(mpn),
            "upc": upc,
            "gtin14": upc.zfill(14) if upc else "",
            "title": str(row[c_title]).strip()[:180] if c_title else "",
            "wholesale_cost": round(cost / pack, 4),
            "unit_cost": round(cost / pack, 4),
            "pack_qty": pack,
            "case_qty": pack,
            "direct_url": str(row[c_url]).strip() if c_url else "",
        })

    if not records:
        logger.warning("No valid priced Zoro rows found.")
        return 0

    df = pd.DataFrame(records).drop_duplicates(subset=["sku"], keep="last")
    if input_path.resolve() != DEFAULT_IN.resolve():
        df.to_csv(DEFAULT_IN, index=False)
    shutil.copy2(DEFAULT_IN if DEFAULT_IN.exists() else input_path, INDEXED_CSV)
    df.to_csv(NORM_CSV, index=False)
    df.to_parquet(NORM_PQ, index=False)
    logger.info(f"Saved {len(df)} normalized Zoro SKUs to {NORM_PQ}")

    if not os.path.exists(DB_PATH):
        logger.warning(f"Database not found at {DB_PATH}")
        return len(df)

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")

    safe_execute(
        conn,
        """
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
        """,
        commit=True,
    )

    now_iso = datetime.now(timezone.utc).isoformat()
    queued = 0
    for r in records:
        gtin14 = r["gtin14"] or (f"MPN:{r['mpn']}" if r["mpn"] else "")
        if not gtin14:
            continue
        safe_execute(
            conn,
            """
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
            """,
            (
                "ZORO",
                gtin14,
                r["upc"],
                r["mpn"],
                r["title"],
                r["wholesale_cost"],
                r["pack_qty"],
                r["direct_url"],
                now_iso,
                now_iso,
            ),
            commit=False,
        )
        queued += 1

    for attempt in range(1, 11):
        try:
            conn.commit()
            break
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < 10:
                time.sleep(0.5 * attempt)
                continue
            raise

    logger.info(f"Queued {queued} Zoro rows into catalog_ingest_queue.")

    if sync_sheet and WEBHOOK_URL:
        cur = conn.execute(
            """
            SELECT asin, title, brand, vendor, mpn, upc, sales_rank, monthly_velocity,
                   monthly_profit_pool, buy_box_price, wholesale_cost, net_profit,
                   roi_pct, direct_url, notes
            FROM verified_deals
            WHERE UPPER(COALESCE(vendor, '')) LIKE '%ZORO%'
              AND status IN ('ACTIVE', 'READY_TO_BUY')
            """
        )
        leads = [
            {
                "asin": r[0], "title": r[1], "brand": r[2], "vendor": r[3],
                "mpn": r[4], "upc": r[5], "sales_rank": r[6], "monthly_velocity": r[7],
                "monthly_profit_pool": r[8], "buy_box_price": r[9], "wholesale_cost": r[10],
                "net_profit": r[11], "roi_pct": r[12], "direct_url": r[13], "notes": r[14],
            }
            for r in cur.fetchall()
        ]
        if leads:
            push_leads_safe(leads)
            logger.info(f"Pushed {len(leads)} ACTIVE Zoro deals to Google Sheets.")

    conn.close()
    return len(df)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest a manually exported Zoro CSV/Excel catalog")
    parser.add_argument("--file", type=str, default=str(DEFAULT_IN), help="Path to Zoro CSV or XLSX file")
    parser.add_argument("--sync-sheet", action="store_true", help="Push ACTIVE Zoro verified_deals to Google Sheets")
    args = parser.parse_args()
    ingest_zoro_file(Path(args.file), sync_sheet=args.sync_sheet)
