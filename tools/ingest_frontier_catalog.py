#!/usr/bin/env python3
"""
tools/ingest_frontier_catalog.py
--------------------------------
Ingests Frontier_Catalog.xlsx into hunter_engine.db safely:
1. Auto-locates Frontier_Catalog.xlsx across standard /app/data/catalogs paths.
2. Normalizes hyphenated 12-digit UPCs and 14-digit case GTINs.
3. Preserves Whls Price as unit wholesale cost (keeps Case Count separate).
4. Cleans out known cross-brand UPC mismatches from verified_deals.
5. Registers clean Frontier Co-op SKUs in catalog_ingest_queue using SQLite WAL retries.
"""

import argparse
import logging
import os
import re
import shutil
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] FrontierIngest: %(message)s",
)
logger = logging.getLogger("FrontierIngest")

ROOT_DIR = Path(__file__).resolve().parent.parent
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

DEFAULT_XLSX = DATA_DIR / "catalogs" / "incoming" / "Frontier_Catalog.xlsx"
FALLBACK_PATHS = [
    DEFAULT_XLSX,
    DATA_DIR / "catalogs" / "Frontier_Catalog.xlsx",
    DATA_DIR / "catalogs" / "processed" / "Frontier_Catalog.xlsx",
    INCOMING_DIR / "Frontier Catalog - Web Business.xlsx",
]

OUT_CSV = INCOMING_DIR / "Frontier_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "frontier_normalized.csv"
NORM_PQ = INDEXED_DIR / "frontier_normalized.parquet"

FRONTIER_BAD_KEYWORDS = (
    "frostyne",
    "slushie machine",
    "ceiling fan",
    "bykistok",
    "darice",
    "bubble solution",
    "silverware set",
    "flatware",
    "versa-tags",
    "service dispatch tags",
    "redbarn",
    "bully sticks",
    "safeko",
    "hair nets",
    "kalypso media",
    "charcuterie board",
    "oil pigment stick",
    "insect repellent",
)


def safe_execute(
    conn: sqlite3.Connection,
    sql: str,
    params: tuple = (),
    retries: int = 10,
    commit: bool = True,
) -> int:
    for attempt in range(1, retries + 1):
        try:
            cur = conn.execute(sql, params)
            if commit:
                conn.commit()
            return cur.rowcount
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < retries:
                time.sleep(0.5 * attempt)
                continue
            raise
    return 0


def normalize_upc(val: Any) -> str:
    """Strip hyphens/spaces and normalize 11-, 12-, 13-, or 14-digit codes."""
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) in (12, 13, 14) and len(set(digits)) > 1:
        return digits
    return ""


def parse_price(val: Any) -> float:
    cleaned = re.sub(r"[^0-9.]", "", str(val or ""))
    try:
        return round(float(cleaned), 4)
    except ValueError:
        return 0.0


def parse_int(val: Any, default: int = 1) -> int:
    cleaned = re.sub(r"\D", "", str(val or ""))
    try:
        n = int(cleaned)
        return n if n >= 1 else default
    except ValueError:
        return default


def resolve_frontier_file(requested_path: Path) -> Path:
    if requested_path.exists():
        return requested_path
    for candidate in FALLBACK_PATHS:
        if candidate.exists():
            logger.info(f"Using detected Frontier catalog path: {candidate}")
            return candidate
    return requested_path


def clean_bad_frontier_deals(conn: sqlite3.Connection) -> int:
    now_iso = datetime.now(timezone.utc).isoformat()
    like_clauses = " OR ".join(["LOWER(COALESCE(title, '')) LIKE ?" for _ in FRONTIER_BAD_KEYWORDS])
    params = tuple([now_iso] + [f"%{kw}%" for kw in FRONTIER_BAD_KEYWORDS])
    rejected = safe_execute(
        conn,
        f"""
        UPDATE verified_deals
        SET status = 'REJECTED',
            updated_at = ?,
            notes = TRIM(COALESCE(notes, '') || ' [AUTO-REJECTED: NON-FRONTIER CROSS-BRAND MISMATCH]')
        WHERE UPPER(COALESCE(vendor, '')) LIKE '%FRONTIER%'
          AND status IN ('MANUAL_REVIEW', 'QUARANTINED_PACK_CHECK')
          AND ({like_clauses})
        """,
        params,
    )
    logger.info(f"Rejected {rejected} confirmed non-Frontier cross-brand mismatches.")
    return rejected


def ingest_frontier(xlsx_path: Path) -> None:
    target_path = resolve_frontier_file(xlsx_path)
    if not target_path.exists():
        logger.error(f"Frontier file not found at {target_path}")
        return

    logger.info(f"Loading Frontier catalog: {target_path}")
    # Header row is row 2 (index 1) in Frontier_Catalog.xlsx
    df_raw = pd.read_excel(target_path, sheet_name=0, header=1, dtype=str)
    df_raw.columns = [str(c).strip() for c in df_raw.columns]

    records: List[Dict[str, Any]] = []
    for _, row in df_raw.iterrows():
        raw_upc = normalize_upc(row.get("UPC", ""))
        item_num = str(row.get("Item Number", "") or "").strip().upper()
        brand = str(row.get("Brand", "") or "").strip().upper()
        title = str(row.get("Long Product Name", "") or "").strip()
        whls_price = parse_price(row.get("Whls Price", 0))
        srp = parse_price(row.get("SRP", 0))
        case_count = parse_int(row.get("Case Count", 1), default=1)

        if whls_price <= 0.25 or (not raw_upc and not item_num):
            continue

        # Normalize to 14-digit GTIN key for catalog_ingest_queue
        gtin14 = raw_upc.zfill(14) if raw_upc else f"MPN:{item_num}"
        records.append({
            "vendor": "FRONTIER CO-OP",
            "brand": brand,
            "mpn": item_num,
            "raw_upc": raw_upc,
            "gtin14": gtin14,
            "title": title[:180],
            "wholesale_cost": whls_price,
            "srp": srp,
            "case_count": case_count,
            "pack_qty": 1,  # Whls Price is per-unit wholesale price
        })

    if not records:
        logger.warning("No valid Frontier Co-op rows parsed.")
        return

    df_out = pd.DataFrame(records).drop_duplicates(subset=["gtin14"], keep="first")
    df_out.to_csv(OUT_CSV, index=False)
    shutil.copy2(OUT_CSV, INDEXED_CSV)
    try:
        df_out.to_parquet(NORM_PQ, index=False)
    except Exception as exc:
        logger.warning(f"Parquet export notice: {exc}")

    logger.info(f"Exported {len(df_out)} normalized Frontier Co-op SKUs -> {OUT_CSV}")

    if not os.path.exists(DB_PATH):
        logger.warning(f"DB not found at {DB_PATH}; skipping SQLite queue insert.")
        return

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    try:
        clean_bad_frontier_deals(conn)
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
        )
        now_iso = datetime.now(timezone.utc).isoformat()
        inserted = 0
        for r in df_out.to_dict("records"):
            inserted += safe_execute(
                conn,
                """
                INSERT OR IGNORE INTO catalog_ingest_queue
                (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, '', '', 0, 0, ?, ?)
                """,
                (
                    "FRONTIER CO-OP",
                    r["gtin14"],
                    r["raw_upc"],
                    r["mpn"],
                    r["title"],
                    r["wholesale_cost"],
                    r["pack_qty"],
                    now_iso,
                    now_iso,
                ),
                commit=False,
            )
        conn.commit()
        logger.info(f"Queued {inserted} new Frontier Co-op SKUs into catalog_ingest_queue.")
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest Frontier Co-op XLSX catalog safely")
    parser.add_argument(
        "--file",
        type=str,
        default=str(DEFAULT_XLSX),
        help="Path to Frontier_Catalog.xlsx",
    )
    args = parser.parse_args()
    ingest_frontier(Path(args.file))
