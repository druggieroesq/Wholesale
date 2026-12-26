#!/usr/bin/env python3
"""
tools/ingest_frontier_catalog.py (v3.7 — Word-Boundary IP Shield + --run-pipeline Gate + Finalized Guard)
-----------------------------------------------------------------------------------------------------------
Upgrades in v3.7:
- Gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`, and
  `push_full_backlog_to_sheet.py` behind explicit `--run-pipeline` flag (prevents Keepa token contention).
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on `brand` only
  (removes raw substring matching against `title` to avoid false-positive drops).
- Adds `NOT LIKE '%FINALIZED%'` guard to `clean_bad_frontier_deals()`.
- Preserves v3.6 MPN-first `order_method`, `clean_title()`, 13->12 EAN->UPC normalization,
  canonical Parquet export, and `raw_upc` backfill.
"""

import argparse
import html as html_lib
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
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set

import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "FRONTIER CO-OP"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] FrontierIngest: %(message)s",
)
logger = logging.getLogger("FrontierIngest")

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
INDEXED_CSV = INDEXED_DIR / "Frontier_Catalog.csv"
NORM_CSV = INDEXED_DIR / "frontier_normalized.csv"
NORM_PQ = INDEXED_DIR / "frontier_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"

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


def clean_title(text: Any) -> str:
    t = html_lib.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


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


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    """v3.7: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in ("UNKNOWN", "GENERIC", "NA"):
        return False
    if b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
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
          AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
          AND ({like_clauses})
        """,
        params,
    )
    logger.info(f"Rejected {rejected} confirmed non-Frontier cross-brand mismatches.")
    return rejected


def ingest_frontier(xlsx_path: Path, skip_pipeline: bool = False, run_pipeline: bool = False) -> None:
    target_path = resolve_frontier_file(xlsx_path)
    if not target_path.exists():
        logger.error(f"Frontier file not found at {target_path}")
        return

    blocked = load_blocked_brands()
    logger.info(f"Loading Frontier catalog (v3.7): {target_path}")
    # Header row is row 2 (index 1) in Frontier_Catalog.xlsx
    df_raw = pd.read_excel(target_path, sheet_name=0, header=1, dtype=str)
    df_raw.columns = [str(c).strip() for c in df_raw.columns]

    records: List[Dict[str, Any]] = []
    for _, row in df_raw.iterrows():
        raw_upc = normalize_upc(row.get("UPC", ""))
        item_num = str(row.get("Item Number", "") or "").strip().upper()
        brand = norm_brand(row.get("Brand", ""))
        title = clean_title(row.get("Long Product Name", ""))
        whls_price = parse_price(row.get("Whls Price", 0))
        srp = parse_price(row.get("SRP", 0))
        case_count = parse_int(row.get("Case Count", 1), default=1)

        if whls_price <= 0.25 or (not raw_upc and not item_num):
            continue
        if is_blocked(brand, title, blocked):
            continue

        mpn_alnum = re.sub(r"[^A-Z0-9]", "", item_num)
        gtin14 = raw_upc.zfill(14) if raw_upc else f"MPN:{item_num}"
        order_method = "HAS_UPC" if raw_upc else "ORDER_BY_MPN"

        records.append({
            "vendor": VENDOR_NAME,
            "brand": brand,
            "sku": item_num,
            "mpn": item_num,
            "mpn_clean": mpn_alnum,
            "clean_mpn": mpn_alnum,
            "upc": raw_upc,
            "raw_upc": raw_upc,
            "upc_gtin14": raw_upc.zfill(14) if raw_upc else "",
            "gtin14": gtin14,
            "order_method": order_method,
            "title": title[:180],
            "wholesale_cost": whls_price,
            "unit_cost": whls_price,
            "case_cost": round(whls_price * case_count, 2),
            "srp": srp,
            "case_count": case_count,
            "case_qty": case_count,
            "pack_qty": 1,  # Whls Price is per-unit wholesale price
            "in_stock": "YES",
            "direct_url": "",
        })

    if not records:
        logger.warning("No valid IP-clean Frontier Co-op rows parsed.")
        return

    df_out = pd.DataFrame(records).drop_duplicates(subset=["gtin14"], keep="first")
    df_out.to_csv(OUT_CSV, index=False)
    shutil.copy2(OUT_CSV, INDEXED_CSV)
    df_out.to_csv(NORM_CSV, index=False)
    try:
        df_out.to_parquet(NORM_PQ, index=False)
    except Exception as exc:
        logger.warning(f"Parquet export notice: {exc}")

    has_any_upc = bool((df_out["upc"].astype(str).str.len() >= 11).any())
    logger.info(
        f"Exported {len(df_out)} normalized Frontier Co-op SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} "
        f"(has_upcs={has_any_upc})"
    )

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
        backfilled = 0
        for r in df_out.to_dict("records"):
            row_ins = safe_execute(
                conn,
                """
                INSERT OR IGNORE INTO catalog_ingest_queue
                (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, '', '', 0, 0, ?, ?)
                """,
                (
                    VENDOR_NAME,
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
            inserted += row_ins
            if row_ins == 0 and r["raw_upc"]:
                backfilled += safe_execute(
                    conn,
                    """
                    UPDATE catalog_ingest_queue
                    SET raw_upc = ?, updated_at = ?
                    WHERE vendor = ? AND gtin14 = ? AND (raw_upc IS NULL OR LENGTH(TRIM(raw_upc)) < 11)
                    """,
                    (r["raw_upc"], now_iso, VENDOR_NAME, r["gtin14"]),
                    commit=False,
                )
        conn.commit()
        logger.info(
            f"Queued {inserted} new Frontier Co-op SKUs into catalog_ingest_queue (backfilled {backfilled} raw_upc)."
        )
    finally:
        conn.close()

    if run_pipeline and not skip_pipeline and len(df_out) > 0:
        pipeline_cmds: List[List[str]] = []
        if has_any_upc:
            pipeline_cmds.append([
                sys.executable,
                str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                "--vendors", VENDOR_NAME,
                "--max-rows", "15000",
            ])
        pipeline_cmds.extend([
            [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
            [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
        ])
        for cmd in pipeline_cmds:
            if Path(cmd[1]).exists():
                subprocess.run(cmd, check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest Frontier Co-op XLSX catalog safely (v3.7)")
    parser.add_argument(
        "--file",
        type=str,
        default=str(DEFAULT_XLSX),
        help="Path to Frontier_Catalog.xlsx",
    )
    parser.add_argument("--skip-pipeline", action="store_true", help="Only ingest/enqueue (skip matcher & sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and sheet backlog push")
    args = parser.parse_args()
    ingest_frontier(Path(args.file), skip_pipeline=args.skip_pipeline, run_pipeline=args.run_pipeline)
