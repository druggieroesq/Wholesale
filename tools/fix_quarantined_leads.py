#!/usr/bin/env python3
"""
tools/fix_quarantined_leads.py (v1.0 — Zero-Token Quarantine Repair & UPC Backfill)
-------------------------------------------------------------------------------------
Safely repairs recoverable quarantined rows in SQLite `verified_deals`:
1. QUARANTINED_MISSING_UPC (primarily BCI):
   - Checks `indexed/bci_normalized.parquet` and SQLite `catalog_ingest_queue` for a valid
     11-14 digit UPC/GTIN by `asin` or cleaned `mpn`.
   - When a valid UPC is found and COGS / Buy Box >= 15%, backfills `upc` and promotes to `ACTIVE`.
2. QUARANTINED_PACK_CHECK (Sub-15% COGS):
   - Checks for explicit multi-pack counts in `title` (e.g. "4 Pack", "2-Pack", "Set of 6").
   - Only repairs if `wholesale_cost * pack_qty` lands cleanly inside 15% <= COGS/BB <= 75%
     and leaves net_profit >= $2.50.
   - Leaves genuinely corrupt prices (e.g., $1.55 single pie iron) quarantined to protect POs.
"""

import argparse
import logging
import os
import re
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Tuple

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

MIN_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))
MAX_REPAIRED_COGS_RATIO = 0.75
MIN_NET_PROFIT = 2.50

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] QuarantineFixer: %(message)s",
)
logger = logging.getLogger("QuarantineFixer")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"


def normalize_upc(val: object) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def clean_token(val: object) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(val or "").strip().upper())


def extract_pack_count(title: str) -> int:
    patterns = [
        r"(?:pack|set|box|case|bundle)\s+of\s+(\d+)\b",
        r"\b(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|pieces)\b",
    ]
    for pat in patterns:
        m = re.search(pat, title or "", re.I)
        if m:
            val = int(m.group(1))
            if 2 <= val <= 48:
                return val
    return 1


def load_upc_lookup(conn: sqlite3.Connection) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Returns (by_asin, by_vendor_mpn) maps containing only valid 12-14 digit UPCs."""
    by_asin: Dict[str, str] = {}
    by_mpn: Dict[str, str] = {}

    # 1. From SQLite catalog_ingest_queue
    try:
        rows = conn.execute("""
            SELECT UPPER(TRIM(COALESCE(vendor, ''))),
                   UPPER(TRIM(COALESCE(asin, ''))),
                   COALESCE(mpn, ''),
                   COALESCE(raw_upc, ''),
                   COALESCE(gtin14, '')
            FROM catalog_ingest_queue
        """).fetchall()
        for vendor, asin, mpn, raw_upc, gtin14 in rows:
            upc = normalize_upc(raw_upc) or normalize_upc(gtin14)
            if not upc:
                continue
            if len(asin) == 10 and asin not in by_asin:
                by_asin[asin] = upc
            mc = clean_token(mpn)
            if mc and (vendor, mc) not in by_mpn:
                by_mpn[f"{vendor}::{mc}"] = upc
    except Exception as exc:
        logger.warning("Could not read catalog_ingest_queue: %s", exc)

    # 2. From indexed/*_normalized.parquet
    for pq_path in sorted(INDEXED_DIR.glob("*_normalized.parquet")):
        try:
            df = pd.read_parquet(pq_path)
            for _, r in df.iterrows():
                upc = normalize_upc(r.get("upc") or r.get("upc_gtin14") or r.get("gtin14"))
                if not upc:
                    continue
                vendor = str(r.get("vendor") or "").strip().upper()
                asin = str(r.get("asin") or "").strip().upper()
                mpn = clean_token(r.get("mpn_clean") or r.get("clean_mpn") or r.get("mpn") or r.get("sku"))
                if len(asin) == 10 and asin not in by_asin:
                    by_asin[asin] = upc
                if vendor and mpn and f"{vendor}::{mpn}" not in by_mpn:
                    by_mpn[f"{vendor}::{mpn}"] = upc
        except Exception:
            continue

    return by_asin, by_mpn


def repair_quarantined(dry_run: bool = False) -> None:
    if not os.path.exists(DB_PATH):
        logger.error("Database not found at %s", DB_PATH)
        return

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    by_asin, by_mpn = load_upc_lookup(conn)
    logger.info("Loaded UPC lookup: %d by ASIN | %d by Vendor+MPN.", len(by_asin), len(by_mpn))

    now_iso = datetime.now(timezone.utc).isoformat()
    upc_promoted = 0
    pack_repaired = 0
    still_quarantined = 0

    # --- 1. Repair QUARANTINED_MISSING_UPC ---
    missing_rows = cur.execute("""
        SELECT asin, vendor, mpn, upc, wholesale_cost, buy_box_price, notes
        FROM verified_deals
        WHERE status = 'QUARANTINED_MISSING_UPC'
    """).fetchall()

    for r in missing_rows:
        asin = str(r["asin"] or "").strip().upper()
        vendor = str(r["vendor"] or "").strip().upper()
        mpn_c = clean_token(r["mpn"])
        cost = float(r["wholesale_cost"] or 0.0)
        bb = float(r["buy_box_price"] or 0.0)

        resolved_upc = (
            normalize_upc(r["upc"])
            or by_asin.get(asin, "")
            or (by_mpn.get(f"{vendor}::{mpn_c}", "") if mpn_c else "")
        )
        if not resolved_upc:
            still_quarantined += 1
            continue

        if bb > 0 and (cost / bb) < MIN_COGS_RATIO:
            still_quarantined += 1
            continue

        new_notes = str(r["notes"] or "").replace("[BCI: MISSING UPC - VERIFY BEFORE PO]", "[HAS UPC]").strip()
        if not dry_run:
            cur.execute("""
                UPDATE verified_deals
                SET upc = ?, status = 'ACTIVE', notes = ?, updated_at = ?
                WHERE asin = ?
            """, (resolved_upc, new_notes, now_iso, asin))
        upc_promoted += 1

    # --- 2. Repair QUARANTINED_PACK_CHECK (explicit title multi-pack multiplier only) ---
    pack_rows = cur.execute("""
        SELECT asin, vendor, title, upc, wholesale_cost, buy_box_price, monthly_velocity, notes
        FROM verified_deals
        WHERE status = 'QUARANTINED_PACK_CHECK'
    """).fetchall()

    for r in pack_rows:
        asin = str(r["asin"] or "").strip().upper()
        vendor = str(r["vendor"] or "").strip().upper()
        title = str(r["title"] or "")
        cost = float(r["wholesale_cost"] or 0.0)
        bb = float(r["buy_box_price"] or 0.0)
        vel = int(r["monthly_velocity"] or 0)

        if cost <= 0.05 or bb < 12.0:
            still_quarantined += 1
            continue

        pack_qty = extract_pack_count(title)
        if pack_qty <= 1:
            still_quarantined += 1
            continue

        adj_cost = round(cost * pack_qty, 2)
        ratio = adj_cost / bb
        if not (MIN_COGS_RATIO <= ratio <= MAX_REPAIRED_COGS_RATIO):
            still_quarantined += 1
            continue

        # Conservative FBA + referral fee estimate
        ref_fee = round(bb * 0.15, 2)
        fba_fee = round(min(7.50, max(3.68, bb * 0.15)), 2)
        net_profit = round(bb - ref_fee - fba_fee - adj_cost, 2)
        if net_profit < MIN_NET_PROFIT:
            still_quarantined += 1
            continue

        # BCI still requires valid UPC before promoting to ACTIVE
        got_upc = normalize_upc(r["upc"])
        if vendor == "BCI" and not got_upc:
            still_quarantined += 1
            continue

        roi_pct = round((net_profit / adj_cost) * 100.0, 2)
        monthly_pool = round(vel * net_profit, 2) if vel > 0 else 0.0
        note_prefix = f"[PACK REPAIRED: {pack_qty}x ${cost:.2f}=${adj_cost:.2f}] "
        new_notes = (note_prefix + str(r["notes"] or "")).strip()

        if not dry_run:
            cur.execute("""
                UPDATE verified_deals
                SET wholesale_cost = ?,
                    net_profit = ?,
                    roi_pct = ?,
                    roi_percent = ?,
                    monthly_profit_pool = ?,
                    status = 'ACTIVE',
                    notes = ?,
                    updated_at = ?
                WHERE asin = ?
            """, (adj_cost, net_profit, roi_pct, roi_pct, monthly_pool, new_notes, now_iso, asin))
        pack_repaired += 1

    if not dry_run:
        conn.commit()
    conn.close()

    mode = "DRY RUN" if dry_run else "APPLIED"
    logger.info(
        "[%s] Quarantine repair complete: %d promoted via UPC backfill | %d repaired via pack multiplier | %d left quarantined.",
        mode, upc_promoted, pack_repaired, still_quarantined,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Zero-token repair script for quarantined verified_deals leads.")
    parser.add_argument("--dry-run", action="store_true", help="Preview counts without modifying SQLite")
    args = parser.parse_args()
    repair_quarantined(dry_run=args.dry_run)
