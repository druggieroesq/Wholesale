#!/usr/bin/env python3
"""
tools/push_full_backlog_to_sheet.py (v20.81 — Lock-Free Read-Only Collector + Explicit Lock-Timeout Retry)
Streams verified_deals and modeled candidate_cache leads to Google Sheets via Code.gs v20.81
without holding SQLite write locks or triggering per-batch 21-tab rebuild timeouts.
"""
import argparse
import fcntl
import json
import math
import os
import random
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import requests

DB_PATH = os.getenv("DB_PATH", "/app/data/hunter_engine.db")
WEBHOOK_URL = (
    os.getenv("SHEET_WEBHOOK_URL")
    or os.getenv("BUY_LIST_WEBHOOK_URL")
    or "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
)

PROCESS_LOCK = Path("/tmp/push_full_backlog.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

EXCLUDED_STATUSES = (
    "REJECTED",
    "BLOCKED_IP_BRAND",
    "DISMISSED",
    "PRIVATE_LABEL_TRAP",
    "NO_CATALOG_MATCH",
    "UNMAPPED_CANDIDATE",
    "FILTERED",
)

VERIFIED_VENDOR_TOKENS = (
    "ZORO", "GRAINGER", "MOTION", "BCI", "EE DIST", "EEDIST",
    "FRONTIER", "ATLANTIC", "JB TOOL", "JB", "PETEDGE",
    "GLOBAL INDUSTRIAL", "MARLO", "MSC", "MIDLAND", "FERGUSON",
    "FASTENAL", "IMPERIAL", "AFFIRMA", "CONTAR", "PRIME NATIONAL",
    "LOLLICUP", "CLEARBRAND",
)


def is_verified_vendor(vendor: Any) -> bool:
    v = str(vendor or "").strip().upper()
    if not v or any(bad in v for bad in ("UNMAPPED", "CONTOUR", "TARGET BRAND", "UNKNOWN", "NONE", "MODELED")):
        return False
    return any(tok in v for tok in VERIFIED_VENDOR_TOKENS)


def get_ro_connection(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=15.0)
    conn.row_factory = sqlite3.Row
    return conn


def execute_write_with_retry(
    db_path: str,
    fn: Callable[[sqlite3.Connection], Any],
    max_retries: int = 12,
) -> Any:
    for attempt in range(max_retries):
        conn = None
        try:
            conn = sqlite3.connect(db_path, timeout=10.0)
            conn.execute("PRAGMA busy_timeout = 8000;")
            res = fn(conn)
            conn.commit()
            return res
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < max_retries - 1:
                time.sleep(0.4 * (attempt + 1) + random.uniform(0.1, 0.5))
                continue
            raise
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def _table_columns(conn: sqlite3.Connection, table: str) -> set:
    try:
        rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
        return {r[1] for r in rows}
    except Exception:
        return set()


def _ensure_sync_columns() -> None:
    def _migrate(conn: sqlite3.Connection) -> None:
        for tbl in ("verified_deals", "candidate_cache"):
            cols = _table_columns(conn, tbl)
            if cols and "sheet_synced" not in cols:
                conn.execute(f"ALTER TABLE {tbl} ADD COLUMN sheet_synced INTEGER DEFAULT 0")

    try:
        execute_write_with_retry(DB_PATH, _migrate, max_retries=6)
    except Exception:
        pass


def collect_backlog_leads(
    conn: Optional[sqlite3.Connection] = None,
    max_modeled: int = 30000,
    reset_sync: bool = False,
) -> List[Dict[str, Any]]:
    owns_conn = conn is None
    if owns_conn:
        conn = get_ro_connection()
    conn.row_factory = sqlite3.Row

    leads: List[Dict[str, Any]] = []
    seen_asins = set()

    # 1. Verified & Distributor Discovery Deals
    vd_cols = _table_columns(conn, "verified_deals")
    if vd_cols:
        sync_clause = "" if (reset_sync or "sheet_synced" not in vd_cols) else "AND COALESCE(sheet_synced, 0) = 0"
        placeholders = ",".join("?" for _ in EXCLUDED_STATUSES)
        sql = f"""
            SELECT * FROM verified_deals
            WHERE COALESCE(status, 'NEW') NOT IN ({placeholders})
            {sync_clause}
            ORDER BY COALESCE(roi_percent, 0) DESC, COALESCE(monthly_profit_pool, 0) DESC
        """
        for row in conn.execute(sql, EXCLUDED_STATUSES).fetchall():
            d = dict(row)
            asin = str(d.get("asin") or "").strip().upper()
            if len(asin) != 10 or asin in seen_asins:
                continue
            vendor = str(d.get("vendor") or d.get("distributor") or "").strip()
            if not is_verified_vendor(vendor):
                continue
            bb = float(d.get("buy_box_price") or d.get("current_bb") or 0.0)
            ws = float(d.get("wholesale_cost") or d.get("landed_bundle_cogs") or d.get("cost") or 0.0)
            if bb <= 0 or ws <= 0 or ws >= bb:
                continue
            seen_asins.add(asin)
            leads.append({
                "asin": asin,
                "title": d.get("title") or "",
                "brand": d.get("brand") or "",
                "category": d.get("category") or "",
                "vendor": vendor,
                "cost_source": d.get("cost_source") or "CATALOG_EXACT",
                "is_ungated": d.get("is_ungated") or "NO",
                "pack_count": int(d.get("pack_count") or d.get("target_amazon_pack") or 1),
                "buy_box_price": bb,
                "wholesale_cost": ws,
                "net_profit": float(d.get("net_profit") or 0.0),
                "roi_percent": float(d.get("roi_percent") or 0.0),
                "monthly_velocity": int(d.get("monthly_velocity") or d.get("monthly_sold") or 0),
                "competitive_fba": int(d.get("competitive_fba") if d.get("competitive_fba") is not None else (d.get("fba_sellers") or 0)),
                "fbm_sellers": int(d.get("fbm_sellers") or 0),
                "total_sellers": int(d.get("total_sellers") or d.get("num_sellers") or 2),
                "sales_rank": int(d.get("sales_rank") or d.get("rank") or 0),
                "days_to_fba": int(d.get("days_to_fba") or 9),
                "confidence_tier": d.get("confidence_tier") or "",
                "prep_instruction": d.get("prep_instruction") or "",
                "notes": d.get("notes") or "",
                "is_hazmat": d.get("is_hazmat") or "NO",
                "_source_table": "verified_deals",
            })

    # 2. Modeled Candidate Cache Targets
    cc_cols = _table_columns(conn, "candidate_cache")
    if cc_cols and max_modeled > 0:
        sync_clause = "" if (reset_sync or "sheet_synced" not in cc_cols) else "AND COALESCE(sheet_synced, 0) = 0"
        sql_cc = f"""
            SELECT * FROM candidate_cache
            WHERE COALESCE(current_bb, avg90_bb, 0) >= 9.50
              AND COALESCE(num_sellers, 0) >= 2
              AND (COALESCE(monthly_sold, 0) >= 15 OR COALESCE(drops_90, 0) >= 45)
              {sync_clause}
            ORDER BY COALESCE(monthly_sold, 0) DESC, COALESCE(current_bb, avg90_bb, 0) DESC
            LIMIT ?
        """
        for row in conn.execute(sql_cc, (max_modeled,)).fetchall():
            d = dict(row)
            asin = str(d.get("asin") or "").strip().upper()
            if len(asin) != 10 or asin in seen_asins:
                continue
            bb = float(d.get("current_bb") or d.get("avg90_bb") or 0.0)
            if bb < 9.50:
                continue
            est_ws = round(bb * 0.40, 2)
            seen_asins.add(asin)
            leads.append({
                "asin": asin,
                "title": d.get("title") or "",
                "brand": d.get("brand") or "",
                "category": d.get("category") or "",
                "vendor": "Unmapped (Needs Catalog Match)",
                "cost_source": "MODELED_ESTIMATE",
                "is_ungated": d.get("is_ungated") or "NO",
                "pack_count": int(d.get("pack_count") or 1),
                "buy_box_price": bb,
                "avg90_bb": float(d.get("avg90_bb") or bb),
                "wholesale_cost": est_ws,
                "monthly_velocity": int(d.get("monthly_sold") or 0),
                "drops_90": int(d.get("drops_90") or 0),
                "competitive_fba": int(d.get("fba_sellers") if d.get("fba_sellers") is not None else 0),
                "total_sellers": int(d.get("num_sellers") or 2),
                "sales_rank": int(d.get("sales_rank") or d.get("rank") or 0),
                "confidence_tier": "[CANDIDATE — NEEDS CATALOG MATCH]",
                "status": "Candidate Cache Target (Modeled Estimate)",
                "_source_table": "candidate_cache",
            })

    if owns_conn:
        conn.close()
    return leads


def mark_batch_synced(batch: List[Dict[str, Any]]) -> None:
    vd_asins = [x["asin"] for x in batch if x.get("_source_table") == "verified_deals"]
    cc_asins = [x["asin"] for x in batch if x.get("_source_table") == "candidate_cache"]
    if not vd_asins and not cc_asins:
        return

    def _update(conn: sqlite3.Connection) -> None:
        if vd_asins and "sheet_synced" in _table_columns(conn, "verified_deals"):
            q = ",".join("?" for _ in vd_asins)
            conn.execute(f"UPDATE verified_deals SET sheet_synced = 1 WHERE asin IN ({q})", vd_asins)
        if cc_asins and "sheet_synced" in _table_columns(conn, "candidate_cache"):
            q = ",".join("?" for _ in cc_asins)
            conn.execute(f"UPDATE candidate_cache SET sheet_synced = 1 WHERE asin IN ({q})", cc_asins)

    try:
        execute_write_with_retry(DB_PATH, _update, max_retries=5)
    except Exception:
        pass


def post_batch_with_retry(
    batch: List[Dict[str, Any]],
    is_last: bool = False,
    replace_existing: bool = False,
    max_retries: int = 8,
) -> bool:
    clean_leads = [{k: v for k, v in item.items() if not k.startswith("_")} for item in batch]
    payload = {
        "action": "APPEND_LEADS",
        "leads": clean_leads,
        "skip_sync": not is_last,
        "force_sync": bool(is_last),
        "replace_existing": bool(replace_existing),
    }

    for attempt in range(max_retries):
        lock_fd = None
        try:
            lock_fd = open(WEBHOOK_LOCK, "w")
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            resp = requests.post(
                WEBHOOK_URL,
                json=payload,
                timeout=65 if is_last else 40,
                allow_redirects=True,
            )
            if resp.status_code != 200:
                print(f"  [WARN] HTTP {resp.status_code} on batch (attempt {attempt + 1}/{max_retries})", flush=True)
            else:
                try:
                    data = resp.json()
                except Exception:
                    print(f"  [WARN] Non-JSON Apps Script response (attempt {attempt + 1}/{max_retries})", flush=True)
                    data = {}

                if data.get("status") in ("ok", "success") and data.get("action"):
                    mark_batch_synced(batch)
                    return True

                msg = str(data.get("message") or resp.text[:160])
                print(f"  [WARN] Apps Script rejected batch: {msg} (attempt {attempt + 1}/{max_retries})", flush=True)
        except Exception as exc:
            print(f"  [WARN] Request error: {exc} (attempt {attempt + 1}/{max_retries})", flush=True)
        finally:
            if lock_fd is not None:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    lock_fd.close()
                except Exception:
                    pass

        backoff = min(25.0, (2.5 * (attempt + 1)) + random.uniform(0.5, 2.0))
        time.sleep(backoff)

    return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream backlog leads to Google Sheets safely.")
    parser.add_argument("--batch-size", type=int, default=75)
    parser.add_argument("--max-modeled", type=int, default=30000)
    parser.add_argument("--reset-sync", action="store_true")
    parser.add_argument("--purge-sheet", action="store_true")
    args = parser.parse_args()

    proc_fd = open(PROCESS_LOCK, "w")
    try:
        fcntl.flock(proc_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[INFO] Another push_full_backlog_to_sheet.py instance is already running; exiting.", flush=True)
        return

    try:
        _ensure_sync_columns()
        leads = collect_backlog_leads(max_modeled=args.max_modeled, reset_sync=args.reset_sync)
        total = len(leads)
        verified_cnt = sum(1 for l in leads if is_verified_vendor(l.get("vendor")))
        print(
            f"[INFO] Collected {total:,} leads ({verified_cnt:,} verified/discovery, {total - verified_cnt:,} modeled).",
            flush=True,
        )
        if total == 0:
            print("[DONE] No unsynced leads to push.", flush=True)
            return

        bs = max(10, args.batch_size)
        total_batches = math.ceil(total / bs)
        pushed = 0

        for i in range(0, total, bs):
            batch = leads[i : i + bs]
            bnum = (i // bs) + 1
            is_last = (i + bs) >= total
            ok = post_batch_with_retry(
                batch,
                is_last=is_last,
                replace_existing=(args.purge_sheet and i == 0),
            )
            if ok:
                pushed += len(batch)
                print(f"  [OK] Batch {bnum}/{total_batches} synced ({pushed:,}/{total:,} leads)", flush=True)
            else:
                print(f"  [ERR] Batch {bnum}/{total_batches} failed after retries.", flush=True)
            time.sleep(1.2)

        print(f"[DONE] Streamed {pushed:,}/{total:,} leads to Google Sheets.", flush=True)
    finally:
        try:
            fcntl.flock(proc_fd, fcntl.LOCK_UN)
            proc_fd.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
