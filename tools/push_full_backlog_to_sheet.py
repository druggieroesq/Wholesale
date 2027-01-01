#!/usr/bin/env python3
"""
tools/push_full_backlog_to_sheet.py (v20.89 — Webhook Ack Fix + load_dotenv + --dry-run)
----------------------------------------------------------------------------------------
Upgrades in v20.89:
- Calls `load_dotenv(ROOT_DIR / ".env", override=True)` so `GOOGLE_SHEETS_WEBHOOK_URL` /
  `SHEET_WEBHOOK_URL` are always loaded properly instead of silently hitting the fallback URL.
- Fixes `post_batch_with_retry()` acceptance check: accepts `status in ("ok", "success")`
  (or `ok=True` / `success=True`) even when Apps Script does not echo back `"action"`.
- Logs which webhook URL is targeted and adds a `--dry-run` flag to inspect exact per-vendor
  counts collected from `hunter_engine.db` without posting to Google Sheets.
- Preserves v20.88 word-boundary blocklist, safe quarantine guards, COGS >= 15% chokepoint,
  and webhook locking.
"""

import argparse
import fcntl
import json
import math
import os
import random
import re
import sqlite3
import sys
import time
import unicodedata
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=True)

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
IP_BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
WEBHOOK_URL = (
    os.getenv("GOOGLE_SHEETS_WEBHOOK_URL")
    or os.getenv("SHEET_WEBHOOK_URL")
    or os.getenv("BUY_LIST_WEBHOOK_URL")
    or "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
).strip()

PROCESS_LOCK = Path("/tmp/push_full_backlog.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

EXCLUDED_STATUSES = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "BCI_RESTRICTED",
    "BCI_OOS_DISCONTINUED",
    "LOW_VELOCITY_PRUNED",
    "PO #1 FINALIZED",
    "DISMISSED",
    "PRIVATE_LABEL_TRAP",
    "NO_CATALOG_MATCH",
    "UNMAPPED_CANDIDATE",
    "FILTERED",
    "QUARANTINED_PACK_CHECK",
    "QUARANTINED_MISSING_UPC",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "NEEDS_UPC_AUDIT",
    "NEEDS_PACK_AUDIT",
)

PRESERVED_AUDIT_STATUSES = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "BCI_RESTRICTED",
    "BCI_OOS_DISCONTINUED",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "LOW_VELOCITY_PRUNED",
    "DISMISSED",
)

EXCLUDED_VENDOR_TOKENS = ("UNMAPPED", "CONTOUR", "TARGET BRAND", "UNKNOWN", "NONE", "MODELED", "ZORO", "MIDLAND")

VERIFIED_VENDOR_TOKENS = (
    "GRAINGER", "MOTION", "BCI", "EE DIST", "EEDIST",
    "FRONTIER", "ATLANTIC", "JB TOOL", "JB", "PETEDGE",
    "GLOBAL INDUSTRIAL", "MARLO", "MSC", "FERGUSON",
    "FASTENAL", "IMPERIAL", "AFFIRMA", "CONTAR", "PRIME NATIONAL",
    "LOLLICUP", "CLEARBRAND", "WAWAK", "WEINERS",
)

# Only these distributors require a valid UPC/GTIN to push to the sheet
UPC_REQUIRED_VENDORS: Set[str] = {"BCI"}

MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))


def has_valid_upc(val: Any) -> bool:
    digits = re.sub(r"\D", "", str(val or ""))
    return len(digits) >= 11 and len(set(digits)) > 1


def normalize_ungated(raw_val: Any, fallback_val: Any = None) -> str:
    for v in (raw_val, fallback_val):
        s = str(v or "").strip().upper()
        if s in ("YES", "Y", "TRUE", "1", "UNGATED", "APPROVED", "OPEN", "ELIGIBLE"):
            return "YES"
    return "NO"


def dedupe_notes(raw_notes: Any) -> str:
    """Deduplicates repeated pipe-delimited notes and repeated bracketed tags."""
    s = str(raw_notes or "").strip()
    if not s:
        return ""

    tag = "[LOW SCORE - MANUAL MATCH: Verify Size/Pack]"
    if s.count(tag) > 1:
        parts = [p.strip() for p in s.split("|") if p.strip()]
        seen_tag = False
        cleaned: List[str] = []
        for p in parts:
            if tag in p:
                if seen_tag:
                    continue
                seen_tag = True
            cleaned.append(p)
        s = " | ".join(cleaned)

    seen: Set[str] = set()
    out: List[str] = []
    for seg in s.split("|"):
        norm = re.sub(r"\s+", " ", seg).strip()
        key = norm.upper()
        if norm and key not in seen:
            seen.add(key)
            out.append(norm)
    return " | ".join(out)[:500]


def _suggest_vendor_for_unmapped(brand: str, category: str, title: str) -> str:
    txt = f"{brand} {category} {title}".upper()
    rules = [
        ("MOTION INDUSTRIES", ("BEARING", "VALVE", "PUMP", "BELT", "SEAL", "COUPLING", "HYDRAULIC", "PNEUMATIC")),
        ("MSC DIRECT", ("END MILL", "DRILL BIT", "CALIPER", "MICROMETER", "TAP", "DIE", "CARBIDE", "MACHIN")),
        ("FASTENAL", ("BOLT", "SCREW", "HEX NUT", "WASHER", "FASTENER", "ANCHOR", "THREAD")),
        ("FERGUSON", ("FAUCET", "PLUMBING", "PIPE", "TOILET", "SHOWER", "FLANGE", "PV", "COPPER")),
        ("GRAINGER", ("SAFETY", "GLOVE", "RESPIRATOR", "EXTINGUISHER", "LOCKOUT", "PPE")),
        ("JB TOOLS", ("SOCKET", "WRENCH", "RATCHET", "TORQUE", "OBD", "SCANNER", "DIAGNOSTIC", "AUTOMOTIVE")),
        ("IMPERIAL DADE", ("JANITOR", "TRASH BAG", "CAN LINER", "MOP", "DISINFECT", "SANITIZ", "PAPER TOWEL")),
        ("LOLLICUPSTORE", ("CUP", "LID", "STRAW", "BOBA", "SYRUP", "TAKEOUT", "PORTION", "NAPKIN")),
        ("ATLANTIC SPICE", ("SPICE", "HERB", "SEASONING", "PEPPER", "CINNAMON", "TEA", "OREGANO", "PAPRIKA")),
        ("FRONTIER CO-OP", ("ORGANIC", "BOTANICAL", "ESSENTIAL OIL", "BULK HERB")),
        ("MARLO BEAUTY SUPPLY", ("SHAMPOO", "CONDITIONER", "CLIPPER", "TRIMMER", "SALON", "WAX", "GEL POLISH", "NAIL")),
        ("PETEDGE", ("DOG", "CAT", "PET", "GROOM", "LEASH", "COLLAR", "CLIPPER BLADE", "KENNEL")),
        ("WAWAK", ("SEWING", "ZIPPER", "THREAD", "BUTTON", "TAILOR", "BOBBIN", "SCISSOR", "SNAP")),
        ("WEINERS LTD", ("APPAREL", "SOCK", "UNDERWEAR", "THERMAL", "GLOVE", "BEANIE", "BLANKET")),
    ]
    for vendor, kws in rules:
        if any(k in txt for k in kws):
            return vendor
    return "OPEN WHOLESALE SEARCH"


def is_verified_vendor(vendor: Any) -> bool:
    v = str(vendor or "").strip().upper()
    if not v or any(bad in v for bad in EXCLUDED_VENDOR_TOKENS):
        return False
    return any(tok in v for tok in VERIFIED_VENDOR_TOKENS)


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_brand(b) for b in raw if isinstance(b, str) and b.strip()}
            elif isinstance(raw, dict):
                blocked |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if b}
                blocked |= {norm_brand(b) for b in raw.get("blocked_brands", []) if b}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry.strip():
                        blocked.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(norm_brand(entry.get("brand", "")))
        except Exception:
            pass
    return {b for b in blocked if b}


def is_brand_blocked(brand: Any, blocked: Set[str]) -> bool:
    """v20.88+: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b:
        return False
    if b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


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


def _ensure_tables_and_columns() -> None:
    def _migrate(conn: sqlite3.Connection) -> None:
        for tbl in ("verified_deals", "candidate_cache"):
            cols = _table_columns(conn, tbl)
            if cols and "sheet_synced" not in cols:
                conn.execute(f"ALTER TABLE {tbl} ADD COLUMN sheet_synced INTEGER DEFAULT 0")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS reverify_queue (
                asin TEXT PRIMARY KEY,
                vendor TEXT,
                brand TEXT,
                title TEXT,
                vendor_sku TEXT,
                upc TEXT,
                mpn TEXT,
                buy_box_price REAL,
                wholesale_cost REAL,
                cogs_ratio REAL,
                reason TEXT,
                flagged_at TEXT,
                resolved INTEGER DEFAULT 0
            )
        """)

    try:
        execute_write_with_retry(DB_PATH, _migrate, max_retries=6)
    except Exception:
        pass


def quarantine_leads(flagged: List[Dict[str, Any]]) -> None:
    if not flagged:
        return
    now_iso = datetime.now(timezone.utc).isoformat()
    preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_AUDIT_STATUSES)

    def _write(conn: sqlite3.Connection) -> None:
        has_status = "status" in _table_columns(conn, "verified_deals")
        for item in flagged:
            conn.execute("""
                INSERT OR REPLACE INTO reverify_queue
                (asin, vendor, brand, title, vendor_sku, upc, mpn, buy_box_price, wholesale_cost, cogs_ratio, reason, flagged_at, resolved)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
            """, (
                item["asin"],
                item["vendor"],
                item["brand"],
                item["title"][:180],
                item["vendor_sku"],
                item["upc"],
                item["mpn"],
                item["buy_box_price"],
                item["wholesale_cost"],
                item["cogs_ratio"],
                item["reason"],
                now_iso,
            ))
            if has_status:
                q_status = item.get("quarantine_status", "QUARANTINED_PACK_CHECK")
                conn.execute(
                    f"""
                    UPDATE verified_deals
                    SET status = ?, sheet_synced = 0
                    WHERE asin = ?
                      AND COALESCE(status, '') NOT IN ({preserved_sql})
                      AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
                    """,
                    (q_status, item["asin"]),
                )

    try:
        execute_write_with_retry(DB_PATH, _write, max_retries=6)
    except Exception as exc:
        print(f"  [WARN] Could not persist reverify_queue batch: {exc}", flush=True)


def sync_blocklist_to_sheet(blocked: Set[str]) -> None:
    if not blocked or not WEBHOOK_URL:
        return
    payload = {
        "action": "SYNC_BLOCKLIST",
        "brands": sorted(list(blocked)),
    }
    lock_fd = None
    try:
        lock_fd = open(WEBHOOK_LOCK, "w")
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        resp = requests.post(WEBHOOK_URL, json=payload, timeout=35, allow_redirects=True)
        print(f"[INFO] Synced {len(blocked):,} IP-blocked brands to Apps Script (HTTP {resp.status_code}).", flush=True)
    except Exception as exc:
        print(f"[WARN] SYNC_BLOCKLIST failed: {exc}", flush=True)
    finally:
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
                lock_fd.close()
            except Exception:
                pass


def collect_backlog_leads(
    conn: Optional[sqlite3.Connection] = None,
    max_modeled: int = 30000,
    reset_sync: bool = False,
    blocked_brands: Optional[Set[str]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    owns_conn = conn is None
    if owns_conn:
        conn = get_ro_connection()
    conn.row_factory = sqlite3.Row

    blocked = blocked_brands if blocked_brands is not None else load_blocked_brands()
    leads: List[Dict[str, Any]] = []
    quarantined: List[Dict[str, Any]] = []
    seen_asins = set()
    blocked_skipped = 0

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

            brand = str(d.get("brand") or "").strip()
            if is_brand_blocked(brand, blocked):
                blocked_skipped += 1
                continue

            vendor = str(d.get("vendor") or d.get("distributor") or "").strip()
            if not is_verified_vendor(vendor):
                continue

            bb = float(d.get("buy_box_price") or d.get("current_bb") or 0.0)
            ws = float(d.get("wholesale_cost") or d.get("landed_bundle_cogs") or d.get("cost") or 0.0)
            if bb <= 0 or ws <= 0 or ws >= bb:
                continue

            vendor_sku = str(d.get("vendor_sku") or d.get("sku") or "").strip()
            upc = str(d.get("upc") or "").strip()
            mpn = str(d.get("mpn") or "").strip()
            notes = dedupe_notes(d.get("notes") or "")
            status = str(d.get("status") or "")
            cogs_ratio = round(ws / bb, 4) if bb > 0 else 0.0
            vendor_up = vendor.upper()

            flag_reason = ""
            q_status = "QUARANTINED_PACK_CHECK"
            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                flag_reason = f"Sub-15% COGS ({cogs_ratio * 100:.1f}%) — Pack Check Required"
            elif "PACK CHECK" in notes.upper() or "SUB-15%" in notes.upper() or "PACK CHECK" in status.upper():
                flag_reason = "Flagged Pack Check Mismatch"
            elif vendor_up in UPC_REQUIRED_VENDORS and not has_valid_upc(upc):
                flag_reason = "BCI Missing Valid UPC — Required Before PO"
                q_status = "QUARANTINED_MISSING_UPC"

            if flag_reason:
                quarantined.append({
                    "asin": asin,
                    "vendor": vendor,
                    "brand": brand,
                    "title": str(d.get("title") or ""),
                    "vendor_sku": vendor_sku,
                    "upc": upc,
                    "mpn": mpn,
                    "buy_box_price": bb,
                    "wholesale_cost": ws,
                    "cogs_ratio": cogs_ratio,
                    "reason": flag_reason,
                    "quarantine_status": q_status,
                })
                seen_asins.add(asin)
                continue

            if has_valid_upc(upc):
                if "[HAS UPC]" not in notes.upper():
                    notes = dedupe_notes(f"[HAS UPC] | {notes}" if notes else "[HAS UPC]")
            elif vendor_up not in UPC_REQUIRED_VENDORS:
                if "[ORDER BY MPN]" not in notes.upper():
                    notes = dedupe_notes(f"[ORDER BY MPN] | {notes}" if notes else "[ORDER BY MPN]")

            seen_asins.add(asin)
            leads.append({
                "asin": asin,
                "title": d.get("title") or "",
                "brand": brand,
                "category": d.get("category") or "",
                "vendor": vendor,
                "vendor_sku": vendor_sku,
                "upc": upc,
                "mpn": mpn,
                "cost_source": d.get("cost_source") or "CATALOG_EXACT",
                "is_ungated": normalize_ungated(d.get("is_ungated"), d.get("gating_status")),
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
                "notes": notes,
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
            brand = str(d.get("brand") or "").strip()
            if is_brand_blocked(brand, blocked):
                blocked_skipped += 1
                continue
            bb = float(d.get("current_bb") or d.get("avg90_bb") or 0.0)
            if bb < 9.50:
                continue
            est_ws = round(bb * 0.40, 2)
            upc_val = str(d.get("upc") or "").strip()
            suggested_vendor = _suggest_vendor_for_unmapped(brand, d.get("category") or "", d.get("title") or "")
            seen_asins.add(asin)
            leads.append({
                "asin": asin,
                "title": d.get("title") or "",
                "brand": brand,
                "category": d.get("category") or "",
                "vendor": "Unmapped (Needs Catalog Match)",
                "vendor_sku": "",
                "upc": upc_val,
                "mpn": str(d.get("mpn") or "").strip(),
                "cost_source": "MODELED_ESTIMATE",
                "is_ungated": normalize_ungated(d.get("is_ungated"), d.get("gating_status")),
                "pack_count": int(d.get("pack_count") or 1),
                "buy_box_price": bb,
                "avg90_bb": float(d.get("avg90_bb") or bb),
                "wholesale_cost": est_ws,
                "monthly_velocity": int(d.get("monthly_sold") or 0),
                "drops_90": int(d.get("drops_90") or 0),
                "competitive_fba": int(d.get("fba_sellers") if d.get("fba_sellers") is not None else 0),
                "total_sellers": int(d.get("num_sellers") or 2),
                "sales_rank": int(d.get("sales_rank") or d.get("rank") or 0),
                "confidence_tier": f"[UNMAPPED — SUGGEST: {suggested_vendor}]",
                "notes": f"Suggested Source: {suggested_vendor} | UPC: {upc_val or 'N/A'}",
                "status": "Candidate Cache Target (Modeled Estimate)",
                "_source_table": "candidate_cache",
            })

    if owns_conn:
        conn.close()
    if blocked_skipped:
        print(f"[INFO] Chokepoint blocked {blocked_skipped:,} IP-restricted brand rows before push.", flush=True)
    return leads, quarantined


def mark_batch_synced(batch: List[Dict[str, Any]]) -> None:
    vd_asins = [x["asin"] for x in batch if x.get("_source_table") == "verified_deals"]
    cc_asins = [x["asin"] for x in batch if x.get("_source_table") == "candidate_cache"]
    if not vd_asins and not cc_asins:
        return
    preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_AUDIT_STATUSES)

    def _update(conn: sqlite3.Connection) -> None:
        if vd_asins and "sheet_synced" in _table_columns(conn, "verified_deals"):
            q = ",".join("?" for _ in vd_asins)
            conn.execute(
                f"UPDATE verified_deals SET sheet_synced = 1 WHERE asin IN ({q}) AND COALESCE(status, '') NOT IN ({preserved_sql})",
                vd_asins,
            )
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
                    print(f"  [WARN] Non-JSON Apps Script response (attempt {attempt + 1}/{max_retries}): {resp.text[:160]}", flush=True)
                    data = {}

                status_ok = str(data.get("status") or "").lower() in ("ok", "success") or data.get("ok") is True or data.get("success") is True
                if status_ok:
                    mark_batch_synced(batch)
                    return True

                msg = str(data.get("message") or data.get("error") or resp.text[:160])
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
    parser = argparse.ArgumentParser(description="Stream backlog leads to Google Sheets safely (v20.89).")
    parser.add_argument("--batch-size", type=int, default=75)
    parser.add_argument("--max-modeled", type=int, default=30000)
    parser.add_argument("--reset-sync", action="store_true")
    parser.add_argument("--purge-sheet", action="store_true")
    parser.add_argument("--sync-blocklist", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="Inspect collected per-vendor counts without pushing to Sheets")
    args = parser.parse_args()

    print(f"[INFO] Target webhook URL: {WEBHOOK_URL[:72]}...", flush=True)

    proc_fd = open(PROCESS_LOCK, "w")
    try:
        fcntl.flock(proc_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[INFO] Another push_full_backlog_to_sheet.py instance is already running; exiting.", flush=True)
        return

    try:
        _ensure_tables_and_columns()
        blocked = load_blocked_brands()

        if not args.dry_run and (args.sync_blocklist or args.reset_sync or args.purge_sheet):
            sync_blocklist_to_sheet(blocked)

        leads, quarantined = collect_backlog_leads(
            max_modeled=args.max_modeled,
            reset_sync=args.reset_sync,
            blocked_brands=blocked,
        )

        if quarantined and not args.dry_run:
            quarantine_leads(quarantined)
            print(f"[INFO] Quarantined {len(quarantined):,} Sub-15% COGS / Pack-Check / BCI-UPC leads into reverify_queue.", flush=True)

        total = len(leads)
        verified_cnt = sum(1 for l in leads if is_verified_vendor(l.get("vendor")))
        print(
            f"[INFO] Collected {total:,} clean leads ({verified_cnt:,} verified/discovery, {total - verified_cnt:,} modeled | {len(quarantined):,} quarantined).",
            flush=True,
        )

        if args.dry_run:
            counts = Counter(str(l.get("vendor") or "UNKNOWN") for l in leads)
            print("[DRY-RUN] Leads collected by vendor:")
            for v, c in counts.most_common():
                print(f"  {v}: {c:,}")
            return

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

        print(f"[DONE] Streamed {pushed:,}/{total:,} clean leads to Google Sheets.", flush=True)
    finally:
        try:
            fcntl.flock(proc_fd, fcntl.LOCK_UN)
            proc_fd.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
