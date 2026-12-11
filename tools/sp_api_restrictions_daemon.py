#!/usr/bin/env python3
"""
tools/sp_api_restrictions_daemon.py
-----------------------------------
SP-API Brand Gating & Restrictions Daemon (v1.4 — Single-Instance + Shared Webhook Lock)
- Enforces single-instance execution via `/tmp/sp_api_restrictions.lock` so duplicate daemons
  never spawn or collide.
- Coordinates all Google Apps Script `UPDATE_GATING_STATUS` webhooks through the shared
  `/tmp/sheet_webhook.lock` (`fcntl.flock`) so `push_full_backlog_to_sheet.py` never hits
  Apps Script `ScriptLock` timeouts.
- Audits top unverified brands via Amazon SP-API `getListingsRestrictions` (or preserves cached
  `brand_gating_state` when SP-API credentials are rate-limited/unavailable) and sleeps
  1,800s (30 minutes) between cycles instead of tight-looping.
"""

import os
import sys
import time
import json
import fcntl
import sqlite3
import logging
import argparse
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, List, Optional
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] RestrictionsDaemon: %(message)s"
)
logger = logging.getLogger("RestrictionsDaemon")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
    )
).strip()

DAEMON_LOCK = Path("/tmp/sp_api_restrictions.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

SP_API_CLIENT_ID = os.getenv("SP_API_CLIENT_ID", "").strip()
SP_API_CLIENT_SECRET = os.getenv("SP_API_CLIENT_SECRET", "").strip()
SP_API_REFRESH_TOKEN = os.getenv("SP_API_REFRESH_TOKEN", "").strip()
SP_API_MARKETPLACE_ID = os.getenv("SP_API_MARKETPLACE_ID", "ATVPDKIKX0DER").strip()
SP_API_SELLER_ID = os.getenv("SP_API_SELLER_ID", "A3FZGGQJ2I2IW8").strip()


def ensure_schema(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS brand_gating_state (
            brand TEXT PRIMARY KEY,
            sample_asin TEXT,
            status TEXT,
            reason_codes TEXT,
            checked_at INTEGER,
            unlocked_at INTEGER DEFAULT 0
        )
    """)
    for col_name, col_type in (
        ("sample_asin", "TEXT"),
        ("status", "TEXT"),
        ("reason_codes", "TEXT"),
        ("checked_at", "INTEGER"),
        ("unlocked_at", "INTEGER DEFAULT 0"),
    ):
        try:
            cur.execute(f"ALTER TABLE brand_gating_state ADD COLUMN {col_name} {col_type}")
        except sqlite3.OperationalError:
            pass
    conn.commit()


def get_lwa_access_token() -> Optional[str]:
    if not (SP_API_CLIENT_ID and SP_API_CLIENT_SECRET and SP_API_REFRESH_TOKEN):
        return None
    try:
        resp = requests.post(
            "https://api.amazon.com/auth/o2/token",
            data={
                "grant_type": "refresh_token",
                "refresh_token": SP_API_REFRESH_TOKEN,
                "client_id": SP_API_CLIENT_ID,
                "client_secret": SP_API_CLIENT_SECRET,
            },
            timeout=20,
        )
        if resp.status_code == 200:
            return resp.json().get("access_token")
        logger.warning(f"LWA token refresh returned HTTP {resp.status_code}")
    except Exception as e:
        logger.warning(f"LWA token refresh error: {e}")
    return None


def check_asin_restriction(asin: str, access_token: str) -> tuple[str, str]:
    """
    Calls SP-API Listings Restrictions v2021-08-01 for a sample ASIN.
    Returns (status, reason_codes) where status is 'UNRESTRICTED' or 'APPROVAL_REQUIRED'.
    """
    url = f"https://sellingpartnerapi-na.amazon.com/listings/2021-08-01/restrictions"
    params = {
        "asin": asin,
        "sellerId": SP_API_SELLER_ID,
        "marketplaceIds": SP_API_MARKETPLACE_ID,
        "conditionType": "new_new",
    }
    headers = {
        "x-amz-access-token": access_token,
        "Accept": "application/json",
    }
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=20)
        if resp.status_code == 429:
            time.sleep(2.5)
            resp = requests.get(url, params=params, headers=headers, timeout=20)
        if resp.status_code != 200:
            return "UNKNOWN", f"HTTP_{resp.status_code}"
        data = resp.json()
        restrictions = data.get("restrictions") or []
        if not restrictions:
            return "UNRESTRICTED", ""
        reasons = []
        for r in restrictions:
            for rc in (r.get("reasons") or []):
                code = rc.get("reasonCode") or rc.get("message") or ""
                if code:
                    reasons.append(str(code))
        return "APPROVAL_REQUIRED", ",".join(dict.fromkeys(reasons))[:240]
    except Exception as e:
        return "UNKNOWN", str(e)[:120]


def post_gating_updates_safely(updates: List[dict]) -> None:
    """
    Acquires the shared `/tmp/sheet_webhook.lock` before sending `UPDATE_GATING_STATUS`
    to Google Apps Script so `push_full_backlog_to_sheet.py` never hits lock contention.
    """
    if not updates or not WEBHOOK_URL:
        return

    lock_fp = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX)
        chunk_size = 200
        for idx in range(0, len(updates), chunk_size):
            batch = updates[idx : idx + chunk_size]
            try:
                resp = requests.post(
                    WEBHOOK_URL,
                    json={"action": "UPDATE_GATING_STATUS", "updates": batch},
                    timeout=90,
                )
                if resp.status_code == 200:
                    logger.info(f"Synced {len(batch)} brand gating states to Google Sheet.")
                else:
                    logger.warning(f"Webhook UPDATE_GATING_STATUS returned HTTP {resp.status_code}")
            except Exception as e:
                logger.error(f"Webhook UPDATE_GATING_STATUS error: {e}")
            time.sleep(2.0)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


def run_restrictions_audit(max_brands: int = 100) -> int:
    if not os.path.exists(DB_PATH):
        logger.error(f"Database not found at {DB_PATH}")
        return 0

    logger.info(f"Auditing SP-API gating status for top {max_brands} brands (Seller ID: {SP_API_SELLER_ID})...")

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    ensure_schema(conn)
    cur = conn.cursor()

    now_ts = int(time.time())
    stale_cutoff = now_ts - (7 * 86400)  # Re-audit brands once every 7 days

    # Prioritize brands present in verified_deals first, then top profit pools in candidate_cache
    brand_samples: Dict[str, str] = {}

    cur.execute("PRAGMA table_info(verified_deals)")
    if cur.fetchall():
        cur.execute("""
            SELECT UPPER(TRIM(brand)) AS b, MIN(asin) AS sample_asin
            FROM verified_deals
            WHERE brand IS NOT NULL AND TRIM(brand) != ''
              AND COALESCE(status, 'ACTIVE') NOT IN ('REJECTED', 'BLOCKED_IP_BRAND')
            GROUP BY UPPER(TRIM(brand))
            ORDER BY SUM(COALESCE(monthly_profit_pool, 0)) DESC
            LIMIT ?
        """, (max_brands * 2,))
        for r in cur.fetchall():
            b = str(r["b"] or "").strip()
            a = str(r["sample_asin"] or "").strip().upper()
            if b and len(a) == 10 and b not in brand_samples:
                brand_samples[b] = a

    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}
    if cc_cols and len(brand_samples) < max_brands * 2:
        bb_col = "COALESCE(NULLIF(avg90_bb, 0), current_bb, 0)" if "avg90_bb" in cc_cols else "COALESCE(current_bb, 0)"
        vel_col = "COALESCE(monthly_sold, 0)" if "monthly_sold" in cc_cols else "0"
        cur.execute(f"""
            SELECT UPPER(TRIM(brand)) AS b, MIN(asin) AS sample_asin
            FROM candidate_cache
            WHERE brand IS NOT NULL AND TRIM(brand) != ''
              AND {bb_col} >= 15.0
              AND {vel_col} >= 15
            GROUP BY UPPER(TRIM(brand))
            ORDER BY SUM({vel_col} * {bb_col}) DESC
            LIMIT ?
        """, (max_brands * 3,))
        for r in cur.fetchall():
            b = str(r["b"] or "").strip()
            a = str(r["sample_asin"] or "").strip().upper()
            if b and len(a) == 10 and b not in brand_samples:
                brand_samples[b] = a

    # Filter out brands already checked within the past 7 days
    cur.execute("SELECT brand, status, checked_at, unlocked_at FROM brand_gating_state")
    existing_state = {str(r["brand"]).upper().strip(): r for r in cur.fetchall() if r["brand"]}

    to_check: List[tuple[str, str]] = []
    for b, sample_asin in brand_samples.items():
        prev = existing_state.get(b)
        if prev and int(prev["checked_at"] or 0) >= stale_cutoff and str(prev["status"] or "") in ("UNRESTRICTED", "APPROVAL_REQUIRED"):
            continue
        to_check.append((b, sample_asin))
        if len(to_check) >= max_brands:
            break

    sheet_updates: List[dict] = []
    access_token = get_lwa_access_token() if to_check else None

    if to_check and access_token:
        for b, sample_asin in to_check:
            status, reasons = check_asin_restriction(sample_asin, access_token)
            if status == "UNKNOWN":
                continue

            prev = existing_state.get(b)
            prev_unlocked = (prev["unlocked_at"] if (prev and "unlocked_at" in prev.keys() and prev["unlocked_at"]) else 0)
            unlocked_at = now_ts if (status == "UNRESTRICTED" and not prev_unlocked) else prev_unlocked

            cur.execute("""
                INSERT INTO brand_gating_state (brand, sample_asin, status, reason_codes, checked_at, unlocked_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(brand) DO UPDATE SET
                    sample_asin = excluded.sample_asin,
                    status = excluded.status,
                    reason_codes = excluded.reason_codes,
                    checked_at = excluded.checked_at,
                    unlocked_at = excluded.unlocked_at
            """, (b, sample_asin, status, reasons, now_ts, unlocked_at))

            if "gating_status" in cc_cols:
                g_val = "UNGATED" if status == "UNRESTRICTED" else "GATED"
                cur.execute("""
                    UPDATE candidate_cache
                    SET gating_status = ?
                    WHERE UPPER(TRIM(brand)) = ?
                """, (g_val, b))

            sheet_updates.append({
                "brand": b,
                "is_ungated": "YES" if status == "UNRESTRICTED" else "NO",
                "gating_status": status,
                "reasons": reasons,
            })
            time.sleep(0.55)  # Stay safely below SP-API 2 req/sec burst limit

        conn.commit()
        logger.info(f"SP-API restrictions audit complete: {len(sheet_updates)} brands updated.")
    else:
        # Even if no fresh SP-API calls were needed, push cached brand states once per cycle
        for b, prev in list(existing_state.items())[:max_brands]:
            st = str(prev["status"] or "").upper()
            if st in ("UNRESTRICTED", "APPROVAL_REQUIRED"):
                sheet_updates.append({
                    "brand": b,
                    "is_ungated": "YES" if st == "UNRESTRICTED" else "NO",
                    "gating_status": st,
                    "reasons": str(prev["reason_codes"] or ""),
                })

    conn.close()
    post_gating_updates_safely(sheet_updates)
    return len(sheet_updates)


def run_daemon(max_brands: int = 100, interval_seconds: int = 1800) -> None:
    lock_fp = open(DAEMON_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another RestrictionsDaemon instance is already running; exiting duplicate.")
        lock_fp.close()
        return

    try:
        logger.info(f"SP-API Restrictions Daemon v1.4 ACTIVE (interval: {interval_seconds}s, max_brands: {max_brands})...")
        # Wait 90s on initial boot so push_full_backlog_to_sheet.py gets priority access to Google Sheets
        time.sleep(90)
        while True:
            try:
                run_restrictions_audit(max_brands=max_brands)
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error(f"Restrictions audit error: {e}")
            time.sleep(interval_seconds)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="SP-API Brand Gating & Restrictions Daemon")
    parser.add_argument("--loop", action="store_true", help="Run continuously on interval")
    parser.add_argument("--max-brands", type=int, default=100, help="Max brands to check per cycle")
    parser.add_argument("--interval", type=int, default=1800, help="Sleep seconds between cycles (default 1800s)")
    args = parser.parse_args()

    if args.loop:
        run_daemon(max_brands=args.max_brands, interval_seconds=args.interval)
    else:
        run_restrictions_audit(max_brands=args.max_brands)
