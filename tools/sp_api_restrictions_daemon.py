#!/usr/bin/env python3
"""
tools/sp_api_restrictions_daemon.py
-----------------------------------
SP-API All-Ecosystem Distributor Gating & Restrictions Daemon (v2.3)
- Single-instance lock via `/tmp/sp_api_restrictions.lock` and shared Google Apps Script
  coordination via `/tmp/sheet_webhook.lock` (`fcntl.flock`).
- Upgrades in v2.3:
  - Uses `load_dotenv(ROOT_DIR / ".env", override=False)` so shell overrides are preserved.
  - Excludes `ZORO` and `MIDLAND` vendors in Pass 1 and cached-ungated promotions.
  - Protects all terminal/audit statuses (`PRESERVED_STATUSES`) and `FINALIZED` rows from
    being overwritten to `READY_TO_BUY`.
  - Sets `WAL` + `busy_timeout=60000` on `gating_cache.db` writes as well.
- Pass 1 (All Ecosystem Distributors): Dynamically queries every active verified distributor
  in `verified_deals`, ordered by highest ROI % descending.
- Promotes ungated `verified_deals` rows to `status = 'READY_TO_BUY'` + `[UNGATED]` in `notes`,
  updates `candidate_cache.gating_status`, mirrors to `data/gating_cache.db`, and pushes
  ASIN-level `UPDATE_GATING_STATUS` to Google Sheets so `Ungated Confirmed? = YES` rows
  sort to the top of every tab by ROI %.
- Pass 2 (Background): Audits remaining top-velocity unmapped brands in `candidate_cache`
  into `brand_gating_state` (7-day TTL).
"""

import argparse
import fcntl
import logging
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional, Tuple

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] RestrictionsDaemon: %(message)s",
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
GATING_CACHE_DB = str(DATA_DIR / "gating_cache.db")

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
    ),
).strip()

DAEMON_LOCK = Path("/tmp/sp_api_restrictions.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

SP_API_CLIENT_ID = (os.getenv("SP_API_CLIENT_ID") or os.getenv("LWA_CLIENT_ID") or "").strip()
SP_API_CLIENT_SECRET = (os.getenv("SP_API_CLIENT_SECRET") or os.getenv("LWA_CLIENT_SECRET") or "").strip()
SP_API_REFRESH_TOKEN = (os.getenv("SP_API_REFRESH_TOKEN") or os.getenv("LWA_REFRESH_TOKEN") or "").strip()
SP_API_MARKETPLACE_ID = (os.getenv("SP_API_MARKETPLACE_ID") or os.getenv("AMAZON_MARKETPLACE_ID") or "ATVPDKIKX0DER").strip()
SP_API_SELLER_ID = (os.getenv("SP_API_SELLER_ID") or os.getenv("AMAZON_SELLER_ID") or "A3FZGGQJ2I2IW8").strip()

PRESERVED_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "BCI_RESTRICTED",
    "BCI_OOS_DISCONTINUED",
    "LOW_VELOCITY_PRUNED",
    "QUARANTINED_PACK_CHECK",
    "QUARANTINED_MISSING_UPC",
    "MANUAL_REVIEW",
    "DISMISSED",
    "READY_TO_BUY",
)
PRESERVED_SQL = ", ".join(f"'{s}'" for s in PRESERVED_STATUSES)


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


def mirror_to_gating_cache_db(records: List[Tuple[str, str, str, str]]) -> None:
    """Mirrors (asin, brand, status, reason) into data/gating_cache.db for sp_api_gating.py."""
    if not records:
        return
    try:
        c = sqlite3.connect(GATING_CACHE_DB, timeout=60.0)
        c.execute("PRAGMA journal_mode = WAL")
        c.execute("PRAGMA busy_timeout = 60000")
        c.execute("""
            CREATE TABLE IF NOT EXISTS gating_records (
                asin TEXT PRIMARY KEY,
                brand TEXT,
                status TEXT,
                reason TEXT,
                cached_at INTEGER
            )
        """)
        now_ts = int(time.time())
        c.executemany(
            "INSERT OR REPLACE INTO gating_records (asin, brand, status, reason, cached_at) VALUES (?, ?, ?, ?, ?)",
            [(a, b, s, r, now_ts) for (a, b, s, r) in records],
        )
        c.commit()
        c.close()
    except Exception:
        pass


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


def check_asin_restriction(asin: str, access_token: str) -> Tuple[str, str]:
    """
    Calls SP-API Listings Restrictions v2021-08-01 for an ASIN.
    Returns (status, reason_codes) where status is 'UNRESTRICTED', 'APPROVAL_REQUIRED',
    'AUTH_EXPIRED', or 'UNKNOWN'.
    """
    url = "https://sellingpartnerapi-na.amazon.com/listings/2021-08-01/restrictions"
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
        if resp.status_code in (401, 403):
            return "AUTH_EXPIRED", f"HTTP_{resp.status_code}"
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
    Acquires `/tmp/sheet_webhook.lock` before sending `UPDATE_GATING_STATUS`
    to Google Apps Script so `push_full_backlog_to_sheet.py` never hits lock contention.
    """
    if not updates or not WEBHOOK_URL:
        return

    lock_fp = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Sheet webhook lock active; skipping direct push (next backlog sync will reflect SQLite).")
        lock_fp.close()
        return

    try:
        chunk_size = 250
        for idx in range(0, len(updates), chunk_size):
            batch = updates[idx : idx + chunk_size]
            try:
                resp = requests.post(
                    WEBHOOK_URL,
                    json={"action": "UPDATE_GATING_STATUS", "updates": batch},
                    timeout=120,
                )
                if resp.status_code == 200:
                    logger.info(f"Synced {len(batch)} gating states to Google Sheet (Ungated sorted to top).")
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


def sync_cached_ungated_to_verified_deals(conn: sqlite3.Connection) -> int:
    """Promotes eligible ASINs marked UNGATED/UNRESTRICTED in candidate_cache into verified_deals."""
    cur = conn.cursor()
    now_iso = datetime.now(timezone.utc).isoformat()
    cur.execute(f"""
        UPDATE verified_deals
        SET status = 'READY_TO_BUY',
            notes = CASE
                WHEN UPPER(COALESCE(notes, '')) LIKE '%[UNGATED]%' THEN notes
                WHEN COALESCE(notes, '') LIKE '%[VERIFY GATING / LOA]%' THEN REPLACE(notes, '[VERIFY GATING / LOA]', '[UNGATED]')
                ELSE TRIM('[UNGATED] ' || COALESCE(notes, ''))
            END,
            updated_at = ?
        WHERE UPPER(TRIM(asin)) IN (
            SELECT UPPER(TRIM(asin)) FROM candidate_cache
            WHERE UPPER(COALESCE(gating_status, '')) IN ('UNGATED', 'UNRESTRICTED', 'AUTO_UNGATED', 'APPROVED', 'YES')
        )
        AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
        AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
        AND UPPER(COALESCE(status, 'ACTIVE')) NOT IN ({PRESERVED_SQL})
        AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
    """, (now_iso,))
    promoted = cur.rowcount
    conn.commit()
    return promoted


def run_restrictions_audit(max_brands: int = 350) -> int:
    if not os.path.exists(DB_PATH):
        logger.error(f"Database not found at {DB_PATH}")
        return 0

    budget = max(max_brands, 350)
    logger.info(f"Auditing SP-API gating across ALL active ecosystem distributors (budget: {budget} checks, Seller ID: {SP_API_SELLER_ID})...")

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    ensure_schema(conn)
    cur = conn.cursor()

    cur.execute("PRAGMA table_info(verified_deals)")
    vd_cols = {r["name"] for r in cur.fetchall()}

    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}

    if vd_cols and cc_cols:
        backfilled = sync_cached_ungated_to_verified_deals(conn)
        if backfilled > 0:
            logger.info(f"Promoted {backfilled} cached ungated leads in verified_deals -> READY_TO_BUY.")

    now_ts = int(time.time())
    now_iso = datetime.now(timezone.utc).isoformat()
    stale_cutoff = now_ts - (7 * 86400)

    # PASS 1: Check all active verified ecosystem distributors (excluding ZORO / MIDLAND),
    # ordered purely by highest ROI % descending, then monthly profit pool descending.
    priority_asins: List[Tuple[str, str, str]] = []
    seen_asins = set()
    active_vendors = set()
    if vd_cols:
        join_cc = "LEFT JOIN candidate_cache c ON UPPER(TRIM(v.asin)) = UPPER(TRIM(c.asin))" if cc_cols else ""
        gate_filter = (
            "AND UPPER(COALESCE(c.gating_status, '')) NOT IN ('UNGATED', 'GATED', 'UNRESTRICTED', 'AUTO_UNGATED')"
            if cc_cols else ""
        )
        cur.execute(f"""
            SELECT DISTINCT
                UPPER(TRIM(v.asin)) AS asin,
                UPPER(TRIM(COALESCE(NULLIF(v.brand, ''), {'c.brand,' if cc_cols else ''} ''))) AS brand,
                UPPER(TRIM(COALESCE(v.vendor, ''))) AS vendor,
                COALESCE(v.roi_pct, 0) AS roi,
                COALESCE(v.monthly_profit_pool, 0) AS pool
            FROM verified_deals v
            {join_cc}
            WHERE LENGTH(TRIM(v.asin)) = 10
              AND UPPER(COALESCE(v.status, 'ACTIVE')) NOT IN ({PRESERVED_SQL})
              AND UPPER(COALESCE(v.notes, '')) NOT LIKE '%FINALIZED%'
              AND TRIM(COALESCE(v.vendor, '')) != ''
              AND UPPER(TRIM(COALESCE(v.vendor, ''))) NOT IN ('UNKNOWN', 'NONE', 'LOCAL HUB', 'DISTRIBUTOR CATALOG')
              AND UPPER(COALESCE(v.vendor, '')) NOT LIKE '%UNMAPPED%'
              AND UPPER(COALESCE(v.vendor, '')) NOT LIKE 'TARGET BRAND:%'
              AND UPPER(COALESCE(v.vendor, '')) NOT LIKE '%ZORO%'
              AND UPPER(COALESCE(v.vendor, '')) NOT LIKE '%MIDLAND%'
              {gate_filter}
            ORDER BY roi DESC, pool DESC
            LIMIT ?
        """, (budget,))
        for r in cur.fetchall():
            a = str(r["asin"] or "").strip()
            v = str(r["vendor"] or "").strip()
            if len(a) == 10 and a not in seen_asins:
                seen_asins.add(a)
                active_vendors.add(v)
                priority_asins.append((a, str(r["brand"] or "").strip(), v))

    # PASS 2: Fill any remaining budget with top-velocity unchecked brands from candidate_cache
    brand_samples: List[Tuple[str, str]] = []
    rem_budget = budget - len(priority_asins)
    if rem_budget > 0 and cc_cols:
        cur.execute("SELECT brand, status, checked_at FROM brand_gating_state")
        existing_state = {str(r["brand"]).upper().strip(): r for r in cur.fetchall() if r["brand"]}

        bb_col = "COALESCE(NULLIF(avg90_bb, 0), current_bb, 0)" if "avg90_bb" in cc_cols else "COALESCE(current_bb, 0)"
        vel_col = "COALESCE(monthly_sold, 0)" if "monthly_sold" in cc_cols else "0"
        cur.execute(f"""
            SELECT UPPER(TRIM(brand)) AS b, MIN(UPPER(TRIM(asin))) AS sample_asin
            FROM candidate_cache
            WHERE brand IS NOT NULL AND TRIM(brand) != ''
              AND {bb_col} >= 15.0
              AND {vel_col} >= 15
              AND UPPER(COALESCE(gating_status, '')) NOT IN ('UNGATED', 'GATED', 'UNRESTRICTED', 'AUTO_UNGATED')
            GROUP BY UPPER(TRIM(brand))
            ORDER BY SUM({vel_col} * {bb_col}) DESC
            LIMIT ?
        """, (rem_budget * 2,))
        for r in cur.fetchall():
            b = str(r["b"] or "").strip()
            a = str(r["sample_asin"] or "").strip()
            if not b or len(a) != 10 or a in seen_asins:
                continue
            prev = existing_state.get(b)
            if prev and int(prev["checked_at"] or 0) >= stale_cutoff and str(prev["status"] or "") in ("UNRESTRICTED", "APPROVAL_REQUIRED"):
                continue
            seen_asins.add(a)
            brand_samples.append((b, a))
            if len(brand_samples) >= rem_budget:
                break

    sheet_updates: List[dict] = []
    cache_mirror_rows: List[Tuple[str, str, str, str]] = []
    access_token = get_lwa_access_token() if (priority_asins or brand_samples) else None
    token_ts = time.time()

    if access_token:
        ungated_found = 0
        gated_found = 0

        if priority_asins:
            logger.info(
                f"Pass 1: Checking {len(priority_asins)} distributor ASINs across {len(active_vendors)} vendors "
                f"({', '.join(sorted(active_vendors)[:10])}{'...' if len(active_vendors) > 10 else ''})..."
            )
        for idx, (asin, brand, vendor) in enumerate(priority_asins, 1):
            if time.time() - token_ts > 2700:
                access_token = get_lwa_access_token() or access_token
                token_ts = time.time()

            status, reasons = check_asin_restriction(asin, access_token)
            if status == "AUTH_EXPIRED":
                access_token = get_lwa_access_token() or access_token
                token_ts = time.time()
                status, reasons = check_asin_restriction(asin, access_token)
            if status not in ("UNRESTRICTED", "APPROVAL_REQUIRED"):
                continue

            is_ungated = (status == "UNRESTRICTED")
            g_val = "UNGATED" if is_ungated else "GATED"

            if "gating_status" in cc_cols:
                cur.execute(
                    "INSERT OR IGNORE INTO candidate_cache (asin, brand, updated_at) VALUES (?, ?, ?)",
                    (asin, brand, now_iso),
                )
                cur.execute(
                    "UPDATE candidate_cache SET gating_status = ?, updated_at = ? WHERE UPPER(TRIM(asin)) = ?",
                    (g_val, now_iso, asin),
                )

            if is_ungated:
                ungated_found += 1
                cur.execute(f"""
                    UPDATE verified_deals
                    SET status = 'READY_TO_BUY',
                        notes = CASE
                            WHEN UPPER(COALESCE(notes, '')) LIKE '%[UNGATED]%' THEN notes
                            WHEN COALESCE(notes, '') LIKE '%[VERIFY GATING / LOA]%' THEN REPLACE(notes, '[VERIFY GATING / LOA]', '[UNGATED]')
                            ELSE TRIM('[UNGATED] ' || COALESCE(notes, ''))
                        END,
                        updated_at = ?
                    WHERE UPPER(TRIM(asin)) = ?
                      AND UPPER(COALESCE(status, 'ACTIVE')) NOT IN ({PRESERVED_SQL})
                      AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
                """, (now_iso, asin))
            else:
                gated_found += 1

            cache_mirror_rows.append((asin, brand, "UNGATED" if is_ungated else "GATED_APPROVAL_REQUIRED", reasons))
            sheet_updates.append({
                "asin": asin,
                "is_ungated": "YES" if is_ungated else "NO",
                "gating_status": status,
                "reasons": reasons,
            })

            if idx % 50 == 0:
                conn.commit()
                logger.info(f"  Ecosystem Pass 1: {idx}/{len(priority_asins)} checked (UNGATED={ungated_found}, GATED={gated_found})")
            time.sleep(0.30)

        for b, sample_asin in brand_samples:
            if time.time() - token_ts > 2700:
                access_token = get_lwa_access_token() or access_token
                token_ts = time.time()

            status, reasons = check_asin_restriction(sample_asin, access_token)
            if status not in ("UNRESTRICTED", "APPROVAL_REQUIRED"):
                continue

            is_ungated = (status == "UNRESTRICTED")
            unlocked_at = now_ts if is_ungated else 0
            cur.execute("""
                INSERT INTO brand_gating_state (brand, sample_asin, status, reason_codes, checked_at, unlocked_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(brand) DO UPDATE SET
                    sample_asin = excluded.sample_asin,
                    status = excluded.status,
                    reason_codes = excluded.reason_codes,
                    checked_at = excluded.checked_at,
                    unlocked_at = CASE WHEN brand_gating_state.unlocked_at > 0 THEN brand_gating_state.unlocked_at ELSE excluded.unlocked_at END
            """, (b, sample_asin, status, reasons, now_ts, unlocked_at))

            if "gating_status" in cc_cols:
                g_val = "UNGATED" if is_ungated else "GATED"
                cur.execute("UPDATE candidate_cache SET gating_status = ? WHERE UPPER(TRIM(brand)) = ?", (g_val, b))

            cache_mirror_rows.append((sample_asin, b, "UNGATED" if is_ungated else "GATED_APPROVAL_REQUIRED", reasons))
            sheet_updates.append({
                "brand": b,
                "is_ungated": "YES" if is_ungated else "NO",
                "gating_status": status,
                "reasons": reasons,
            })
            time.sleep(0.45)

        conn.commit()
        logger.info(f"SP-API audit complete: {len(sheet_updates)} updates ({ungated_found} distributor ASINs ungated across {len(active_vendors)} vendors).")

    conn.close()
    mirror_to_gating_cache_db(cache_mirror_rows)
    post_gating_updates_safely(sheet_updates)
    return len(sheet_updates)


def run_daemon(max_brands: int = 350, interval_seconds: int = 420) -> None:
    lock_fp = open(DAEMON_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another RestrictionsDaemon instance is already running; exiting duplicate.")
        lock_fp.close()
        return

    try:
        logger.info(f"SP-API All-Ecosystem Restrictions Daemon v2.3 ACTIVE (interval: {interval_seconds}s, budget: {max(max_brands, 350)})...")
        time.sleep(15)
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
    parser = argparse.ArgumentParser(description="SP-API All-Ecosystem Gating & Restrictions Daemon v2.3")
    parser.add_argument("--loop", action="store_true", help="Run continuously on interval")
    parser.add_argument("--max-brands", type=int, default=350, help="Max ASINs/brands to check per cycle")
    parser.add_argument("--interval", type=int, default=420, help="Sleep seconds between cycles (default 420s)")
    args = parser.parse_args()

    if args.loop:
        run_daemon(max_brands=args.max_brands, interval_seconds=args.interval)
    else:
        run_restrictions_audit(max_brands=args.max_brands)
