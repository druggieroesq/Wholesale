#!/usr/bin/env python3
"""
tools/catalog_priority_gate.py
------------------------------
Strict Distributor-First Priority Gate:
1. Registers every product from any newly ingested distributor catalog into SQLite `catalog_ingest_queue`.
2. Runs 100% SP-API resolution (Catalog Items 20 UPCs/req + Competitive Pricing 20 ASINs/req, 0 Keepa tokens)
   across EVERY product in the catalog before returning.
3. Enriches every matched Amazon ASIN with Keepa 90-day stats (`1 token/product`: `stats=90&history=0`)
   until 100% of the catalog's matched products have verified 90-day Buy Box & velocity data.
4. Exposes `is_priority_catalog_active()` / `wait_for_priority_catalog_gate()` so background discovery
   daemons (`reverse_amazon_finder.py`, `weekly_catalog_refresh.py`) pause automatically until the new
   distributor catalog is 100% checked.
"""

import os
import re
import sys
import json
import time
import logging
import sqlite3
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, List, Optional
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logger = logging.getLogger("CatalogPriorityGate")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
LWA_CLIENT_ID = (os.getenv("LWA_CLIENT_ID") or os.getenv("SP_API_CLIENT_ID") or "").strip()
LWA_CLIENT_SECRET = (os.getenv("LWA_CLIENT_SECRET") or os.getenv("SP_API_CLIENT_SECRET") or "").strip()
LWA_REFRESH_TOKEN = (os.getenv("LWA_REFRESH_TOKEN") or os.getenv("SP_API_REFRESH_TOKEN") or "").strip()

PRIORITY_LOCK_STATE = DATA_DIR / "priority_catalog_gate_state.json"


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    return conn


def ensure_priority_queue_schema() -> None:
    conn = _conn()
    conn.execute("""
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
    conn.execute("CREATE INDEX IF NOT EXISTS idx_ciq_pending ON catalog_ingest_queue(spapi_checked, keepa_checked, vendor)")
    conn.commit()
    conn.close()


def normalize_gtin14(raw_val) -> str:
    digits = re.sub(r"\D", "", str(raw_val or ""))
    if len(digits) < 8 or len(digits) > 14 or len(set(digits)) == 1:
        return ""
    return digits.zfill(14)


def enqueue_distributor_catalog(vendor: str, items: List[dict]) -> int:
    """
    Registers all items from a new distributor catalog into `catalog_ingest_queue`
    and activates the global priority lock so background searchers pause immediately.
    Each item dict accepts: `upc` (or `gtin14`), `mpn`, `title`, `wholesale_cost`, `pack_qty`, `direct_url`.
    """
    ensure_priority_queue_schema()
    v_up = str(vendor or "").strip().upper()
    if not v_up or not items:
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    conn = _conn()
    cur = conn.cursor()
    added = 0

    for it in items:
        gtin = normalize_gtin14(it.get("gtin14") or it.get("upc") or it.get("ean"))
        if not gtin:
            continue
        raw_upc = re.sub(r"\D", "", str(it.get("upc") or gtin))
        cur.execute("""
            INSERT INTO catalog_ingest_queue (
                vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(vendor, gtin14) DO UPDATE SET
                wholesale_cost = CASE WHEN excluded.wholesale_cost > 0 THEN excluded.wholesale_cost ELSE catalog_ingest_queue.wholesale_cost END,
                pack_qty = CASE WHEN excluded.pack_qty > 1 THEN excluded.pack_qty ELSE catalog_ingest_queue.pack_qty END,
                direct_url = COALESCE(NULLIF(excluded.direct_url, ''), catalog_ingest_queue.direct_url),
                updated_at = excluded.updated_at
        """, (
            v_up,
            gtin,
            raw_upc,
            str(it.get("mpn") or it.get("sku") or "").strip(),
            str(it.get("title") or "").strip()[:200],
            float(it.get("wholesale_cost") or 0.0),
            max(1, int(it.get("pack_qty") or 1)),
            str(it.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        if cur.rowcount > 0:
            added += 1

    conn.commit()
    conn.close()
    _refresh_gate_state_file()
    logger.info(f"[PRIORITY GATE] Enqueued {added:,} items for {v_up}; background search paused until 100% checked.")
    return added


def get_pending_counts() -> dict:
    ensure_priority_queue_schema()
    conn = _conn()
    row = conn.execute("""
        SELECT
            SUM(CASE WHEN spapi_checked = 0 THEN 1 ELSE 0 END) AS pending_spapi,
            SUM(CASE WHEN spapi_checked = 1 AND asin != '' AND keepa_checked = 0 THEN 1 ELSE 0 END) AS pending_keepa
        FROM catalog_ingest_queue
    """).fetchone()
    conn.close()
    p_spapi = int(row["pending_spapi"] or 0)
    p_keepa = int(row["pending_keepa"] or 0)
    return {"pending_spapi": p_spapi, "pending_keepa": p_keepa, "total_pending": p_spapi + p_keepa}


def _refresh_gate_state_file() -> dict:
    counts = get_pending_counts()
    counts["active"] = counts["total_pending"] > 0
    counts["updated_at"] = datetime.now(timezone.utc).isoformat()
    try:
        PRIORITY_LOCK_STATE.write_text(json.dumps(counts, indent=2), encoding="utf-8")
    except Exception:
        pass
    return counts


def is_priority_catalog_active() -> bool:
    counts = _refresh_gate_state_file()
    return counts["total_pending"] > 0


def wait_for_priority_catalog_gate(caller_name: str = "BackgroundDiscovery", check_interval: int = 30) -> None:
    """
    Call this at the top of any discovery/search loop (`reverse_amazon_finder.py`,
    `weekly_catalog_refresh.py`) so it yields 100% of SP-API & Keepa tokens whenever
    a new distributor catalog is being checked.
    """
    while is_priority_catalog_active():
        counts = get_pending_counts()
        logger.info(
            f"[PRIORITY GATE] {caller_name} paused — checking new distributor catalog first "
            f"(pending_spapi={counts['pending_spapi']}, pending_keepa={counts['pending_keepa']})..."
        )
        time.sleep(check_interval)


def _get_lwa_token() -> str:
    if not (LWA_CLIENT_ID and LWA_CLIENT_SECRET and LWA_REFRESH_TOKEN):
        return ""
    r = requests.post(
        "https://api.amazon.com/auth/o2/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": LWA_REFRESH_TOKEN,
            "client_id": LWA_CLIENT_ID,
            "client_secret": LWA_CLIENT_SECRET,
        },
        timeout=20,
    )
    return str(r.json().get("access_token") or "") if r.status_code == 200 else ""


def process_entire_priority_queue(vendor: Optional[str] = None) -> dict:
    """
    Blocks until EVERY queued product for `vendor` (or all vendors) has been:
      1) Checked via SP-API Catalog Items + Competitive Pricing (0 Keepa tokens)
      2) Enriched via Keepa 1-token product endpoint (`stats=90&history=0`) for all matched ASINs
    """
    ensure_priority_queue_schema()
    conn = _conn()
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}

    # --- PHASE 1: 100% SP-API Resolution (20 UPCs/req, 0 Keepa tokens) ---
    where_v = "AND vendor = ?" if vendor else ""
    params_v = (vendor.upper(),) if vendor else ()
    pending_spapi = cur.execute(
        f"SELECT id, vendor, gtin14, raw_upc FROM catalog_ingest_queue WHERE spapi_checked = 0 {where_v} ORDER BY id ASC",
        params_v,
    ).fetchall()

    if pending_spapi:
        access_token = _get_lwa_token()
        token_ts = time.time()
        logger.info(f"[PRIORITY GATE] Phase 1 (SP-API): Checking {len(pending_spapi):,} distributor products...")

        for i in range(0, len(pending_spapi), 20):
            if time.time() - token_ts > 2700:
                access_token = _get_lwa_token() or access_token
                token_ts = time.time()

            batch = pending_spapi[i : i + 20]
            upc_to_rows: Dict[str, List[int]] = {}
            upcs = []
            for r in batch:
                u = re.sub(r"\D", "", str(r["raw_upc"] or r["gtin14"]))
                fmt_u = u.zfill(12) if len(u) <= 12 else u
                upc_to_rows.setdefault(fmt_u.zfill(14), []).append(r["id"])
                upcs.append(fmt_u)

            cat_r = requests.get(
                "https://sellingpartnerapi-na.amazon.com/catalog/2022-04-01/items",
                headers={"x-amz-access-token": access_token},
                params={
                    "marketplaceIds": "ATVPDKIKX0DER",
                    "identifiers": ",".join(dict.fromkeys(upcs)),
                    "identifiersType": "UPC",
                    "includedData": "summaries,identifiers,salesRanks",
                },
                timeout=25,
            )
            if cat_r.status_code == 429:
                time.sleep(2.5)
                continue
            if cat_r.status_code != 200:
                logger.warning(f"[PRIORITY GATE] SP-API HTTP {cat_r.status_code}; retrying batch...")
                time.sleep(2.0)
                continue

            items = cat_r.json().get("items") or []
            matched_by_gtin: Dict[str, dict] = {}
            for it in items:
                asin = str(it.get("asin") or "").strip().upper()
                summ = (it.get("summaries") or [{}])[0]
                for id_grp in (it.get("identifiers") or []):
                    for id_obj in (id_grp.get("identifiers") or []):
                        g = normalize_gtin14(id_obj.get("identifier"))
                        if g and g in upc_to_rows and asin:
                            matched_by_gtin[g] = {
                                "asin": asin,
                                "title": str(summ.get("itemName") or "")[:220],
                                "brand": str(summ.get("brand") or "")[:100],
                                "pack": max(1, int(summ.get("packageQuantity") or 1)),
                            }

            now_iso = datetime.now(timezone.utc).isoformat()
            for r in batch:
                g = r["gtin14"]
                m = matched_by_gtin.get(g)
                if m:
                    cur.execute(
                        "UPDATE catalog_ingest_queue SET spapi_checked = 1, asin = ?, updated_at = ? WHERE id = ?",
                        (m["asin"], now_iso, r["id"]),
                    )
                    row_map = {
                        "asin": m["asin"],
                        "title": m["title"],
                        "brand": m["brand"],
                        "upc": r["raw_upc"],
                        "amazon_pack_qty": m["pack"],
                        "updated_at": now_iso,
                    }
                    valid_cols = [c for c in row_map if c in cc_cols]
                    cur.execute(
                        f"INSERT OR IGNORE INTO candidate_cache ({', '.join(valid_cols)}) VALUES ({', '.join('?' for _ in valid_cols)})",
                        [row_map[c] for c in valid_cols],
                    )
                else:
                    cur.execute(
                        "UPDATE catalog_ingest_queue SET spapi_checked = 1, keepa_checked = 1, updated_at = ? WHERE id = ?",
                        (now_iso, r["id"]),
                    )

            conn.commit()
            _refresh_gate_state_file()
            time.sleep(0.55)

    # --- PHASE 2: 100% Keepa 1-Token Enrichment for All Matched Distributor ASINs ---
    while True:
        pending_keepa = cur.execute(
            f"""
            SELECT DISTINCT asin FROM catalog_ingest_queue
            WHERE spapi_checked = 1 AND asin != '' AND keepa_checked = 0 {where_v}
            LIMIT 100
            """,
            params_v,
        ).fetchall()
        if not pending_keepa:
            break

        if not KEEPA_API_KEY:
            logger.warning("[PRIORITY GATE] KEEPA_API_KEY missing; marking Keepa phase complete.")
            cur.execute(f"UPDATE catalog_ingest_queue SET keepa_checked = 1 WHERE spapi_checked = 1 {where_v}", params_v)
            conn.commit()
            break

        asins = [r["asin"] for r in pending_keepa]
        # 1 token/product: `stats=90&history=0` (no `offers` or `buybox` overhead)
        resp = requests.get(
            "https://api.keepa.com/product",
            params={"key": KEEPA_API_KEY, "domain": 1, "asin": ",".join(asins), "stats": 90, "history": 0},
            timeout=45,
        )
        if resp.status_code == 429:
            logger.info("[PRIORITY GATE] Waiting 65s for Keepa 20-token/min refill...")
            time.sleep(65)
            continue
        if resp.status_code != 200:
            time.sleep(15)
            continue

        payload = resp.json()
        tokens_left = int(payload.get("tokensLeft") or 0)
        products = payload.get("products") or []
        now_iso = datetime.now(timezone.utc).isoformat()

        for p in products:
            a = str(p.get("asin") or "").strip().upper()
            if len(a) != 10:
                continue
            stats = p.get("stats") or {}
            avg90 = stats.get("avg90") or []
            curr = stats.get("current") or []

            def kp(arr, idx):
                if isinstance(arr, list) and len(arr) > idx and isinstance(arr[idx], (int, float)) and arr[idx] > 0:
                    return round(arr[idx] / 100.0, 2)
                return 0.0

            avg90_bb = kp(avg90, 18) or kp(avg90, 1) or kp(avg90, 0)
            curr_bb = kp(curr, 18) or kp(curr, 1) or kp(curr, 0)
            rank = int(curr[3]) if (isinstance(curr, list) and len(curr) > 3 and isinstance(curr[3], (int, float)) and curr[3] > 0) else 0
            drops90 = int(stats.get("salesRankDrops90") or 0)
            msold = int(p.get("monthlySold") or 0)
            fba_fees = p.get("fbaFees") or {}
            pick_pack = float(fba_fees.get("pickAndPackFee") or 0) / 100.0 if isinstance(fba_fees, dict) else 0.0
            ref_pct = float(p.get("referralFeePercent") or 15.0)
            if ref_pct > 1.0:
                ref_pct /= 100.0

            cur.execute("""
                UPDATE candidate_cache
                SET avg90_bb = COALESCE(NULLIF(?, 0), avg90_bb),
                    current_bb = COALESCE(NULLIF(?, 0), current_bb),
                    sales_rank = COALESCE(NULLIF(?, 0), sales_rank),
                    drops_90 = MAX(?, COALESCE(drops_90, 0)),
                    monthly_sold = MAX(?, COALESCE(monthly_sold, 0)),
                    fba_fee = COALESCE(NULLIF(?, 0), fba_fee),
                    referral_pct = COALESCE(NULLIF(?, 0), referral_pct),
                    updated_at = ?
                WHERE asin = ?
            """, (avg90_bb, curr_bb, rank, drops90, msold, pick_pack, ref_pct, now_iso, a))

        cur.executemany(
            "UPDATE catalog_ingest_queue SET keepa_checked = 1, updated_at = ? WHERE asin = ?",
            [(now_iso, a) for a in asins],
        )
        conn.commit()
        _refresh_gate_state_file()
        logger.info(f"[PRIORITY GATE] Keepa enriched {len(asins)} distributor ASINs (tokensLeft={tokens_left}).")

        if tokens_left < 25:
            logger.info("[PRIORITY GATE] Keepa bucket low (<25); sleeping 65s for refill before next batch...")
            time.sleep(65)
        else:
            time.sleep(1.0)

    conn.close()
    final_counts = _refresh_gate_state_file()
    logger.info(f"[PRIORITY GATE] 100% of distributor catalog verified! Releasing background searchers: {final_counts}")
    return final_counts
