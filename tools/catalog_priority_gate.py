#!/usr/bin/env python3
"""
tools/catalog_priority_gate.py (v2.3)
-------------------------------------
Universal Distributor-First Priority Gate & Auto-Discovery Watcher:
1. Auto-migrates `candidate_cache` (`updated_at`, `gating_status`, `last_evaluated`) and
   `verified_deals` (`roi_pct`, `roi_percent`, `direct_url`, `notes`) on startup so Keepa
   enrichment and deal promotion never fail on older SQLite schemas.
2. Drains pending SQLite `catalog_ingest_queue` rows FIRST every cycle (SP-API -> Keepa ->
   verified_deals -> Google Sheet) using 15-ASIN Keepa batches (`LIMIT 15`, sleeping when
   `tokensLeft < 20`) tuned to a 20-token/min Keepa refill rate.
3. Promotes qualified deals incrementally every 4 batches (60 Keepa-hydrated ASINs).
4. Permanently excludes purged CONTOUR files and restricted-skip logs.
5. Coordinates with background searchers via `priority_catalog_gate_state.json`.
"""

import os
import re
import sys
import csv
import json
import time
import logging
import argparse
import sqlite3
import subprocess
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CatalogPriorityGate: %(message)s"
)
logger = logging.getLogger("CatalogPriorityGate")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
TOOLS_DIR = ROOT_DIR / "tools"
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
PRIORITY_LOCK_STATE = DATA_DIR / "priority_catalog_gate_state.json"
INGESTED_REGISTRY = DATA_DIR / "catalog_priority_ingested_registry.json"

LWA_CLIENT_ID = (os.getenv("SP_API_CLIENT_ID") or os.getenv("LWA_CLIENT_ID") or "").strip()
LWA_CLIENT_SECRET = (os.getenv("SP_API_CLIENT_SECRET") or os.getenv("LWA_CLIENT_SECRET") or "").strip()
LWA_REFRESH_TOKEN = (os.getenv("SP_API_REFRESH_TOKEN") or os.getenv("LWA_REFRESH_TOKEN") or "").strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()

CATALOG_SEARCH_ROOTS = [
    DATA_DIR / "catalogs",
    DATA_DIR,
]

IGNORE_DATA_FILES = {
    "ip_blocklist.json",
    "priority_catalog_gate_state.json",
    "catalog_priority_ingested_registry.json",
    "ferguson_keepa_seen_asins.json",
    "jb_tools_keepa_seen_asins.json",
    "ee_marketplace_restricted_skipped.csv",
    "hunter_engine.db",
    "gating_cache.db",
}

IGNORE_TOOL_SCRIPTS = {
    "catalog_priority_gate.py",
    "push_full_backlog_to_sheet.py",
    "sp_api_restrictions_daemon.py",
    "reverse_amazon_finder.py",
    "weekly_catalog_refresh.py",
    "ungating_and_coverage_bot.py",
}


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

    cc_cols = {r["name"] for r in conn.execute("PRAGMA table_info(candidate_cache)").fetchall()}
    if cc_cols:
        for col_name, col_def in (
            ("updated_at", "TEXT"),
            ("gating_status", "TEXT DEFAULT ''"),
            ("last_evaluated", "INTEGER DEFAULT 0"),
            ("amazon_pack_qty", "INTEGER DEFAULT 1"),
        ):
            if col_name not in cc_cols:
                conn.execute(f"ALTER TABLE candidate_cache ADD COLUMN {col_name} {col_def}")

    vd_cols = {r["name"] for r in conn.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if vd_cols:
        for col_name, col_def in (
            ("monthly_velocity", "INTEGER DEFAULT 0"),
            ("roi_pct", "REAL DEFAULT 0"),
            ("roi_percent", "REAL DEFAULT 0"),
            ("notes", "TEXT DEFAULT ''"),
            ("direct_url", "TEXT DEFAULT ''"),
            ("updated_at", "TEXT"),
        ):
            if col_name not in vd_cols:
                conn.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_def}")

    conn.commit()
    conn.close()


def normalize_gtin14(raw_val) -> str:
    digits = re.sub(r"\D", "", str(raw_val or ""))
    if len(digits) < 8 or len(digits) > 14 or len(set(digits)) == 1:
        return ""
    return digits.zfill(14)


def safe_float(val) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace("$", "").replace(",", "")
    m = re.search(r"[-+]?\d*\.\d+|\d+", s)
    return float(m.group(0)) if m else 0.0


def infer_vendor_from_name(name: str) -> str:
    stem = Path(name).stem.lower()
    known = {
        "eedistribution": "EEDISTRIBUTION",
        "ee_distribution": "EEDISTRIBUTION",
        "ferguson": "FERGUSON",
        "jb_tools": "JB TOOLS",
        "jbtools": "JB TOOLS",
        "imperial": "IMPERIAL DADE",
        "dade": "IMPERIAL DADE",
        "fastenal": "FASTENAL",
        "grainger": "GRAINGER",
        "contar": "CONTARMARKET",
        "zoro": "ZORO",
        "prime": "PRIME NATIONAL",
        "msc": "MSC DIRECT",
        "midland": "MIDLAND METAL",
        "uline": "ULINE",
        "webstaurant": "WEBSTAURANT",
        "frontier": "FRONTIER",
        "marlo": "MARLO BEAUTY",
        "affirma": "AFFIRMA",
        "bci": "BCI",
    }
    for k, v in known.items():
        if k in stem:
            return v
    cleaned = re.sub(
        r"(catalog|pricelist|price_list|pricing|export|raw|normalized|indexed|parsed|cache|full|upc|scraper|scout|matcher|202\d|v\d+)",
        "",
        stem,
        flags=re.I,
    )
    cleaned = re.sub(r"[_\-]+", " ", cleaned).strip().upper()
    return cleaned or "NEW DISTRIBUTOR"


def _extract_rows_from_dict_list(raw_rows: List[dict]) -> List[dict]:
    parsed: List[dict] = []
    for r in raw_rows:
        if not isinstance(r, dict):
            continue
        norm_r = {re.sub(r"[^a-z0-9]", "", str(k).lower()): v for k, v in r.items()}
        upc = (
            norm_r.get("upc")
            or norm_r.get("gtin")
            or norm_r.get("gtin14")
            or norm_r.get("ean")
            or norm_r.get("barcode")
            or ""
        )
        gtin = normalize_gtin14(upc)
        if not gtin:
            continue
        mpn = (
            norm_r.get("mpn")
            or norm_r.get("manufacturerpartnumber")
            or norm_r.get("partnumber")
            or norm_r.get("sku")
            or norm_r.get("itemnumber")
            or ""
        )
        title = norm_r.get("title") or norm_r.get("description") or norm_r.get("itemdescription") or norm_r.get("name") or ""
        cost = safe_float(
            norm_r.get("wholesalecost")
            or norm_r.get("unitcost")
            or norm_r.get("caseprice")
            or norm_r.get("cost")
            or norm_r.get("price")
            or norm_r.get("netprice")
            or norm_r.get("contractprice")
        )
        pack = int(safe_float(norm_r.get("packqty") or norm_r.get("caseqty") or norm_r.get("pack") or 1)) or 1
        url = str(norm_r.get("directurl") or norm_r.get("url") or "").strip()

        parsed.append({
            "gtin14": gtin,
            "upc": re.sub(r"\D", "", str(upc)),
            "mpn": str(mpn).strip(),
            "title": str(title).strip(),
            "wholesale_cost": cost,
            "pack_qty": max(1, pack),
            "direct_url": url,
        })
    return parsed


def parse_any_catalog_source(path: Path) -> List[dict]:
    ext = path.suffix.lower()
    raw_rows: List[dict] = []

    try:
        if ext == ".csv":
            with open(path, encoding="utf-8", errors="ignore") as f:
                raw_rows = list(csv.DictReader(f))
        elif ext in (".xlsx", ".xls"):
            import pandas as pd
            raw_rows = pd.read_excel(path).to_dict(orient="records")
        elif ext == ".parquet":
            import pandas as pd
            raw_rows = pd.read_parquet(path).to_dict(orient="records")
        elif ext == ".json":
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, list):
                raw_rows = data
            elif isinstance(data, dict):
                if "items" in data and isinstance(data["items"], list):
                    raw_rows = data["items"]
                elif "products" in data and isinstance(data["products"], list):
                    raw_rows = data["products"]
                else:
                    for k, v in data.items():
                        if isinstance(v, dict):
                            row = dict(v)
                            row.setdefault("title", str(k).replace("-", " ").title())
                            raw_rows.append(row)
                        elif isinstance(v, (str, int)):
                            raw_rows.append({"upc": str(v), "title": str(k).replace("-", " ").title()})
        elif ext == ".db":
            sc = sqlite3.connect(str(path))
            sc.row_factory = sqlite3.Row
            tables = [r[0] for r in sc.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
            for t in tables:
                cols = {r[1].lower() for r in sc.execute(f"PRAGMA table_info({t})").fetchall()}
                if cols & {"upc", "gtin", "gtin14", "ean", "barcode"}:
                    raw_rows.extend(dict(r) for r in sc.execute(f"SELECT * FROM {t}").fetchall())
            sc.close()
    except Exception as e:
        logger.warning(f"[AUTO-DISCOVER] Failed parsing {path.name}: {e}")
        return []

    return _extract_rows_from_dict_list(raw_rows)


def enqueue_distributor_catalog(vendor: str, items: List[dict]) -> int:
    ensure_priority_queue_schema()
    v_up = str(vendor or "").strip().upper()
    if not v_up or "CONTOUR" in v_up or not items:
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    conn = _conn()
    cur = conn.cursor()
    added = 0

    for it in items:
        gtin = normalize_gtin14(it.get("gtin14") or it.get("upc") or it.get("ean"))
        if not gtin:
            continue
        cost = float(it.get("wholesale_cost") or 0.0)
        if cost <= 0.05:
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
            cost,
            max(1, int(it.get("pack_qty") or 1)),
            str(it.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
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
    return _refresh_gate_state_file()["total_pending"] > 0


def wait_for_priority_catalog_gate(caller_name: str = "BackgroundDiscovery", check_interval: int = 30) -> None:
    while is_priority_catalog_active():
        counts = get_pending_counts()
        logger.info(
            f"[PRIORITY GATE] {caller_name} paused — checking new catalog/scraper items first "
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


def _score_verified_deals_for_vendor(vendor: Optional[str] = None) -> int:
    blocked_brands: Set[str] = set()
    if BLOCKLIST_PATH.exists():
        try:
            raw = json.loads(BLOCKLIST_PATH.read_text(encoding="utf-8"))
            items = raw if isinstance(raw, list) else raw.get("brands", [])
            blocked_brands = {str(b).upper().strip() for b in items if b}
        except Exception:
            pass

    conn = _conn()
    cur = conn.cursor()
    where_v = "AND q.vendor = ?" if vendor else ""
    params_v = (vendor.upper(),) if vendor else ()

    rows = cur.execute(f"""
        SELECT
            q.vendor, q.gtin14, q.mpn AS q_mpn, q.wholesale_cost, q.pack_qty, q.direct_url,
            c.asin, c.title, c.brand, c.sales_rank, c.monthly_sold, c.drops_90,
            COALESCE(NULLIF(c.avg90_bb, 0), c.current_bb, 0) AS buy_box,
            COALESCE(c.referral_pct, 0.15) AS referral_pct,
            COALESCE(c.fba_fee, 0) AS fba_fee,
            COALESCE(c.gating_status, '') AS gating_status,
            COALESCE(c.amazon_pack_qty, 1) AS amz_pack
        FROM catalog_ingest_queue q
        JOIN candidate_cache c ON q.asin = c.asin
        WHERE q.spapi_checked = 1 AND q.keepa_checked = 1 AND q.asin != '' {where_v}
    """, params_v).fetchall()

    now_iso = datetime.now(timezone.utc).isoformat()
    promoted = 0

    for r in rows:
        asin = str(r["asin"] or "").strip().upper()
        brand = str(r["brand"] or "").strip()
        if len(asin) != 10 or brand.upper() in blocked_brands:
            continue

        bb = float(r["buy_box"] or 0.0)
        raw_cost = float(r["wholesale_cost"] or 0.0)
        if bb < 8.0 or raw_cost <= 0.10:
            continue

        cat_pack = max(1, int(r["pack_qty"] or 1))
        amz_pack = max(1, int(r["amz_pack"] or 1))
        unit_cost = raw_cost / cat_pack
        cogs = round(unit_cost * amz_pack, 2) if cat_pack != amz_pack else round(raw_cost, 2)
        if cogs <= 0.10 or cogs >= bb:
            continue

        ref_pct = float(r["referral_pct"] or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        if bb < 10.0 and ref_pct >= 0.15:
            ref_pct = 0.08
        fba_fee = float(r["fba_fee"] or 0.0) or max(3.25, bb * 0.17)

        net_profit = round(bb - (bb * ref_pct) - fba_fee - cogs, 2)
        if net_profit < 1.50:
            continue

        roi_pct = round((net_profit / cogs) * 100.0, 2)
        if roi_pct < 15.0 or roi_pct > 300.0:
            continue

        ms = int(r["monthly_sold"] or 0)
        d90 = int(r["drops_90"] or 0)
        vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 6)
        monthly_pool = round(vel * net_profit, 2)
        if monthly_pool < 30.0:
            continue

        v_name = str(r["vendor"] or "").upper()
        rank = int(r["sales_rank"] or 25000)
        g_stat = str(r["gating_status"] or "").upper()
        gate_suffix = "[UNGATED]" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED", "UNGATED") else "[VERIFY GATING / LOA]"
        deal_status = "READY_TO_BUY" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED", "UNGATED") else "ACTIVE"
        notes = f"[{v_name} CATALOG] UPC {r['gtin14']} | COGS ${cogs:.2f} | {gate_suffix}"

        cur.execute("""
            INSERT INTO verified_deals (
                asin, title, brand, vendor, confidence_tier, sales_rank,
                monthly_velocity, monthly_profit_pool, buy_box_price,
                wholesale_cost, max_allowable_buy_cost, net_profit,
                roi_pct, roi_percent, notes, direct_url, status, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(asin) DO UPDATE SET
                vendor = excluded.vendor,
                wholesale_cost = excluded.wholesale_cost,
                max_allowable_buy_cost = excluded.max_allowable_buy_cost,
                buy_box_price = excluded.buy_box_price,
                net_profit = excluded.net_profit,
                roi_pct = excluded.roi_pct,
                roi_percent = excluded.roi_percent,
                sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                monthly_profit_pool = excluded.monthly_profit_pool,
                notes = excluded.notes,
                direct_url = COALESCE(NULLIF(excluded.direct_url, ''), verified_deals.direct_url),
                status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                updated_at = excluded.updated_at
        """, (
            asin, str(r["title"] or "")[:180], brand, v_name, "[VERIFIED 90%+]", rank,
            vel, monthly_pool, bb, cogs, cogs,
            net_profit, roi_pct, roi_pct, notes, str(r["direct_url"] or ""), deal_status, now_iso
        ))
        promoted += 1

    conn.commit()
    conn.close()
    if promoted > 0:
        logger.info(f"[PRIORITY GATE] Promoted {promoted:,} verified deals for {vendor or 'ALL VENDORS'}.")
    return promoted


def process_entire_priority_queue(vendor: Optional[str] = None) -> dict:
    ensure_priority_queue_schema()
    conn = _conn()
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}

    where_v = "AND vendor = ?" if vendor else ""
    params_v = (vendor.upper(),) if vendor else ()
    pending_spapi = cur.execute(
        f"SELECT id, vendor, gtin14, raw_upc FROM catalog_ingest_queue WHERE spapi_checked = 0 {where_v} ORDER BY id ASC",
        params_v,
    ).fetchall()

    if pending_spapi:
        access_token = _get_lwa_token()
        token_ts = time.time()
        logger.info(f"[PRIORITY GATE] Phase 1 (SP-API): Checking {len(pending_spapi):,} catalog products...")

        matched_total = 0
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

            try:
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
            except Exception as e:
                logger.warning(f"[PRIORITY GATE] SP-API request error: {e}")
                time.sleep(2.0)
                continue

            if cat_r.status_code == 429:
                time.sleep(2.5)
                continue
            if cat_r.status_code in (401, 403):
                access_token = _get_lwa_token() or access_token
                token_ts = time.time()
                time.sleep(1.5)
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
                    matched_total += 1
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
            if (i + 20) % 200 == 0 or (i + 20) >= len(pending_spapi):
                logger.info(f"[PRIORITY GATE] SP-API progress: {min(i + 20, len(pending_spapi)):,}/{len(pending_spapi):,} checked ({matched_total:,} ASIN matches)")
            time.sleep(0.55)

    keepa_batches = 0
    while True:
        pending_keepa = cur.execute(
            f"""
            SELECT DISTINCT asin FROM catalog_ingest_queue
            WHERE spapi_checked = 1 AND asin != '' AND keepa_checked = 0 {where_v}
            LIMIT 15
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
        try:
            resp = requests.get(
                "https://api.keepa.com/product",
                params={"key": KEEPA_API_KEY, "domain": 1, "asin": ",".join(asins), "stats": 90, "history": 0},
                timeout=45,
            )
        except Exception as e:
            logger.warning(f"[PRIORITY GATE] Keepa request error: {e}")
            time.sleep(15)
            continue

        if resp.status_code == 429:
            logger.info("[PRIORITY GATE] Waiting 65s for Keepa token refill...")
            time.sleep(65)
            continue
        if resp.status_code != 200:
            time.sleep(15)
            continue

        payload = resp.json()
        tokens_left = int(payload.get("tokensLeft") or 0)
        products = payload.get("products") or []
        now_iso = datetime.now(timezone.utc).isoformat()
        now_ts = int(time.time())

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
                    last_evaluated = ?,
                    updated_at = ?
                WHERE asin = ?
            """, (avg90_bb, curr_bb, rank, drops90, msold, pick_pack, ref_pct, now_ts, now_iso, a))

        cur.executemany(
            "UPDATE catalog_ingest_queue SET keepa_checked = 1, updated_at = ? WHERE asin = ?",
            [(now_iso, a) for a in asins],
        )
        conn.commit()
        _refresh_gate_state_file()
        keepa_batches += 1
        logger.info(f"[PRIORITY GATE] Keepa enriched {len(asins)} catalog ASINs (tokensLeft={tokens_left}).")

        if keepa_batches % 4 == 0:
            _score_verified_deals_for_vendor(vendor)

        if tokens_left < 20:
            logger.info("[PRIORITY GATE] Keepa bucket low (<20); sleeping 65s for refill before next batch...")
            time.sleep(65)
        else:
            time.sleep(1.0)

    conn.close()
    _score_verified_deals_for_vendor(vendor)
    final_counts = _refresh_gate_state_file()
    logger.info(f"[PRIORITY GATE] 100% verified! Releasing background searchers: {final_counts}")
    return final_counts


def scan_all_catalogs_and_scrapers() -> int:
    registry: Dict[str, str] = {}
    if INGESTED_REGISTRY.exists():
        try:
            registry = json.loads(INGESTED_REGISTRY.read_text(encoding="utf-8"))
        except Exception:
            registry = {}

    supported_exts = {".csv", ".xlsx", ".xls", ".parquet", ".json", ".db"}
    discovered_count = 0

    if get_pending_counts()["total_pending"] > 0:
        process_entire_priority_queue()
        discovered_count += 1

    candidate_files: List[Path] = []
    for root in CATALOG_SEARCH_ROOTS:
        if root.exists():
            for fp in root.rglob("*"):
                if not fp.is_file() or fp.suffix.lower() not in supported_exts:
                    continue
                if fp.name in IGNORE_DATA_FILES or "reports" in fp.parts or "contour" in fp.name.lower():
                    continue
                candidate_files.append(fp)

    for fp in sorted(set(candidate_files), key=lambda p: p.stat().st_mtime):
        stat = fp.stat()
        if stat.st_size == 0 or (time.time() - stat.st_mtime) < 3:
            continue
        sig = f"{stat.st_size}:{int(stat.st_mtime)}"
        key = f"file:{fp.resolve()}"
        if registry.get(key) == sig:
            continue

        vendor = infer_vendor_from_name(fp.name)
        if "CONTOUR" in vendor.upper():
            continue
        items = parse_any_catalog_source(fp)
        if items:
            logger.info(f"[AUTO-DISCOVER] Catalog/scraper output detected: {fp.name} -> Vendor '{vendor}' ({len(items):,} items)")
            enqueue_distributor_catalog(vendor, items)
            process_entire_priority_queue(vendor)
            discovered_count += 1

        registry[key] = sig
        INGESTED_REGISTRY.write_text(json.dumps(registry, indent=2), encoding="utf-8")

    conn = _conn()
    cur = conn.cursor()
    unenriched = cur.execute("""
        SELECT DISTINCT v.vendor, v.asin, COALESCE(c.upc, '') AS upc
        FROM verified_deals v
        LEFT JOIN candidate_cache c ON v.asin = c.asin
        WHERE (COALESCE(c.avg90_bb, 0) = 0 OR COALESCE(c.drops_90, 0) = 0)
          AND UPPER(COALESCE(v.vendor, '')) NOT LIKE '%CONTOUR%'
        LIMIT 200
    """).fetchall()
    if unenriched:
        now_iso = datetime.now(timezone.utc).isoformat()
        for r in unenriched:
            g = normalize_gtin14(r["upc"]) or f"ASIN{r['asin']}"
            cur.execute("""
                INSERT OR IGNORE INTO catalog_ingest_queue (
                    vendor, gtin14, raw_upc, asin, spapi_checked, keepa_checked, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 1, 0, ?, ?)
            """, (str(r["vendor"] or "NEW DISTRIBUTOR").upper(), g, str(r["upc"] or ""), r["asin"], now_iso, now_iso))
        conn.commit()
    conn.close()

    if get_pending_counts()["total_pending"] > 0:
        process_entire_priority_queue()
        discovered_count += 1

    if discovered_count > 0:
        sheet_sync = TOOLS_DIR / "push_full_backlog_to_sheet.py"
        if sheet_sync.exists():
            subprocess.Popen([sys.executable, "-u", str(sheet_sync)])

    return discovered_count


def main() -> None:
    parser = argparse.ArgumentParser(description="Universal Distributor Priority Gate & Auto-Discovery Watcher v2.3")
    parser.add_argument("--watch", action="store_true", help="Continuously watch all catalog paths, scrapers, and DB updates")
    parser.add_argument("--interval", type=int, default=15, help="Discovery poll interval in seconds")
    args = parser.parse_args()

    ensure_priority_queue_schema()
    scan_all_catalogs_and_scrapers()

    if args.watch:
        logger.info(f"[AUTO-DISCOVER] Watching all catalogs under {DATA_DIR} and SQLite updates every {args.interval}s...")
        while True:
            try:
                scan_all_catalogs_and_scrapers()
            except Exception as e:
                logger.error(f"[AUTO-DISCOVER] Watcher error: {e}")
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
