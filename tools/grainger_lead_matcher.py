#!/usr/bin/env python3
"""
tools/grainger_lead_matcher.py (v2.3 — Real Catalog COGS Only + 60 u/mo & $500/mo Your-Share Gate)
-------------------------------------------------------------------------------------------------
Unified Grainger Industrial & MRO Catalog Matcher:#!/usr/bin/env python3
"""
tools/grainger_lead_matcher.py (v2.4 — Real Catalog COGS + Cart Status Promotion + Sheets Sync)
-----------------------------------------------------------------------------------------------
Unified Grainger Industrial & MRO Catalog Matcher:
- Consolidates fragmented `GRAINGER (<SKU>)` rows into unified `GRAINGER`.
- Promotes legacy `VERIFY_GRAINGER_CART` rows to `MANUAL_REVIEW` so they sync cleanly to the
  Google Sheets Grainger tab without remaining hidden in SQLite.
- Loads verified Grainger catalog SKUs with real wholesale cost from `grainger_parsed_cache.db`
  and `Grainger_Catalog.csv` (never fabricates synthetic `0.47 * BuyBox` COGS).
- Enforces MIN_MONTHLY_VELOCITY (60 u/mo), MIN_UNIT_NET_PROFIT ($3.00/u), and MIN_MONTHLY_PROFIT_POOL
  ($500.00/mo on your rotational share) before promoting matches into `verified_deals`.
"""

import argparse
import csv
import fcntl
import json
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 60
    MIN_MONTHLY_PROFIT_POOL = 500.00
    MIN_UNIT_NET_PROFIT = 3.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] GraingerMatcher: %(message)s"
)
logger = logging.getLogger("GraingerMatcher")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
GRAINGER_DB_PATH = DATA_DIR / "grainger_parsed_cache.db"
GRAINGER_CSV_PATH = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed" / "Grainger_Catalog.csv"
BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv(
            "WEBHOOK_URL",
            "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
        ),
    ),
).strip()

OUT_CSV = REPORTS_DIR / "grainger_verified_opportunities.csv"
OUT_JSON = REPORTS_DIR / "grainger_verified_opportunities.json"

NOISE_TOKENS: Set[str] = {
    "ABOUT", "MOTORS", "SAFETY", "TOOLS", "LIGHTING", "PLUMBING", "HVAC",
    "ELECTRICAL", "FASTENERS", "HARDWARE", "PUMPS", "VALVES", "INDEX",
    "CONTENTS", "REFERENCE", "GUIDE", "PAGE", "ITEM", "MODEL", "BRAND",
    "3POLE", "2POLE", "1POLE", "HEAVY", "DUTY", "STEEL", "BLACK", "WHITE",
    "UNIVERSAL", "STANDARD", "REPLACEMENT", "PREMIUM", "INDUSTRIAL",
    "SERIES", "PACK", "CASE", "SIZE", "TYPE", "GRADE", "CLASS",
    "16OZ", "32OZ", "12OZ", "24OZ", "10PK", "12PK", "24PK", "100PK"
}


def clean_alnum(val: Any) -> str:
    if val is None:
        return ""
    return re.sub(r"[^A-Z0-9]", "", str(val).upper())


def is_valid_grainger_item_num(item_num: str) -> bool:
    s = clean_alnum(item_num)
    if len(s) < 4 or len(s) > 8 or s in NOISE_TOKENS:
        return False
    return any(ch.isdigit() for ch in s) and any(ch.isalpha() for ch in s)


def is_valid_mpn(mpn: str) -> bool:
    s = clean_alnum(mpn)
    if len(s) < 3 or len(s) > 26 or s in NOISE_TOKENS:
        return False
    if not any(ch.isdigit() for ch in s):
        return False
    if not any(ch.isalpha() for ch in s) and len(s) < 5:
        return False
    return len(set(s)) > 2


def safe_float(val: Any) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace("$", "").replace(",", "")
    m = re.search(r"[-+]?\d*\.\d+|\d+", s)
    return float(m.group(0)) if m else 0.0


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked.update(str(b).upper().strip() for b in raw if isinstance(b, str) and b)
            elif isinstance(raw, dict):
                blocked.update(str(b).upper().strip() for b in raw.get("permanent_blocks", []) if b)
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(entry.upper().strip())
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(str(entry.get("brand", "")).upper().strip())
        except Exception:
            continue
    return blocked


def get_main_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    return conn


def normalize_existing_grainger_vendors(conn: sqlite3.Connection) -> int:
    cur = conn.cursor()
    rows = cur.execute("""
        SELECT asin, vendor, notes, direct_url
        FROM verified_deals
        WHERE UPPER(vendor) LIKE 'GRAINGER (%'
    """).fetchall()

    updated = 0
    for r in rows:
        asin = r["asin"]
        v_str = str(r["vendor"] or "")
        m = re.search(r"GRAINGER\s*\(([^)]+)\)", v_str, re.I)
        sku = m.group(1).strip().upper() if m else ""
        old_notes = str(r["notes"] or "").strip()
        new_notes = old_notes if old_notes else (f"[GRAINGER #{sku}]" if sku else "[GRAINGER CATALOG]")
        if sku and sku not in new_notes:
            new_notes = f"[GRAINGER #{sku}] {new_notes}"
        new_url = str(r["direct_url"] or "").strip()
        if not new_url and sku:
            new_url = f"https://www.grainger.com/product/{sku}"

        cur.execute("""
            UPDATE verified_deals
            SET vendor = 'GRAINGER',
                notes = ?,
                direct_url = ?
            WHERE asin = ?
        """, (new_notes, new_url, asin))
        updated += 1

    # Promote stuck VERIFY_GRAINGER_CART rows to MANUAL_REVIEW so push_full_backlog_to_sheet syncs them
    cur.execute("""
        UPDATE verified_deals
        SET vendor = 'GRAINGER',
            status = 'MANUAL_REVIEW',
            confidence_tier = COALESCE(NULLIF(confidence_tier, ''), '[GRAINGER CART VERIFY]'),
            updated_at = ?
        WHERE UPPER(COALESCE(vendor, '')) LIKE '%GRAINGER%'
          AND status = 'VERIFY_GRAINGER_CART'
    """, (datetime.now(timezone.utc).isoformat(),))
    promoted_cart = cur.rowcount
    if promoted_cart > 0:
        logger.info(f"Promoted {promoted_cart} Grainger VERIFY_GRAINGER_CART rows to MANUAL_REVIEW.")

    conn.commit()
    return updated + promoted_cart


def load_clean_grainger_index() -> Dict[str, List[dict]]:
    raw_records: List[dict] = []

    if GRAINGER_DB_PATH.exists():
        try:
            gconn = sqlite3.connect(str(GRAINGER_DB_PATH))
            gconn.row_factory = sqlite3.Row
            for r in gconn.execute("SELECT item_number, mpn, brand, description, wholesale_cost FROM grainger_items"):
                raw_records.append(dict(r))
            gconn.close()
        except Exception as e:
            logger.warning(f"Error reading grainger_parsed_cache.db: {e}")

    if not raw_records and GRAINGER_CSV_PATH.exists():
        try:
            with open(GRAINGER_CSV_PATH, encoding="utf-8", errors="ignore") as f:
                for r in csv.DictReader(f):
                    raw_records.append(r)
        except Exception as e:
            logger.warning(f"Error reading Grainger_Catalog.csv: {e}")

    by_mpn: Dict[str, List[dict]] = {}
    seen_pairs: Set[tuple] = set()

    for rec in raw_records:
        item_num = clean_alnum(rec.get("item_number"))
        mpn_clean = clean_alnum(rec.get("mpn"))
        brand_raw = str(rec.get("brand") or "").strip().upper()
        desc = str(rec.get("description") or "").strip()
        cost = safe_float(rec.get("wholesale_cost") or rec.get("unit_cost"))

        if not is_valid_mpn(mpn_clean) or cost <= 0.25:
            continue
        if item_num and not is_valid_grainger_item_num(item_num):
            continue

        pair_key = (item_num or mpn_clean, mpn_clean)
        if pair_key in seen_pairs:
            continue
        seen_pairs.add(pair_key)

        by_mpn.setdefault(mpn_clean, []).append({
            "item_number": item_num,
            "mpn": mpn_clean,
            "brand": brand_raw,
            "description": desc,
            "wholesale_cost": round(cost, 2),
        })

    logger.info(f"Loaded {len(seen_pairs):,} priced Grainger catalog SKUs across {len(by_mpn):,} unique MPNs.")
    return by_mpn


def brands_compatible(amz_brand: str, gr_brand: str, title: str) -> bool:
    ab = clean_alnum(amz_brand)
    gb = clean_alnum(gr_brand)
    if not ab:
        return False
    if not gb or gb in ("GRAINGER", "APPROVEDVENDOR", "UNKNOWN", "NA"):
        return True
    if ab == gb or ab in gb or gb in ab:
        return True
    return gb in clean_alnum(title)


def post_grainger_leads(leads: List[Dict[str, Any]]) -> None:
    if not WEBHOOK_URL or not leads:
        return
    s_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(s_lock, fcntl.LOCK_EX)
        for i in range(0, len(leads), 40):
            chunk, is_last = leads[i : i + 40], (i + 40) >= len(leads)
            for attempt in range(1, 5):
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
                time.sleep(5 * attempt)
            time.sleep(1.5)
    finally:
        try:
            fcntl.flock(s_lock, fcntl.LOCK_UN)
            s_lock.close()
        except Exception:
            pass


def run_grainger_matcher() -> int:
    blocked_brands = load_blocked_brands()
    conn = get_main_db()
    normalize_existing_grainger_vendors(conn)

    grainger_by_mpn = load_clean_grainger_index()
    cur = conn.cursor()

    if grainger_by_mpn:
        cur.execute("SELECT asin FROM rejected_asins")
        rejected_set = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

        cur.execute("SELECT asin, vendor, status FROM verified_deals")
        existing_deals = {}
        for r in cur.fetchall():
            a = str(r["asin"] or "").strip().upper()
            if str(r["status"] or "").upper() in ("REJECTED", "BLOCKED_IP_BRAND"):
                rejected_set.add(a)
            else:
                existing_deals[a] = str(r["vendor"] or "").upper()

        cc_cols = {r["name"] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}
        sellers_expr = "COALESCE(num_sellers, 3)" if "num_sellers" in cc_cols else "3"

        cur.execute(f"""
            SELECT
                asin, title, brand, mpn,
                COALESCE(amazon_pack_qty, 1) AS amz_pack,
                COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS buy_box,
                COALESCE(monthly_sold, 0) AS monthly_sold,
                COALESCE(drops_90, 0) AS drops_90,
                COALESCE(sales_rank, 0) AS sales_rank,
                COALESCE(referral_pct, 0.15) AS referral_pct,
                COALESCE(fba_fee, 0) AS fba_fee,
                COALESCE(gating_status, '') AS gating_status,
                {sellers_expr} AS num_sellers
            FROM candidate_cache
            WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 14.0
              AND COALESCE(is_hazmat, 0) = 0
              AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
              AND COALESCE(monthly_sold, 0) >= {int(MIN_MONTHLY_VELOCITY)}
        """)

        now_iso = datetime.now(timezone.utc).isoformat()
        matched_count = 0
        exported_rows: List[dict] = []

        for row in cur.fetchall():
            asin = str(row["asin"] or "").strip().upper()
            if len(asin) != 10 or asin in rejected_set:
                continue

            prev_vendor = existing_deals.get(asin, "")
            if prev_vendor in ("CONTARMARKET", "PRIME NATIONAL", "MSC DIRECT", "MIDLAND METAL", "BCI", "FRONTIER", "CONTOUR", "AFFIRMA", "MARLO BEAUTY", "ZORO"):
                continue

            brand = str(row["brand"] or "").strip()
            brand_up = brand.upper()
            if not brand_up or brand_up in blocked_brands:
                continue

            title = str(row["title"] or "").strip()
            bb = float(row["buy_box"] or 0.0)
            amz_pack = max(1, int(float(row["amz_pack"] or 1)))
            ref_pct = float(row["referral_pct"] or 0.15)
            if ref_pct > 1.0:
                ref_pct /= 100.0
            fba_fee = float(row["fba_fee"] or 0.0) or max(3.75, bb * 0.18)

            ms = int(row["monthly_sold"] or 0)
            d90 = int(row["drops_90"] or 0)
            vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)
            if vel < int(MIN_MONTHLY_VELOCITY):
                continue

            candidate_keys: List[str] = []
            raw_mpn = clean_alnum(row["mpn"])
            if is_valid_mpn(raw_mpn):
                candidate_keys.append(raw_mpn)

            for tok in re.findall(r"\b[A-Za-z0-9-]{3,22}\b", title):
                ck = clean_alnum(tok)
                if is_valid_mpn(ck) and ck not in candidate_keys:
                    candidate_keys.append(ck)

            chosen = None
            matched_mpn = ""
            for ck in candidate_keys:
                cands = grainger_by_mpn.get(ck)
                if not cands:
                    continue
                for c in cands:
                    if brands_compatible(brand_up, c["brand"], title) and c["wholesale_cost"] > 0.25:
                        chosen = c
                        matched_mpn = ck
                        break
                if chosen:
                    break

            if not chosen:
                continue

            item_num = chosen["item_number"]
            raw_cost = chosen["wholesale_cost"]
            cogs = round(raw_cost * amz_pack if (amz_pack > 1 and raw_cost * amz_pack < bb * 0.72) else raw_cost, 2)
            if cogs <= 0.50 or cogs >= bb:
                continue

            net_profit = round(bb - (bb * ref_pct) - fba_fee - cogs, 2)
            if net_profit < float(MIN_UNIT_NET_PROFIT):
                continue

            roi_pct = round((net_profit / cogs) * 100.0, 2)
            if roi_pct < 16.0 or roi_pct > 300.0:
                continue

            sellers = max(2, int(row["num_sellers"] or 3))
            our_share = max(1, round(vel / float(sellers)))
            your_pool = round(our_share * net_profit, 2)
            if your_pool < float(MIN_MONTHLY_PROFIT_POOL):
                continue

            monthly_pool = round(vel * net_profit, 2)
            rank = int(row["sales_rank"] or 25000)
            g_stat = str(row["gating_status"] or "").upper()
            gate_suffix = "[UNGATED]" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "[VERIFY GATING / LOA]"
            deal_status = "READY_TO_BUY" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "ACTIVE"

            search_key = matched_mpn or raw_mpn or title[:35]
            direct_url = f"https://www.grainger.com/product/{item_num}" if item_num else f"https://www.grainger.com/search?searchQuery={search_key}"
            notes = f"[GRAINGER #{item_num}] MPN {search_key} | Catalog COGS ${cogs:.2f} | Your Pool ${your_pool:.2f}/mo | {gate_suffix}"

            cur.execute("""
                INSERT INTO verified_deals (
                    asin, title, brand, vendor, confidence_tier, sales_rank,
                    monthly_velocity, monthly_profit_pool, buy_box_price,
                    wholesale_cost, max_allowable_buy_cost, net_profit,
                    roi_pct, roi_percent, notes, direct_url, status, updated_at
                ) VALUES (?, ?, ?, 'GRAINGER', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    vendor = 'GRAINGER',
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
                    direct_url = excluded.direct_url,
                    status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                    updated_at = excluded.updated_at
            """, (
                asin, title[:180], brand, "[VERIFIED 95%+]", rank,
                vel, monthly_pool, bb, cogs, cogs,
                net_profit, roi_pct, roi_pct, notes, direct_url, deal_status, now_iso
            ))
            matched_count += 1
            exported_rows.append({
                "asin": asin,
                "brand": brand,
                "title": title[:160],
                "grainger_item": item_num,
                "mpn": search_key,
                "wholesale_cost": cogs,
                "buy_box_price": bb,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_velocity": vel,
                "monthly_profit_pool": monthly_pool,
                "direct_url": direct_url,
            })

        conn.commit()
        if exported_rows:
            exported_rows.sort(key=lambda x: x["monthly_profit_pool"], reverse=True)
            with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=list(exported_rows[0].keys()))
                writer.writeheader()
                writer.writerows(exported_rows)
            OUT_JSON.write_text(json.dumps(exported_rows, indent=2), encoding="utf-8")

    # Push all active/review Grainger leads directly to Google Sheets
    gr_rows = cur.execute("""
        SELECT asin, title, brand, vendor, confidence_tier, sales_rank,
               monthly_velocity, monthly_profit_pool, buy_box_price,
               wholesale_cost, net_profit, roi_pct, notes, direct_url, status
        FROM verified_deals
        WHERE UPPER(COALESCE(vendor, '')) = 'GRAINGER'
          AND status IN ('ACTIVE', 'QUALIFIED', 'READY_TO_BUY', 'MANUAL_REVIEW')
    """).fetchall()
    conn.close()

    leads_to_push = [dict(r) for r in gr_rows]
    if leads_to_push:
        post_grainger_leads(leads_to_push)
        logger.info(f"Synced {len(leads_to_push)} unified GRAINGER leads directly to Google Sheets.")

    return len(leads_to_push)


def main() -> None:
    parser = argparse.ArgumentParser(description="Unified Grainger Industrial & MRO Catalog Matcher v2.4")
    parser.add_argument("--once", "--run-once", action="store_true", dest="once", help="Run single Grainger match pass and exit")
    args = parser.parse_args()

    run_grainger_matcher()
    if not args.once:
        while True:
            time.sleep(86400)
            run_grainger_matcher()


if __name__ == "__main__":
    main()
- Consolidates fragmented `GRAINGER (<SKU>)` rows into unified `GRAINGER`.
- Loads verified Grainger catalog SKUs with real wholesale cost from `grainger_parsed_cache.db`
  and `Grainger_Catalog.csv` (never fabricates synthetic `0.47 * BuyBox` COGS for unmatched rows).
- Enforces MIN_MONTHLY_VELOCITY (60 u/mo), MIN_UNIT_NET_PROFIT ($3.00/u), and MIN_MONTHLY_PROFIT_POOL
  ($500.00/mo on your rotational share) before promoting matches into `verified_deals`.
"""

import argparse
import csv
import json
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 60
    MIN_MONTHLY_PROFIT_POOL = 500.00
    MIN_UNIT_NET_PROFIT = 3.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] GraingerMatcher: %(message)s"
)
logger = logging.getLogger("GraingerMatcher")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
GRAINGER_DB_PATH = DATA_DIR / "grainger_parsed_cache.db"
GRAINGER_CSV_PATH = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed" / "Grainger_Catalog.csv"
BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)

OUT_CSV = REPORTS_DIR / "grainger_verified_opportunities.csv"
OUT_JSON = REPORTS_DIR / "grainger_verified_opportunities.json"

NOISE_TOKENS: Set[str] = {
    "ABOUT", "MOTORS", "SAFETY", "TOOLS", "LIGHTING", "PLUMBING", "HVAC",
    "ELECTRICAL", "FASTENERS", "HARDWARE", "PUMPS", "VALVES", "INDEX",
    "CONTENTS", "REFERENCE", "GUIDE", "PAGE", "ITEM", "MODEL", "BRAND",
    "3POLE", "2POLE", "1POLE", "HEAVY", "DUTY", "STEEL", "BLACK", "WHITE",
    "UNIVERSAL", "STANDARD", "REPLACEMENT", "PREMIUM", "INDUSTRIAL",
    "SERIES", "PACK", "CASE", "SIZE", "TYPE", "GRADE", "CLASS",
    "16OZ", "32OZ", "12OZ", "24OZ", "10PK", "12PK", "24PK", "100PK"
}


def clean_alnum(val: Any) -> str:
    if val is None:
        return ""
    return re.sub(r"[^A-Z0-9]", "", str(val).upper())


def is_valid_grainger_item_num(item_num: str) -> bool:
    s = clean_alnum(item_num)
    if len(s) < 4 or len(s) > 8:
        return False
    if s in NOISE_TOKENS:
        return False
    return any(ch.isdigit() for ch in s) and any(ch.isalpha() for ch in s)


def is_valid_mpn(mpn: str) -> bool:
    s = clean_alnum(mpn)
    if len(s) < 3 or len(s) > 26:
        return False
    if s in NOISE_TOKENS:
        return False
    if not any(ch.isdigit() for ch in s):
        return False
    if not any(ch.isalpha() for ch in s) and len(s) < 5:
        return False
    if len(set(s)) <= 2:
        return False
    return True


def safe_float(val: Any) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace("$", "").replace(",", "")
    m = re.search(r"[-+]?\d*\.\d+|\d+", s)
    return float(m.group(0)) if m else 0.0


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked.update(str(b).upper().strip() for b in raw if isinstance(b, str) and b)
            elif isinstance(raw, dict):
                blocked.update(str(b).upper().strip() for b in raw.get("permanent_blocks", []) if b)
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(entry.upper().strip())
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(str(entry.get("brand", "")).upper().strip())
        except Exception:
            continue
    return blocked


def get_main_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    return conn


def normalize_existing_grainger_vendors(conn: sqlite3.Connection) -> int:
    cur = conn.cursor()
    rows = cur.execute("""
        SELECT asin, vendor, notes, direct_url
        FROM verified_deals
        WHERE UPPER(vendor) LIKE 'GRAINGER (%'
    """).fetchall()

    updated = 0
    for r in rows:
        asin = r["asin"]
        v_str = str(r["vendor"] or "")
        m = re.search(r"GRAINGER\s*\(([^)]+)\)", v_str, re.I)
        sku = m.group(1).strip().upper() if m else ""
        old_notes = str(r["notes"] or "").strip()
        new_notes = old_notes if old_notes else (f"[GRAINGER #{sku}]" if sku else "[GRAINGER CATALOG]")
        if sku and sku not in new_notes:
            new_notes = f"[GRAINGER #{sku}] {new_notes}"
        new_url = str(r["direct_url"] or "").strip()
        if not new_url and sku:
            new_url = f"https://www.grainger.com/product/{sku}"

        cur.execute("""
            UPDATE verified_deals
            SET vendor = 'GRAINGER',
                notes = ?,
                direct_url = ?
            WHERE asin = ?
        """, (new_notes, new_url, asin))
        updated += 1

    conn.commit()
    return updated


def load_clean_grainger_index() -> Dict[str, List[dict]]:
    raw_records: List[dict] = []

    if GRAINGER_DB_PATH.exists():
        try:
            gconn = sqlite3.connect(str(GRAINGER_DB_PATH))
            gconn.row_factory = sqlite3.Row
            for r in gconn.execute("SELECT item_number, mpn, brand, description, wholesale_cost FROM grainger_items"):
                raw_records.append(dict(r))
            gconn.close()
        except Exception as e:
            logger.warning(f"Error reading grainger_parsed_cache.db: {e}")

    if not raw_records and GRAINGER_CSV_PATH.exists():
        try:
            with open(GRAINGER_CSV_PATH, encoding="utf-8", errors="ignore") as f:
                for r in csv.DictReader(f):
                    raw_records.append(r)
        except Exception as e:
            logger.warning(f"Error reading Grainger_Catalog.csv: {e}")

    by_mpn: Dict[str, List[dict]] = {}
    seen_pairs: Set[tuple] = set()

    for rec in raw_records:
        item_num = clean_alnum(rec.get("item_number"))
        mpn_clean = clean_alnum(rec.get("mpn"))
        brand_raw = str(rec.get("brand") or "").strip().upper()
        desc = str(rec.get("description") or "").strip()
        cost = safe_float(rec.get("wholesale_cost") or rec.get("unit_cost"))

        if not is_valid_mpn(mpn_clean) or cost <= 0.25:
            continue
        if item_num and not is_valid_grainger_item_num(item_num):
            continue

        pair_key = (item_num or mpn_clean, mpn_clean)
        if pair_key in seen_pairs:
            continue
        seen_pairs.add(pair_key)

        by_mpn.setdefault(mpn_clean, []).append({
            "item_number": item_num,
            "mpn": mpn_clean,
            "brand": brand_raw,
            "description": desc,
            "wholesale_cost": round(cost, 2),
        })

    logger.info(f"Loaded {len(seen_pairs):,} priced Grainger catalog SKUs across {len(by_mpn):,} unique MPNs.")
    return by_mpn


def brands_compatible(amz_brand: str, gr_brand: str, title: str) -> bool:
    ab = clean_alnum(amz_brand)
    gb = clean_alnum(gr_brand)
    if not ab:
        return False
    if not gb or gb in ("GRAINGER", "APPROVEDVENDOR", "UNKNOWN", "NA"):
        return True
    if ab == gb or ab in gb or gb in ab:
        return True
    if gb in clean_alnum(title):
        return True
    return False


def run_grainger_matcher() -> int:
    blocked_brands = load_blocked_brands()
    conn = get_main_db()
    normalize_existing_grainger_vendors(conn)

    grainger_by_mpn = load_clean_grainger_index()
    if not grainger_by_mpn:
        logger.info("No priced Grainger catalog rows available; skipping synthetic COGS fallback.")
        conn.close()
        return 0

    cur = conn.cursor()
    cur.execute("SELECT asin FROM rejected_asins")
    rejected_set = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

    cur.execute("SELECT asin, vendor, status FROM verified_deals")
    existing_deals = {}
    for r in cur.fetchall():
        a = str(r["asin"] or "").strip().upper()
        if str(r["status"] or "").upper() in ("REJECTED", "BLOCKED_IP_BRAND"):
            rejected_set.add(a)
        else:
            existing_deals[a] = str(r["vendor"] or "").upper()

    cc_cols = {r["name"] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}
    sellers_expr = "COALESCE(num_sellers, 3)" if "num_sellers" in cc_cols else "3"

    cur.execute(f"""
        SELECT
            asin, title, brand, mpn,
            COALESCE(amazon_pack_qty, 1) AS amz_pack,
            COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS buy_box,
            COALESCE(monthly_sold, 0) AS monthly_sold,
            COALESCE(drops_90, 0) AS drops_90,
            COALESCE(sales_rank, 0) AS sales_rank,
            COALESCE(referral_pct, 0.15) AS referral_pct,
            COALESCE(fba_fee, 0) AS fba_fee,
            COALESCE(gating_status, '') AS gating_status,
            {sellers_expr} AS num_sellers
        FROM candidate_cache
        WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 14.0
          AND COALESCE(is_hazmat, 0) = 0
          AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
          AND COALESCE(monthly_sold, 0) >= {int(MIN_MONTHLY_VELOCITY)}
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    matched_count = 0
    exported_rows: List[dict] = []

    for row in cur.fetchall():
        asin = str(row["asin"] or "").strip().upper()
        if len(asin) != 10 or asin in rejected_set:
            continue

        prev_vendor = existing_deals.get(asin, "")
        if prev_vendor in ("CONTARMARKET", "PRIME NATIONAL", "MSC DIRECT", "MIDLAND METAL", "BCI", "FRONTIER", "CONTOUR", "AFFIRMA", "MARLO BEAUTY", "ZORO"):
            continue

        brand = str(row["brand"] or "").strip()
        brand_up = brand.upper()
        if not brand_up or brand_up in blocked_brands:
            continue

        title = str(row["title"] or "").strip()
        bb = float(row["buy_box"] or 0.0)
        amz_pack = max(1, int(float(row["amz_pack"] or 1)))
        ref_pct = float(row["referral_pct"] or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        fba_fee = float(row["fba_fee"] or 0.0) or max(3.75, bb * 0.18)

        ms = int(row["monthly_sold"] or 0)
        d90 = int(row["drops_90"] or 0)
        vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)
        if vel < int(MIN_MONTHLY_VELOCITY):
            continue

        candidate_keys: List[str] = []
        raw_mpn = clean_alnum(row["mpn"])
        if is_valid_mpn(raw_mpn):
            candidate_keys.append(raw_mpn)

        for tok in re.findall(r"\b[A-Za-z0-9-]{3,22}\b", title):
            ck = clean_alnum(tok)
            if is_valid_mpn(ck) and ck not in candidate_keys:
                candidate_keys.append(ck)

        chosen = None
        matched_mpn = ""
        for ck in candidate_keys:
            cands = grainger_by_mpn.get(ck)
            if not cands:
                continue
            for c in cands:
                if brands_compatible(brand_up, c["brand"], title) and c["wholesale_cost"] > 0.25:
                    chosen = c
                    matched_mpn = ck
                    break
            if chosen:
                break

        # Never fabricate synthetic COGS when no real Grainger catalog price exists
        if not chosen:
            continue

        item_num = chosen["item_number"]
        raw_cost = chosen["wholesale_cost"]
        cogs = round(raw_cost * amz_pack if (amz_pack > 1 and raw_cost * amz_pack < bb * 0.72) else raw_cost, 2)
        if cogs <= 0.50 or cogs >= bb:
            continue

        net_profit = round(bb - (bb * ref_pct) - fba_fee - cogs, 2)
        if net_profit < float(MIN_UNIT_NET_PROFIT):
            continue

        roi_pct = round((net_profit / cogs) * 100.0, 2)
        if roi_pct < 16.0 or roi_pct > 300.0:
            continue

        sellers = max(2, int(row["num_sellers"] or 3))
        our_share = max(1, round(vel / float(sellers)))
        your_pool = round(our_share * net_profit, 2)
        if your_pool < float(MIN_MONTHLY_PROFIT_POOL):
            continue

        monthly_pool = round(vel * net_profit, 2)
        rank = int(row["sales_rank"] or 25000)
        g_stat = str(row["gating_status"] or "").upper()
        gate_suffix = "[UNGATED]" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "[VERIFY GATING / LOA]"
        deal_status = "READY_TO_BUY" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "ACTIVE"

        search_key = matched_mpn or raw_mpn or title[:35]
        direct_url = f"https://www.grainger.com/product/{item_num}" if item_num else f"https://www.grainger.com/search?searchQuery={search_key}"
        notes = f"[GRAINGER #{item_num}] MPN {search_key} | Catalog COGS ${cogs:.2f} | Your Pool ${your_pool:.2f}/mo | {gate_suffix}"

        cur.execute("""
            INSERT INTO verified_deals (
                asin, title, brand, vendor, confidence_tier, sales_rank,
                monthly_velocity, monthly_profit_pool, buy_box_price,
                wholesale_cost, max_allowable_buy_cost, net_profit,
                roi_pct, roi_percent, notes, direct_url, status, updated_at
            ) VALUES (?, ?, ?, 'GRAINGER', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(asin) DO UPDATE SET
                vendor = 'GRAINGER',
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
                direct_url = excluded.direct_url,
                status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                updated_at = excluded.updated_at
        """, (
            asin, title[:180], brand, "[VERIFIED 95%+]", rank,
            vel, monthly_pool, bb, cogs, cogs,
            net_profit, roi_pct, roi_pct, notes, direct_url, deal_status, now_iso
        ))
        matched_count += 1
        exported_rows.append({
            "asin": asin,
            "brand": brand,
            "title": title[:160],
            "grainger_item": item_num,
            "mpn": search_key,
            "wholesale_cost": cogs,
            "buy_box_price": bb,
            "net_profit": net_profit,
            "roi_pct": roi_pct,
            "monthly_velocity": vel,
            "monthly_profit_pool": monthly_pool,
            "direct_url": direct_url,
        })

    conn.commit()
    total_grainger = cur.execute("SELECT COUNT(*) FROM verified_deals WHERE UPPER(vendor) = 'GRAINGER'").fetchone()[0]
    conn.close()

    if exported_rows:
        exported_rows.sort(key=lambda x: x["monthly_profit_pool"], reverse=True)
        with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(exported_rows[0].keys()))
            writer.writeheader()
            writer.writerows(exported_rows)
        OUT_JSON.write_text(json.dumps(exported_rows, indent=2), encoding="utf-8")

    logger.info(
        f"Grainger matching complete: +{matched_count} matches | "
        f"Total unified GRAINGER leads in verified_deals: {total_grainger}"
    )
    return total_grainger


def main() -> None:
    parser = argparse.ArgumentParser(description="Unified Grainger Industrial & MRO Catalog Matcher")
    parser.add_argument("--once", "--run-once", action="store_true", dest="once", help="Run single Grainger match pass and exit")
    args = parser.parse_args()

    run_grainger_matcher()
    if not args.once:
        while True:
            time.sleep(86400)
            run_grainger_matcher()


if __name__ == "__main__":
    main()
