#!/usr/bin/env python3
"""
tools/push_full_backlog_to_sheet.py (v20.80 — 30,000 Lead Scale + All 21 Distributor Tabs + True POST Check)
-----------------------------------------------------------------------------------------------------------
- Scales backlog streaming up to 30,000 leads (`--max-modeled 30000`) by lowering unmapped
  `candidate_cache` gates to `vel >= 15 u/mo`, `our_share >= 3.0 u/mo`, `net >= $1.50/u`, and
  `our_monthly_profit >= $40.00/mo`.
- Fixes Google Apps Script 302 redirect silent-drop bug (requires `status in ("ok", "success")` and
  `action` confirmation).
- Includes ALL non-rejected `verified_deals` statuses (`ACTIVE`, `QUALIFIED`, `READY_TO_BUY`,
  `READY FOR ORDER`, `NEEDS_KEEPA_HYDRATION`, `MANUAL_REVIEW`, `SIZE_MISMATCH_REVIEW`,
  `VERIFY_GRAINGER_CART`, `PO #1 FINALIZED`, and resurrected `LOW_VELOCITY_PRUNED`) meeting
  `MIN_VERIFIED_BB = $6.50`, `MIN_VERIFIED_VELOCITY = 10 u/mo`, `MIN_VERIFIED_NET = $1.50/u`.
- Queries ALL `matched_vendor` rows in `candidate_cache` and joins direct-ASIN rows from
  `catalog_ingest_queue` so every distributor tab populates without burning extra Keepa tokens.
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
import urllib.parse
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

# Verified distributor tab floors ($6.50 min BB, >= 10 u/mo, >= $1.50/u)
MIN_VERIFIED_BB = 6.50
MIN_VERIFIED_VELOCITY = 10
MIN_VERIFIED_NET_PROFIT = 1.50
MIN_VERIFIED_PROFIT_POOL = 35.00

# Modeled unmapped candidate_cache floors (tuned to populate up to 30,000 leads)
MIN_MODELED_BB = 9.50
MIN_MODELED_VELOCITY = 15
MIN_MODELED_SHARE = 3.0
MIN_MODELED_NET_PROFIT = 1.50
MIN_MODELED_PROFIT_POOL = 40.00

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv(
            "WEBHOOK_URL",
            "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec"
        )
    )
).strip()

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
IP_FILE = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
PROCESS_LOCK = Path("/tmp/push_full_backlog.lock")

BLOCKED_ASINS = {"B0FHHLY2D7", "B0GFTK78F2", "B00000TEST"}
BLOCKED_TITLE_TERMS = (
    "ceiling fan", "chandelier", "pendant light", "floor lamp",
    "table lamp", "area rug", "shirt", "t-shirt", "hoodie", "sneakers"
)

VENDOR_ALIASES = {
    "EEDISTRIBUTION": "EE DISTRIBUTION",
    "EE DISTRIBUTION": "EE DISTRIBUTION",
    "JB": "JB TOOLS",
    "JB TOOLS": "JB TOOLS",
    "FRONTIER": "FRONTIER CO-OP",
    "FRONTIER CO-OP": "FRONTIER CO-OP",
    "FRONTIER COOP": "FRONTIER CO-OP",
    "MARLO": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY SUPPLY": "MARLO BEAUTY SUPPLY",
    "MIDLAND": "MIDLAND METAL",
    "MIDLAND METAL": "MIDLAND METAL",
    "MOTION": "MOTION INDUSTRIES",
    "MOTION INDUSTRIES": "MOTION INDUSTRIES",
    "GLOBAL": "GLOBAL INDUSTRIAL",
    "GLOBAL INDUSTRIAL": "GLOBAL INDUSTRIAL",
    "MSC": "MSC DIRECT",
    "MSC DIRECT": "MSC DIRECT",
    "ATLANTIC": "ATLANTIC SPICE",
    "ATLANTIC SPICE": "ATLANTIC SPICE",
    "LOLLICUP": "LOLLICUPSTORE",
    "LOLLICUPSTORE": "LOLLICUPSTORE",
    "PETEDGE": "PETEDGE",
    "IMPERIAL": "IMPERIAL DADE",
    "IMPERIAL DADE": "IMPERIAL DADE",
    "PRIME NATIONAL": "PRIME NATIONAL",
    "CLEARBRAND": "CLEARBRAND",
    "AFFIRMA": "AFFIRMA",
    "CONTARMARKET": "CONTARMARKET",
    "FASTENAL": "FASTENAL",
    "FERGUSON": "FERGUSON",
    "GRAINGER": "GRAINGER",
    "ZORO": "ZORO",
    "BCI": "BCI",
}

PRIORITY_NEW_VENDORS = set(VENDOR_ALIASES.values())

EXCLUDED_VD_STATUSES = {
    "REJECTED",
    "BLOCKED_IP_BRAND",
    "DISMISSED",
    "PRIVATE_LABEL_TRAP",
    "NO_CATALOG_MATCH",
    "UNMAPPED_CANDIDATE",
    "FILTERED",
}


def get_db_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=90.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA busy_timeout = 90000")
    return conn


def execute_write_with_retry(conn: sqlite3.Connection, fn, max_retries: int = 15) -> None:
    for attempt in range(1, max_retries + 1):
        try:
            conn.execute("BEGIN IMMEDIATE")
            fn(conn.cursor())
            conn.execute("COMMIT")
            return
        except sqlite3.OperationalError:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            if attempt >= max_retries:
                raise
            time.sleep(min(10.0, 0.5 * attempt + random.uniform(0.1, 0.6)))
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(raw, list):
                blocked |= {str(b).strip().upper() for b in raw if isinstance(b, str) and b.strip()}
            elif isinstance(raw, dict):
                blocked |= {str(b).strip().upper() for b in raw.get("permanent_blocks", []) if str(b).strip()}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry.strip():
                        blocked.add(entry.strip().upper())
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        b = str(entry.get("brand", "")).strip().upper()
                        if b:
                            blocked.add(b)
        except Exception:
            pass
    return blocked


def normalize_vendor_name(vendor: str) -> str:
    if not vendor:
        return ""
    v = str(vendor).strip()
    if re.match(r"^GRAINGER\s*\(", v, re.I):
        return "GRAINGER"
    v_up = re.sub(r"\s+", " ", v.upper()).strip()
    if v_up in VENDOR_ALIASES:
        return VENDOR_ALIASES[v_up]
    return v


def is_verified_vendor(vendor: str) -> bool:
    if not vendor:
        return False
    v = normalize_vendor_name(vendor).strip().lower()
    if (
        not v
        or "unmapped" in v
        or "contour" in v
        or v.startswith("target brand:")
        or v in ("unknown", "none", "local hub", "distributor catalog")
    ):
        return False
    return True


def is_discovery_lead(conf_tier: str, notes: str) -> bool:
    blob = f"{conf_tier} {notes}".upper()
    return (
        "KEEPA" in blob
        or "DISCOVERY" in blob
        or "CATALOG TITLE MATCH" in blob
        or "VERIFY " in blob
    )


def build_direct_vendor_url(vendor: str, mpn: str, upc: str, title: str, existing_url: str = "") -> str:
    if existing_url and existing_url.startswith("http"):
        return existing_url
    v_up = normalize_vendor_name(vendor).upper()
    q = urllib.parse.quote_plus((mpn or upc or title[:45] or "").strip())
    if not q:
        return ""
    if "GRAINGER" in v_up:
        return f"https://www.grainger.com/search?searchQuery={q}"
    if "ZORO" in v_up:
        return f"https://www.zoro.com/search?q={q}"
    if "FASTENAL" in v_up:
        return f"https://www.fastenal.com/product/all?term={q}"
    if "FERGUSON" in v_up:
        return f"https://www.ferguson.com/search/{q}"
    if "JB TOOLS" in v_up:
        return f"https://www.jbtools.com/search?q={q}"
    if "PETEDGE" in v_up:
        return f"https://www.petedge.com/catalogsearch/result/?q={q}"
    if "MARLO" in v_up:
        return f"https://www.marlobeauty.com/search?q={q}"
    if "EE DISTRIBUTION" in v_up:
        return f"https://www.eedistribution.com/search?q={q}"
    if "FRONTIER" in v_up:
        return f"https://www.frontiercoop.com/catalogsearch/result/?q={q}"
    if "ATLANTIC SPICE" in v_up:
        return f"https://www.atlanticspice.com/search?q={q}"
    if "MSC" in v_up:
        return f"https://www.mscdirect.com/browse/tn?searchterm={q}"
    if "MIDLAND" in v_up:
        return f"https://www.midlandindustries.com/search?q={q}"
    if "MOTION" in v_up:
        return f"https://www.motion.com/products/search?q={q}"
    if "IMPERIAL" in v_up:
        return f"https://www.imperialdade.com/search?q={q}"
    if "GLOBAL INDUSTRIAL" in v_up:
        return f"https://www.globalindustrial.com/searchResult?q={q}"
    if "CLEARBRAND" in v_up:
        return f"https://www.clearbrand.com/search?q={q}"
    if "LOLLICUP" in v_up:
        return f"https://lollicupstore.com/search?q={q}"
    if "BCI" in v_up:
        return f"https://www.bcidist.com/search?q={q}"
    if "AFFIRMA" in v_up:
        return f"https://affirmadistribution.com/search?q={q}"
    if "CONTARMARKET" in v_up:
        return f"https://contarmarket.com/search?q={q}"
    return ""


def collect_backlog_leads(
    conn: sqlite3.Connection,
    max_modeled: int = 30000,
    reset_sync: bool = False,
) -> List[Dict[str, Any]]:
    blocked_brands = load_blocked_brands()

    def _init_and_normalize(c: sqlite3.Cursor) -> None:
        c.execute("""
            CREATE TABLE IF NOT EXISTS sheet_synced_leads (
                asin TEXT PRIMARY KEY,
                synced_at INTEGER
            )
        """)

        for raw_v, canonical_v in VENDOR_ALIASES.items():
            c.execute(
                "UPDATE verified_deals SET vendor = ? WHERE UPPER(TRIM(COALESCE(vendor, ''))) = ? AND vendor != ?",
                (canonical_v, raw_v, canonical_v),
            )

        # Resurrect previously pruned verified/discovery deals meeting the inclusive $6.50 / 10 u/mo floor
        c.execute("""
            UPDATE verified_deals
            SET status = 'ACTIVE'
            WHERE status = 'LOW_VELOCITY_PRUNED'
              AND COALESCE(wholesale_cost, 0) > 0.05
              AND COALESCE(monthly_velocity, 0) >= ?
              AND COALESCE(net_profit, 0) >= ?
        """, (int(MIN_VERIFIED_VELOCITY), float(MIN_VERIFIED_NET_PROFIT)))

        if reset_sync:
            c.execute("DELETE FROM sheet_synced_leads")

    execute_write_with_retry(conn, _init_and_normalize)

    cur = conn.cursor()
    already_synced: Set[str] = {
        str(r[0]).strip().upper()
        for r in cur.execute("SELECT asin FROM sheet_synced_leads").fetchall()
        if r and r[0]
    }

    # Build a fast candidate_cache lookup map so NEEDS_KEEPA_HYDRATION / partial verified_deals rows can fill missing BB/velocity
    cc_lookup: Dict[str, tuple] = {}
    for crow in cur.execute("""
        SELECT asin, title, brand, upc, mpn, sales_rank, drops_90, monthly_sold,
               avg90_bb, current_bb, referral_pct, fba_fee, num_sellers, amazon_pack_qty
        FROM candidate_cache
    """).fetchall():
        ca = str(crow[0] or "").strip().upper()
        if len(ca) == 10:
            cc_lookup[ca] = crow

    leads_by_asin: Dict[str, Dict[str, Any]] = {}

    # 1) Pull ALL qualifying verified & discovery deals from `verified_deals`
    vd_rows = cur.execute("SELECT * FROM verified_deals ORDER BY monthly_profit_pool DESC").fetchall()
    vd_col_names = [d[0] for d in cur.description]

    for raw_row in vd_rows:
        r = dict(zip(vd_col_names, raw_row))
        asin = str(r.get("asin") or "").strip().upper()
        if len(asin) != 10 or asin in BLOCKED_ASINS:
            continue
        status_up = str(r.get("status") or "").strip().upper()
        if status_up in EXCLUDED_VD_STATUSES:
            continue

        cc = cc_lookup.get(asin)
        brand = str(r.get("brand") or (cc[2] if cc else "") or "").strip()
        if not brand or brand.upper() in blocked_brands:
            continue
        title = str(r.get("title") or (cc[1] if cc else "") or "").strip()
        if not title or any(term in title.lower() for term in BLOCKED_TITLE_TERMS):
            continue

        vendor = normalize_vendor_name(str(r.get("vendor") or ""))
        has_vendor = is_verified_vendor(vendor)
        if not has_vendor:
            vendor = "Unmapped (Needs Catalog Match)"

        bb = float(r.get("buy_box_price") or 0.0)
        if bb <= 0.0 and cc:
            bb = round(min(float(cc[9] or cc[8] or 0), float(cc[8] or cc[9] or 0)), 2)

        cogs = float(r.get("wholesale_cost") or 0.0)
        vel = int(r.get("monthly_velocity") or 0)
        if vel <= 0 and cc:
            vel = int(cc[7] or 0) or max(1, round((int(cc[6] or 0) / 3.0) * 1.15))

        comp_fba = int(r.get("competitive_fba") or 0)
        sellers = int(r.get("total_sellers") or r.get("num_sellers") or (cc[12] if cc else 0) or max(2, comp_fba + 1))
        our_share = int(r.get("our_share_velocity") or max(1, round(vel / float(max(2, sellers)))))

        net = float(r.get("net_profit") or 0.0)
        if net <= 0.0 and bb >= MIN_VERIFIED_BB and cogs > 0.05:
            ref = round(bb * float((cc[10] if cc else 0.15) or 0.15), 2)
            fba = round(float((cc[11] if cc else 3.68) or 3.68), 2)
            net = round(bb - ref - fba - cogs, 2)

        your_monthly_pool = round(our_share * net, 2)
        raw_notes = str(r.get("notes") or f"Your Pool: ${your_monthly_pool:.2f}/mo | Vendor: {vendor}")
        raw_tier = str(r.get("confidence_tier") or "").strip()
        is_finalized_po = ("FINALIZED" in status_up) or ("FINALIZED" in raw_notes.upper())

        if not is_finalized_po:
            if bb < MIN_VERIFIED_BB or cogs <= 0.05 or cogs >= bb:
                continue
            if vel < int(MIN_VERIFIED_VELOCITY) or net < float(MIN_VERIFIED_NET_PROFIT):
                continue
            if not has_vendor and your_monthly_pool < float(MIN_MODELED_PROFIT_POOL):
                continue

        roi = float(r.get("roi_percent") or r.get("roi_pct") or round((net / max(0.01, cogs)) * 100.0, 1))
        pool = float(r.get("monthly_profit_pool") or round(vel * net, 2))
        bsr = int(r.get("sales_rank") or (cc[5] if cc else 0) or 0)
        mpn = str(r.get("mpn") or (cc[4] if cc else "") or "").strip()
        upc = str(r.get("upc") or (cc[3] if cc else "") or "").strip()
        direct_url = build_direct_vendor_url(vendor, mpn, upc, title, str(r.get("direct_url") or ""))

        is_disc = is_discovery_lead(raw_tier, raw_notes)
        if is_finalized_po:
            conf_tier = "[VERIFIED WHOLESALE - PO #1]"
            sheet_status = "PO #1 FINALIZED"
            cost_source = "CATALOG_EXACT"
            prio = -1
        elif has_vendor and is_disc:
            conf_tier = raw_tier or "[KEEPA DISCOVERY — VERIFY QUOTE]"
            sheet_status = "Distributor Discovery (Verify Quote)"
            cost_source = "DISTRIBUTOR_DISCOVERY"
            prio = 0 if vendor.upper() in PRIORITY_NEW_VENDORS else 1
        elif has_vendor:
            conf_tier = raw_tier or "[VERIFIED WHOLESALE]"
            sheet_status = "Ready for Order"
            cost_source = "CATALOG_EXACT"
            prio = 0 if vendor.upper() in PRIORITY_NEW_VENDORS else 1
        else:
            conf_tier = "[UNMAPPED CANDIDATE]"
            sheet_status = "Candidate Cache Target"
            cost_source = "MODELED_ESTIMATE"
            prio = 3

        leads_by_asin[asin] = {
            "asin": asin,
            "title": title,
            "brand": brand,
            "confidence_tier": conf_tier,
            "vendor": vendor,
            "cost_source": cost_source,
            "sales_rank": bsr,
            "monthly_velocity": vel,
            "competitive_fba": comp_fba,
            "total_sellers": max(2, sellers),
            "our_share_velocity": our_share,
            "pack_count": int(r.get("pack_count") or (cc[13] if cc else 1) or 1),
            "buy_box_price": round(bb, 2),
            "wholesale_cost": round(cogs, 2),
            "net_profit": round(net, 2),
            "roi_percent": round(roi, 1),
            "monthly_profit_pool": round(pool, 2),
            "suggested_order_size": max(4, int(r.get("suggested_order_size") or round(our_share * 0.75))),
            "order_url": f"https://www.amazon.com/dp/{asin}",
            "direct_url": direct_url,
            "seller_check_url": f"https://sellercentral.amazon.com/product-search/search?q={asin}",
            "seller_approval_url": f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
            "notes": raw_notes,
            "status": sheet_status,
            "_priority": prio,
        }

    # 2) Pull ALL distributor-matched rows from `candidate_cache` (including $6.50-$13.49 leads)
    matched_cc_rows = cur.execute("""
        SELECT asin, title, brand, upc, mpn, sales_rank, drops_90, monthly_sold,
               avg90_bb, current_bb, referral_pct, fba_fee, num_sellers,
               amazon_pack_qty, wholesale_cost, matched_vendor, status
        FROM candidate_cache
        WHERE TRIM(COALESCE(matched_vendor, '')) != ''
          AND UPPER(TRIM(COALESCE(matched_vendor, ''))) NOT IN ('NONE', 'UNKNOWN', 'UNMAPPED')
          AND COALESCE(wholesale_cost, 0) > 0.05
    """).fetchall()

    for row in matched_cc_rows:
        (
            asin, title, brand, upc, mpn, bsr, d90, msold,
            avg90, curr_bb, ref_pct, fba_fee, sellers,
            pack_qty, w_cost, m_vendor, c_status
        ) = row
        asin = str(asin or "").strip().upper()
        if len(asin) != 10 or asin in leads_by_asin or asin in BLOCKED_ASINS:
            continue
        if str(c_status or "").upper() in ("BLOCKED_IP_BRAND", "REJECTED_IP", "REJECTED", "OVERWEIGHT", "POOR_REVIEWS", "HIGH_RETURN_CATEGORY", "PRIVATE_LABEL_TRAP"):
            continue
        brand = str(brand or "").strip()
        if not brand or brand.upper() in blocked_brands:
            continue
        title = str(title or "").strip()
        if not title or any(term in title.lower() for term in BLOCKED_TITLE_TERMS):
            continue

        vendor = normalize_vendor_name(str(m_vendor or ""))
        if not is_verified_vendor(vendor):
            continue

        bb = round(min(float(curr_bb or avg90 or 0), float(avg90 or curr_bb or 0)), 2)
        if bb < MIN_VERIFIED_BB:
            continue

        vel = int(msold or 0) or max(1, round((int(d90 or 0) / 3.0) * 1.15))
        if vel < int(MIN_VERIFIED_VELOCITY):
            continue

        sellers = max(2, int(sellers or 2))
        our_share = max(1, round(vel / float(sellers)))
        ref = round(bb * float(ref_pct or 0.15), 2)
        fba = round(float(fba_fee or 3.68), 2)
        cogs = round(float(w_cost), 2)
        net = round(bb - ref - fba - cogs, 2)
        if net < float(MIN_VERIFIED_NET_PROFIT):
            continue

        roi = round((net / max(0.01, cogs)) * 100.0, 1)
        if roi < 20.0:
            continue

        pool = round(vel * net, 2)
        our_monthly_profit = round(our_share * net, 2)
        direct_url = build_direct_vendor_url(vendor, str(mpn or ""), str(upc or ""), title)

        leads_by_asin[asin] = {
            "asin": asin,
            "title": title,
            "brand": brand,
            "confidence_tier": "[VERIFIED WHOLESALE]",
            "vendor": vendor,
            "cost_source": "CATALOG_EXACT",
            "sales_rank": int(bsr or 0),
            "monthly_velocity": vel,
            "competitive_fba": max(0, sellers - 1),
            "total_sellers": sellers,
            "our_share_velocity": our_share,
            "pack_count": int(pack_qty or 1),
            "buy_box_price": bb,
            "wholesale_cost": cogs,
            "net_profit": net,
            "roi_percent": roi,
            "monthly_profit_pool": pool,
            "suggested_order_size": max(4, int(round(our_share * 0.75))),
            "order_url": f"https://www.amazon.com/dp/{asin}",
            "direct_url": direct_url,
            "seller_check_url": f"https://sellercentral.amazon.com/product-search/search?q={asin}",
            "seller_approval_url": f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
            "notes": f"Your Pool: ${our_monthly_profit:.2f}/mo | Share: {our_share}/mo | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'}",
            "status": "Ready for Order",
            "_priority": 0 if vendor.upper() in PRIORITY_NEW_VENDORS else 1,
        }

    # 3) Join direct-ASIN rows from `catalog_ingest_queue` against `candidate_cache`
    has_queue = cur.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='catalog_ingest_queue'"
    ).fetchone()[0]
    if has_queue:
        q_rows = cur.execute("""
            SELECT q.vendor, q.asin, q.mpn, q.raw_upc, q.title, q.wholesale_cost, q.pack_qty, q.direct_url,
                   c.brand, c.sales_rank, c.drops_90, c.monthly_sold, c.avg90_bb, c.current_bb,
                   c.referral_pct, c.fba_fee, c.num_sellers, c.amazon_pack_qty, c.status
            FROM catalog_ingest_queue q
            JOIN candidate_cache c ON UPPER(TRIM(q.asin)) = UPPER(TRIM(c.asin))
            WHERE LENGTH(TRIM(COALESCE(q.asin, ''))) = 10
              AND COALESCE(q.wholesale_cost, 0) > 0.05
        """).fetchall()
        for row in q_rows:
            (
                q_vendor, asin, mpn, upc, q_title, w_cost, q_pack, q_url,
                brand, bsr, d90, msold, avg90, curr_bb,
                ref_pct, fba_fee, sellers, amz_pack, c_status
            ) = row
            asin = str(asin or "").strip().upper()
            if len(asin) != 10 or asin in leads_by_asin or asin in BLOCKED_ASINS:
                continue
            if str(c_status or "").upper() in ("BLOCKED_IP_BRAND", "REJECTED_IP", "REJECTED"):
                continue
            brand = str(brand or "").strip()
            if not brand or brand.upper() in blocked_brands:
                continue
            vendor = normalize_vendor_name(str(q_vendor or ""))
            if not is_verified_vendor(vendor):
                continue
            bb = round(min(float(curr_bb or avg90 or 0), float(avg90 or curr_bb or 0)), 2)
            if bb < MIN_VERIFIED_BB:
                continue
            vel = int(msold or 0) or max(1, round((int(d90 or 0) / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                continue
            pack_mult = max(1, int(amz_pack or q_pack or 1))
            cogs = round(float(w_cost) * pack_mult, 2)
            ref = round(bb * float(ref_pct or 0.15), 2)
            fba = round(float(fba_fee or 3.68), 2)
            net = round(bb - ref - fba - cogs, 2)
            if net < float(MIN_VERIFIED_NET_PROFIT):
                continue
            roi = round((net / max(0.01, cogs)) * 100.0, 1)
            if roi < 20.0:
                continue
            sellers = max(2, int(sellers or 2))
            our_share = max(1, round(vel / float(sellers)))
            pool = round(vel * net, 2)
            title = str(q_title or "").strip()
            direct_url = build_direct_vendor_url(vendor, str(mpn or ""), str(upc or ""), title, str(q_url or ""))

            leads_by_asin[asin] = {
                "asin": asin,
                "title": title,
                "brand": brand,
                "confidence_tier": "[VERIFIED WHOLESALE]",
                "vendor": vendor,
                "cost_source": "CATALOG_EXACT",
                "sales_rank": int(bsr or 0),
                "monthly_velocity": vel,
                "competitive_fba": max(0, sellers - 1),
                "total_sellers": sellers,
                "our_share_velocity": our_share,
                "pack_count": pack_mult,
                "buy_box_price": bb,
                "wholesale_cost": cogs,
                "net_profit": net,
                "roi_percent": roi,
                "monthly_profit_pool": pool,
                "suggested_order_size": max(4, int(round(our_share * 0.75))),
                "order_url": f"https://www.amazon.com/dp/{asin}",
                "direct_url": direct_url,
                "seller_check_url": f"https://sellercentral.amazon.com/product-search/search?q={asin}",
                "seller_approval_url": f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
                "notes": f"Direct Queue Match COGS ${cogs:.2f} ({roi:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'}",
                "status": "Ready for Order",
                "_priority": 0 if vendor.upper() in PRIORITY_NEW_VENDORS else 1,
            }

    # 4) Backfill remaining slots up to `max_modeled` (30,000) with qualifying unmapped `candidate_cache` targets
    if len(leads_by_asin) < max_modeled:
        cc_rows = cur.execute("""
            SELECT asin, title, brand, upc, mpn, sales_rank, drops_90, monthly_sold,
                   avg90_bb, current_bb, referral_pct, fba_fee, num_sellers,
                   amazon_pack_qty, wholesale_cost, matched_vendor, status
            FROM candidate_cache
            WHERE COALESCE(current_bb, avg90_bb, 0) >= ?
              AND COALESCE(num_sellers, 0) >= 2
              AND (COALESCE(monthly_sold, 0) >= ? OR COALESCE(drops_90, 0) >= ?)
            ORDER BY COALESCE(monthly_sold, drops_90, 0) DESC
            LIMIT ?
        """, (float(MIN_MODELED_BB), int(MIN_MODELED_VELOCITY), int(MIN_MODELED_VELOCITY * 3), max_modeled * 3)).fetchall()

        for row in cc_rows:
            if len(leads_by_asin) >= max_modeled:
                break
            (
                asin, title, brand, upc, mpn, bsr, d90, msold,
                avg90, curr_bb, ref_pct, fba_fee, sellers,
                pack_qty, w_cost, m_vendor, c_status
            ) = row
            asin = str(asin or "").strip().upper()
            if len(asin) != 10 or asin in leads_by_asin or asin in BLOCKED_ASINS:
                continue
            if str(c_status or "").upper() in ("BLOCKED_IP_BRAND", "REJECTED_IP", "REJECTED", "OVERWEIGHT", "POOR_REVIEWS", "HIGH_RETURN_CATEGORY", "PRIVATE_LABEL_TRAP"):
                continue
            brand = str(brand or "").strip()
            if not brand or brand.upper() in blocked_brands:
                continue
            title = str(title or "").strip()
            if not title or any(term in title.lower() for term in BLOCKED_TITLE_TERMS):
                continue

            bb = round(min(float(curr_bb or avg90 or 0), float(avg90 or curr_bb or 0)), 2)
            if bb < float(MIN_MODELED_BB):
                continue

            vel = int(msold or 0) or max(1, round((int(d90 or 0) / 3.0) * 1.15))
            if vel < int(MIN_MODELED_VELOCITY):
                continue

            sellers = max(2, int(sellers or 2))
            our_share = round(vel / float(sellers + 1), 1)
            if our_share < float(MIN_MODELED_SHARE):
                continue

            ref = round(bb * float(ref_pct or 0.15), 2)
            fba = round(float(fba_fee or 3.85), 2)
            cogs = round(bb * 0.42, 2)
            net = round(bb - ref - fba - cogs, 2)
            if net < float(MIN_MODELED_NET_PROFIT):
                continue

            roi = round((net / max(0.01, cogs)) * 100.0, 1)
            if roi < 16.0:
                continue

            pool = round(vel * net, 2)
            our_monthly_profit = round(our_share * net, 2)
            if our_monthly_profit < float(MIN_MODELED_PROFIT_POOL):
                continue

            leads_by_asin[asin] = {
                "asin": asin,
                "title": title,
                "brand": brand,
                "confidence_tier": "[UNMAPPED CANDIDATE]",
                "vendor": "Unmapped (Needs Catalog Match)",
                "cost_source": "MODELED_ESTIMATE",
                "sales_rank": int(bsr or 0),
                "monthly_velocity": vel,
                "competitive_fba": max(0, sellers - 1),
                "total_sellers": sellers,
                "our_share_velocity": max(1, int(round(our_share))),
                "pack_count": int(pack_qty or 1),
                "buy_box_price": bb,
                "wholesale_cost": cogs,
                "net_profit": net,
                "roi_percent": roi,
                "monthly_profit_pool": pool,
                "suggested_order_size": max(6, int(round(our_share * 0.75))),
                "order_url": f"https://www.amazon.com/dp/{asin}",
                "direct_url": "",
                "seller_check_url": f"https://sellercentral.amazon.com/product-search/search?q={asin}",
                "seller_approval_url": f"https://sellercentral.amazon.com/hz/approvalrequest/restrictions/approve?asin={asin}",
                "notes": f"Your Pool: ${our_monthly_profit:.2f}/mo | Share: {our_share:.1f}/mo | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'}",
                "status": "Candidate Cache Target",
                "_priority": 3,
            }

    all_leads = sorted(
        leads_by_asin.values(),
        key=lambda x: (x["_priority"], -x["monthly_profit_pool"]),
    )
    for item in all_leads:
        item.pop("_priority", None)

    if not reset_sync and already_synced:
        return [
            l for l in all_leads
            if l["asin"] not in already_synced or is_verified_vendor(l["vendor"])
        ]

    return all_leads


def post_batch_with_retry(
    leads: List[Dict[str, Any]],
    is_last: bool,
    replace_existing: bool = False,
    max_retries: int = 8,
) -> bool:
    payload = {
        "action": "RESET_SYNC" if replace_existing else "APPEND_LEADS",
        "replace_existing": replace_existing,
        "clear_existing": replace_existing,
        "preserve_formulas": True,
        "preserve_tab_order": True,
        "sort_ungated_roi": True,
        "leads": leads,
        "skip_sync": not is_last,
    }
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.post(WEBHOOK_URL, json=payload, timeout=180, allow_redirects=True)
            txt = (resp.text or "").strip()
            if resp.status_code == 200 and txt.startswith("{"):
                data = resp.json()
                if data.get("status") in ("ok", "success") and data.get("action"):
                    return True
            wait_s = min(60, 8 * attempt)
            print(
                f"  [WARN] Apps Script non-POST/rate-limit response (status={resp.status_code}, attempt {attempt}/{max_retries}); retrying in {wait_s}s...",
                flush=True,
            )
            time.sleep(wait_s)
        except Exception as exc:
            wait_s = min(60, 8 * attempt)
            print(f"  [WARN] Webhook POST error ({exc}) (attempt {attempt}/{max_retries}); retrying in {wait_s}s...", flush=True)
            time.sleep(wait_s)
    return False


def main():
    parser = argparse.ArgumentParser(description="Push full qualified & modeled backlog to Google Sheets (v20.80 — 30,000 Lead Scale)")
    parser.add_argument("--batch-size", type=int, default=60, help="Rows per Apps Script webhook batch (capped at 75)")
    parser.add_argument("--max-modeled", type=int, default=30000, help="Maximum total leads to collect and push")
    parser.add_argument("--max-leads", type=int, default=None, help="Alias for --max-modeled from legacy callers")
    parser.add_argument("--skip-first", type=int, default=0, help="Skip first N leads when resuming")
    parser.add_argument("--reset-sync", action="store_true", help="Clear sheet_synced_leads and force full re-sync")
    parser.add_argument("--purge-sheet", action="store_true", help="Wipe old rows from Google Sheet on Batch 1 and rebuild cleanly")
    args = parser.parse_args()

    proc_lock = open(PROCESS_LOCK, "w")
    try:
        fcntl.flock(proc_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[INFO] Another push_full_backlog_to_sheet.py instance is already running; exiting.", flush=True)
        proc_lock.close()
        return

    try:
        safe_batch_size = min(75, max(1, args.batch_size))
        effective_max = args.max_leads if args.max_leads is not None else args.max_modeled
        force_reset = args.reset_sync or args.purge_sheet

        if not WEBHOOK_URL:
            print("[ERROR] SHEET_WEBHOOK_URL / BUY_LIST_WEBHOOK_URL not configured.", flush=True)
            sys.exit(1)

        conn = get_db_connection()
        leads = collect_backlog_leads(conn, max_modeled=effective_max, reset_sync=force_reset)
        if args.skip_first > 0:
            leads = leads[args.skip_first:]

        total = len(leads)
        verified_cnt = sum(1 for l in leads if is_verified_vendor(l["vendor"]))
        print(
            f"[INFO] Collected {total:,} leads ({verified_cnt:,} verified/discovery distributor leads >= ${MIN_VERIFIED_BB:.2f} BB & >= {MIN_VERIFIED_VELOCITY} u/mo). "
            f"Pushing in batches of {safe_batch_size} (purge_sheet={args.purge_sheet})...",
            flush=True,
        )
        if total == 0:
            conn.close()
            return

        lock_fp = open(WEBHOOK_LOCK, "w")
        fcntl.flock(lock_fp, fcntl.LOCK_EX)
        pushed = 0
        try:
            now_ts = int(time.time())
            for i in range(0, total, safe_batch_size):
                batch = leads[i : i + safe_batch_size]
                is_first = (i == 0)
                is_last = (i + safe_batch_size) >= total
                batch_num = (i // safe_batch_size) + 1
                total_batches = math.ceil(total / safe_batch_size)

                ok = post_batch_with_retry(
                    batch,
                    is_last=is_last,
                    replace_existing=(args.purge_sheet and is_first),
                )
                if ok:
                    rows_to_mark = [(item["asin"], now_ts) for item in batch]
                    execute_write_with_retry(
                        conn,
                        lambda c: c.executemany(
                            "INSERT OR REPLACE INTO sheet_synced_leads (asin, synced_at) VALUES (?, ?)",
                            rows_to_mark,
                        ),
                    )
                    pushed += len(batch)
                    print(f"  [OK] Batch {batch_num}/{total_batches} synced ({pushed:,}/{total:,} leads)", flush=True)
                else:
                    print(f"  [ERR] Batch {batch_num}/{total_batches} failed after retries.", flush=True)
                time.sleep(2.0)
        finally:
            try:
                fcntl.flock(lock_fp, fcntl.LOCK_UN)
                lock_fp.close()
            except Exception:
                pass
            conn.close()

        print(f"[DONE] Backlog push complete: {pushed:,}/{total:,} leads synced to Google Sheet.", flush=True)
    finally:
        try:
            fcntl.flock(proc_lock, fcntl.LOCK_UN)
            proc_lock.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
