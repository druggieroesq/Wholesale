#!/usr/bin/env python3
"""
tools/scrape_marlo_beauty.py (v3.9 — Direct Algolia JSON API + Safe Upsert + Word-Boundary Blocklist)
------------------------------------------------------------------------------------------------------
Upgrades in v3.9:
- Replaces brittle HTML scraping with direct Algolia JSON API ingestion against
  `production_products` (`5,346+` live SKUs).
- Uses facet-bucketed pagination (`hitsPerPage=1000` + `categories` facets) to pull the
  entire catalog past Algolia's 1,000-hit single-query pagination cap in seconds.
- Maps exact JSON fields: `products_model` (SKU), `manufacturer.product_id` (MPN),
  `manufacturer.name` (brand), `products_name` (title), `products_price` (wholesale cost),
  `products_quantity` (in-stock), and `objectID` (direct URL).
- Preserves v3.8/v3.7 safe upsert (`upsert_verified_deal_safe`), word-boundary `is_blocked()`,
  `--run-pipeline` gate, Parquet merge guard, `COGS / Buy Box >= 15%` guard, and Keepa finder.
"""

import argparse
import fcntl
import html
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
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "MARLO BEAUTY SUPPLY"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MarloBeautyScraper: %(message)s",
)
logger = logging.getLogger("MarloBeautyScraper")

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

OUT_CSV = INCOMING_DIR / "Marlo_Beauty_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Marlo_Beauty_Catalog.csv"
NORM_CSV = INDEXED_DIR / "marlo_beauty_normalized.csv"
NORM_PQ = INDEXED_DIR / "marlo_beauty_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SEEN_ASINS_FILE = DATA_DIR / "marlo_beauty_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_marlo_beauty.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

BASE_URL = "https://www.marlobeauty.com"
ALGOLIA_APP_ID = os.getenv("MARLO_ALGOLIA_APP_ID", "U1CLN0B7V3").strip()
ALGOLIA_API_KEY = os.getenv("MARLO_ALGOLIA_API_KEY", "9c7aa3a768c5a210f5bff9d7f817b228").strip()
ALGOLIA_INDEX = os.getenv("MARLO_ALGOLIA_INDEX", "production_products").strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()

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

PRESERVED_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "LOW_VELOCITY_PRUNED",
    "MANUAL_REVIEW",
    "DISMISSED",
)

MARLO_SALON_BRANDS = [
    "BaBylissPRO",
    "Andis",
    "Wahl",
    "Olaplex",
    "Redken",
    "Matrix",
    "Biolage",
    "CHI",
    "BioSilk",
    "GiGi",
    "Satin Smooth",
    "CND",
    "OPI",
    "Barbicide",
    "Joico",
    "Kenra",
    "Paul Mitchell",
    "Schwarzkopf",
    "Wella",
    "American Crew",
]


def clean_title(text: Any) -> str:
    t = html.unescape(str(text or ""))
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
    """Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in ("MARLO", "MARLO BEAUTY", VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    cols = {r[1] for r in conn.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not cols or not row.get("asin"):
        return 0
    row["updated_at"] = datetime.now(timezone.utc).isoformat()
    use_cols = [c for c in row if c in cols]
    if "asin" not in use_cols:
        return 0
    sets = ",".join(f"{c}=excluded.{c}" for c in use_cols if c != "asin")
    preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_STATUSES)
    cur = conn.execute(
        f"INSERT INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)}) "
        f"ON CONFLICT(asin) DO UPDATE SET {sets} "
        f"WHERE verified_deals.status NOT IN ({preserved_sql}) "
        f"AND UPPER(COALESCE(verified_deals.notes, '')) NOT LIKE '%FINALIZED%'",
        [row[c] for c in use_cols],
    )
    return cur.rowcount


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def parse_price(val: Any) -> float:
    if isinstance(val, (int, float)):
        return float(val) if float(val) > 0 else 0.0
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(val or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 144:
            return val
    return 1


def algolia_query(session: requests.Session, payload: Dict[str, Any]) -> Dict[str, Any]:
    url = f"https://{ALGOLIA_APP_ID}-dsn.algolia.net/1/indexes/{ALGOLIA_INDEX}/query"
    r = session.post(url, json=payload, timeout=30)
    r.raise_for_status()
    return r.json()


def hit_to_row(hit: Dict[str, Any], blocked: Set[str], inbound_per_unit: float) -> Optional[Dict[str, Any]]:
    if hit.get("is_discontinued") or hit.get("coming_soon"):
        return None
    title = clean_title(hit.get("products_name") or "")
    if len(title) < 4:
        return None

    mfg = hit.get("manufacturer") if isinstance(hit.get("manufacturer"), dict) else {}
    brand_raw = str(mfg.get("name") or title.split()[0]).strip()
    if is_blocked(brand_raw, title, blocked):
        return None

    price = parse_price(hit.get("products_price"))
    if price <= 0.50:
        return None

    sku_raw = str(hit.get("products_model") or hit.get("objectID") or "").strip().upper()
    mpn_raw = str(mfg.get("product_id") or sku_raw).strip().upper()
    if not sku_raw:
        return None
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_raw)

    # Check common UPC fields if present on the hit
    upc = ""
    for k in ("upc", "products_upc", "gtin", "barcode", "ean"):
        u = normalize_upc(hit.get(k))
        if u:
            upc = u
            break

    pack_qty = parse_pack_qty(title)
    unit_cost = round((price / pack_qty) + inbound_per_unit, 4)
    obj_id = str(hit.get("objectID") or "").strip()
    direct_url = (
        str(hit.get("url") or "").strip()
        if str(hit.get("url") or "").startswith("http")
        else (f"{BASE_URL}/p{obj_id}/" if obj_id else f"{BASE_URL}/search?q={quote_plus(sku_raw)}")
    )
    qty = hit.get("products_quantity")
    in_stock = "YES" if (qty is None or (isinstance(qty, (int, float)) and qty > 0)) else "NO"

    return {
        "vendor": VENDOR_NAME,
        "brand": norm_brand(brand_raw),
        "sku": sku_raw,
        "mpn": mpn_raw,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc,
        "upc_gtin14": upc.zfill(14) if upc else "",
        "gtin14": upc.zfill(14) if upc else "",
        "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
        "title": title[:180],
        "wholesale_cost": unit_cost,
        "unit_cost": unit_cost,
        "pack_price": round(price, 4),
        "pack_qty": pack_qty,
        "case_qty": pack_qty,
        "in_stock": in_stock,
        "direct_url": direct_url,
    }


def fetch_all_algolia_products(blocked: Set[str], max_items: int, inbound_per_unit: float) -> List[Dict[str, Any]]:
    sess = requests.Session()
    sess.headers.update({
        "X-Algolia-Application-Id": ALGOLIA_APP_ID,
        "X-Algolia-API-Key": ALGOLIA_API_KEY,
        "Referer": f"{BASE_URL}/",
        "Origin": BASE_URL,
        "Content-Type": "application/json",
    })

    collected: Dict[str, Dict[str, Any]] = {}

    def ingest_hits(hits: List[Dict[str, Any]]) -> int:
        added = 0
        for h in hits:
            if len(collected) >= max_items:
                break
            row = hit_to_row(h, blocked, inbound_per_unit)
            if not row:
                continue
            key = f"{row['sku']}::{row['title'][:55]}"
            if key not in collected:
                collected[key] = row
                added += 1
        return added

    # 1. Discover category facets so we can pull past Algolia's 1,000-hit single-query cap
    meta = algolia_query(sess, {
        "query": "",
        "hitsPerPage": 0,
        "facets": ["categories"],
        "maxValuesPerFacet": 200,
    })
    total_available = int(meta.get("nbHits") or 0)
    cat_facets = (meta.get("facets") or {}).get("categories") or {}
    logger.info(f"Algolia '{ALGOLIA_INDEX}' reports {total_available:,} total SKUs across {len(cat_facets)} category facets.")

    # 2. If max_items <= 1000 or total_available <= 1000, a single request gets everything
    if max_items <= 1000 or not cat_facets:
        data = algolia_query(sess, {"query": "", "hitsPerPage": min(1000, max_items), "page": 0})
        added = ingest_hits(data.get("hits") or [])
        logger.info(f"Algolia single-page pull -> +{added} SKUs (total={len(collected):,})")
        return list(collected.values())

    # 3. Facet-bucketed pull across all categories
    for cat_name in sorted(cat_facets.keys()):
        if len(collected) >= max_items:
            break
        try:
            data = algolia_query(sess, {
                "query": "",
                "facetFilters": [[f"categories:{cat_name}"]],
                "hitsPerPage": 1000,
                "page": 0,
            })
            added = ingest_hits(data.get("hits") or [])
            if added > 0:
                logger.info(f"Algolia category '{cat_name}' -> +{added} SKUs (total={len(collected):,})")
            time.sleep(0.1)
        except Exception as exc:
            logger.warning(f"Algolia facet '{cat_name}' failed: {exc}")

    return list(collected.values())


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    if not records or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()
    cur.execute("""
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
    now_iso = datetime.now(timezone.utc).isoformat()
    inserted = 0
    backfilled_upcs = 0
    for r in records:
        mpn = str(r.get("mpn") or r.get("sku") or "").strip().upper()
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue
        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            VENDOR_NAME,
            gtin14,
            raw_upc,
            mpn,
            clean_title(r.get("title"))[:180],
            round(float(r["unit_cost"]), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

        if cur.rowcount == 0 and raw_upc:
            upd = cur.execute("""
                UPDATE catalog_ingest_queue
                SET raw_upc = ?, updated_at = ?
                WHERE vendor = ? AND gtin14 = ? AND (raw_upc IS NULL OR LENGTH(TRIM(raw_upc)) < 11)
            """, (raw_upc, now_iso, VENDOR_NAME, gtin14))
            backfilled_upcs += upd.rowcount

    conn.commit()
    conn.close()
    if backfilled_upcs:
        logger.info(f"Backfilled {backfilled_upcs} missing raw_upc values into existing Marlo Beauty queue rows.")
    return inserted


def keepa_request_with_retry(
    method: str, url: str, params: Dict[str, Any], json_body: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    for attempt in range(1, 16):
        try:
            if method == "POST":
                resp = requests.post(url, params=params, json=json_body, headers={"Content-Type": "application/json"}, timeout=45)
            else:
                resp = requests.get(url, params=params, timeout=35)
        except Exception:
            time.sleep(6)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                rm = int(resp.json().get("refillIn") or 0)
                if rm > 0:
                    wait_sec = max(20, int(rm / 1000) + 6)
            except Exception:
                pass
            logger.info("[KEEPA-429] Token bucket empty (%d/15). Waiting %ds...", attempt, wait_sec)
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()
        if isinstance(data.get("tokensLeft"), (int, float)) and data["tokensLeft"] <= 5:
            logger.info("[KEEPA-PACE] tokensLeft=%s; sleeping 15s...", data["tokensLeft"])
            time.sleep(15)
        return data
    raise RuntimeError("Keepa rate limit persisted.")


def post_leads_safe(leads: List[Dict[str, Any]]) -> None:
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


def run_marlo_keepa_finder(blocked: Set[str], catalog_lookup: Dict[str, float], pages: int = 3) -> int:
    if not KEEPA_API_KEY:
        return 0
    clean_brands = [b for b in MARLO_SALON_BRANDS if not is_blocked(b, b, blocked)]
    seen: Set[str] = set()
    if SEEN_ASINS_FILE.exists():
        try:
            seen = {str(x).upper() for x in json.loads(SEEN_ASINS_FILE.read_text(encoding="utf-8"))}
        except Exception:
            pass

    candidate_asins: List[str] = []
    for page in range(pages):
        selection = {
            "productType": [0],
            "brand": clean_brands[:50],
            "current_BUY_BOX_SHIPPING_gte": 1350,
            "offerCountFBA_lte": 7,
            "current_COUNT_NEW_gte": 2,
            "buyBoxIsAmazon": False,
            "salesRankDrops30_gte": 12,
            "sort": [["salesRankDrops30", "desc"]],
            "perPage": 100,
            "page": page,
        }
        try:
            data = keepa_request_with_retry(
                "POST",
                "https://api.keepa.com/query",
                params={"key": KEEPA_API_KEY, "domain": 1},
                json_body=selection,
            )
            batch = [str(a).strip().upper() for a in (data.get("asinList") or []) if a]
            logger.info("[MARLO-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("Marlo Beauty Keepa Finder error: %s", e)
            break

    new_asins = [a for a in dict.fromkeys(candidate_asins) if a not in seen]
    if not new_asins:
        return 0

    qualified: List[Dict[str, Any]] = []
    for i in range(0, len(new_asins), 25):
        chunk = new_asins[i : i + 25]
        try:
            payload = keepa_request_with_retry(
                "GET",
                "https://api.keepa.com/product",
                params={"key": KEEPA_API_KEY, "domain": 1, "asin": ",".join(chunk), "stats": 90, "history": 0},
            )
        except Exception:
            continue

        for prod in (payload.get("products") or []):
            asin = str(prod.get("asin") or "").strip().upper()
            brand = str(prod.get("brand") or "").strip()
            title = clean_title(prod.get("title") or "")
            if len(asin) != 10 or not title or is_blocked(brand, title, blocked):
                continue
            seen.add(asin)
            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            upc = next((normalize_upc(c) for fld in ("upcList", "eanList") for c in (prod.get(fld) or []) if normalize_upc(c)), "")
            if round((prod.get("packageWeight") or prod.get("itemWeight") or 0) / 453.592, 2) > 10.0:
                continue

            stats = prod.get("stats") or {}
            current, avg90 = stats.get("current") or [], stats.get("avg90") or []
            bb_c = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            a90_c = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_c)
            bb = min(round(bb_c / 100.0, 2), round(a90_c / 100.0, 2)) if a90_c > 0 else round(bb_c / 100.0, 2)
            if bb < 13.50:
                continue

            real_cost = catalog_lookup.get(upc) or catalog_lookup.get(re.sub(r"[^A-Z0-9]", "", mpn.upper())) or 0.0
            has_verified_cost = real_cost > 0.25
            fba, fbm = max(0, int(stats.get("offerCountFBA") or 0)), max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(fba + fbm, int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0))
            if total_sellers < 2 or not ((fba == 0 and fbm >= 2) or (1 <= fba <= 7)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 8.0:
                continue

            pack_count = parse_pack_qty(title)
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.45, 2)
            cogs_ratio = landed_cogs / bb if bb > 0 else 0.0
            ref_fee = round(bb * 0.15, 2)
            fba_c = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_c / 100.0, 2) if fba_c > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            fba_fee = round(base_fba * 1.035 + (0.38 if bb < 15.0 else 0.0), 2)

            net_profit = round(bb - ref_fee - fba_fee - landed_cogs, 2)
            roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
            if net_profit < float(MIN_VERIFIED_NET_PROFIT) or roi_pct < 25.0:
                continue

            monthly_pool = round(vel * net_profit, 2)
            if (our_share * net_profit) < float(MIN_VERIFIED_PROFIT_POOL):
                continue

            lookup = mpn or upc or title[:45]
            marlo_url = f"{BASE_URL}/search?q={quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"

            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "QUARANTINED_PACK_CHECK"
                conf_tier = "[QUARANTINED — SUB-15% COGS]"
            else:
                lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
                conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA SALON DISCOVERY]"

            cost_label = (
                f"Verified Marlo Beauty Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify Marlo Salon Quote)"
            )
            qualified.append({
                "asin": asin,
                "title": title,
                "brand": norm_brand(brand),
                "pack_count": pack_count,
                "monthly_velocity": vel,
                "drops_90": drops_90,
                "competitive_fba": fba,
                "total_sellers": total_sellers,
                "sales_rank": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
                "buy_box_price": bb,
                "avg90_bb": round(a90_c / 100.0, 2),
                "wholesale_cost": landed_cogs,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "vendor": VENDOR_NAME,
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": marlo_url,
                "notes": f"{order_tag} {cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {marlo_url}",
            })
        time.sleep(1.5)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if not qualified:
        return 0

    if os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        now_iso = datetime.now(timezone.utc).isoformat()
        for item in qualified:
            upsert_verified_deal_safe(conn, {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "vendor": VENDOR_NAME,
                "confidence_tier": item["confidence_tier"],
                "mpn": item["mpn"],
                "upc": item["upc"],
                "wholesale_cost": item["wholesale_cost"],
                "buy_box_price": item["buy_box_price"],
                "net_profit": item["net_profit"],
                "roi_pct": item["roi_pct"],
                "roi_percent": item["roi_pct"],
                "monthly_velocity": item["monthly_velocity"],
                "monthly_profit_pool": item["monthly_profit_pool"],
                "sales_rank": item["sales_rank"],
                "notes": item["notes"],
                "direct_url": item["direct_url"],
                "status": item["status"],
                "created_at": now_iso,
                "updated_at": now_iso,
            })
        conn.commit()
        conn.close()

    to_push = [item for item in qualified if item["status"] != "QUARANTINED_PACK_CHECK"]
    if to_push:
        post_leads_safe(to_push)
    logger.info("Saved %d Marlo Beauty Supply leads (%d pushed, %d quarantined).", len(qualified), len(to_push), len(qualified) - len(to_push))
    return len(qualified)


def run_marlo_beauty_ingestion(
    max_items: int = 15000,
    max_pages: int = 6,
    keepa_pages: int = 3,
    inbound_per_unit: float = 0.35,
    dry_run: bool = False,
    skip_pipeline: bool = False,
    run_pipeline: bool = False,
) -> int:
    logger.info("Starting direct Algolia JSON Marlo Beauty Supply ingestion (v3.9)...")
    blocked = load_blocked_brands()

    rows = fetch_all_algolia_products(blocked, max_items=max_items, inbound_per_unit=inbound_per_unit)
    has_any_upc = False

    if rows and not dry_run:
        df_new = pd.DataFrame(rows)
        dfs = [df_new]
        if NORM_PQ.exists():
            try:
                old_df = pd.read_parquet(NORM_PQ)
                if "sku" in old_df.columns and "title" in old_df.columns:
                    dfs.append(old_df)
            except Exception:
                pass
        df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["sku", "title"], keep="first")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        try:
            df.to_parquet(NORM_PQ, index=False)
        except Exception:
            pass
        enq = enqueue_to_sqlite(rows)
        has_any_upc = bool((df["upc"].astype(str).str.len() >= 11).any()) if "upc" in df.columns else False
        logger.info(
            f"Saved {len(df):,} Marlo Beauty SKUs -> {INDEXED_CSV} & {NORM_PQ} "
            f"(enqueued {enq:,} into queue | has_upcs={has_any_upc})."
        )

    catalog_lookup: Dict[str, float] = {}
    if NORM_PQ.exists():
        try:
            df_ex = pd.read_parquet(NORM_PQ)
            for _, r in df_ex.iterrows():
                c = float(r.get("unit_cost") or 0.0)
                if c > 0.25:
                    u = normalize_upc(r.get("upc"))
                    m = re.sub(r"[^A-Z0-9]", "", str(r.get("clean_mpn") or r.get("mpn") or "").upper())
                    if u:
                        catalog_lookup[u] = c
                        has_any_upc = True
                    if m:
                        catalog_lookup[m] = c
        except Exception:
            pass
    for r in rows:
        if r.get("upc"):
            catalog_lookup[r["upc"]] = float(r["unit_cost"])
            has_any_upc = True
        if r.get("clean_mpn"):
            catalog_lookup[r["clean_mpn"]] = float(r["unit_cost"])

    keepa_leads = run_marlo_keepa_finder(blocked, catalog_lookup, pages=keepa_pages) if (not dry_run and not skip_pipeline) else 0
    logger.info("Marlo Beauty v3.9 complete: portal_skus=%d, keepa_leads=%d", len(rows), keepa_leads)

    if run_pipeline and not dry_run and not skip_pipeline and (len(rows) > 0 or keepa_leads > 0):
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

    return len(rows) + keepa_leads


def main() -> None:
    parser = argparse.ArgumentParser(description="Marlo Beauty Supply Direct Algolia JSON Scraper (v3.9)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=6)
    parser.add_argument("--keepa-pages", type=int, default=3)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip Keepa/matcher/sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another MarloBeautyScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        run_marlo_beauty_ingestion(
            max_items=args.max_items,
            max_pages=args.max_pages,
            keepa_pages=args.keepa_pages,
            inbound_per_unit=args.inbound_per_unit,
            dry_run=args.dry_run,
            skip_pipeline=args.skip_pipeline,
            run_pipeline=args.run_pipeline,
        )
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
