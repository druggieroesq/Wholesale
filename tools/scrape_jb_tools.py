#!/usr/bin/env python3
"""
tools/scrape_jb_tools.py (v2.4)
-------------------------------
Full-Catalog Hybrid JB Tools Sourcing Engine (Storefront/SearchSpring API + Keepa Reverse-Brand Finder)
- Bypasses jbtools.com Cloudflare XML sitemap blocks by querying:
  1. JB Tools' public SearchSpring storefront JSON index (`api.searchspring.net`) across all
     pages (--max-items 0 = unlimited, up to 50,000 SKUs) to harvest real Brand, MPN, UPC, Price,
     and In-Stock SKUs, writing to both incoming/ and indexed/, running catalog_normalizer.py,
     and inserting directly into SQLite `catalog_ingest_queue`, AND
  2. Keepa Product Finder (`POST /query` + `GET /product`) with proactive token-bucket pacing
     across JB Tools' core non-IP-blocked automotive/diagnostic/shop brands (`Lisle`,
     `Astro Pneumatic`, `GearWrench`, `OTC`, `Autel`, `CTA Tools`, `Mityvac`, `Lang Tools`,
     `Sunex Tools`, `Grey Pneumatic`, `TEKTON`, `Mayhew`, `VIM Tools`, `Titan Tools`,
     `Cal-Van Tools`, `Performance Tool`, `Schumacher`, `NOCO`, `Kastar`), saving verified leads
     directly to SQLite `verified_deals` and Google Sheets under `/tmp/sheet_webhook.lock`.
"""

import os
import re
import sys
import json
import time
import fcntl
import shutil
import sqlite3
import logging
import argparse
import subprocess
import unicodedata
import urllib.parse
from pathlib import Path
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import requests
import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] JBToolsScraper: %(message)s"
)
logger = logging.getLogger("JBToolsScraper")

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

OUT_CSV = INCOMING_DIR / "Jb_Tools_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Jb_Tools_Catalog.csv"
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
SEEN_ASINS_FILE = DATA_DIR / "jb_tools_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_jb_tools.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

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

JB_TOOLS_BRANDS = [
    "Lisle",
    "Astro Pneumatic Tool",
    "Astro Pneumatic",
    "GearWrench",
    "OTC",
    "Autel",
    "CTA Tools",
    "Mityvac",
    "Lang Tools",
    "Sunex Tools",
    "Grey Pneumatic",
    "TEKTON",
    "Mayhew",
    "VIM Tools",
    "Titan Tools",
    "Cal-Van Tools",
    "Performance Tool",
    "Schumacher",
    "NOCO",
    "Kastar",
    "Milton",
    "Lincoln Industrial",
    "Plews & Edelmann",
    "Bussmann",
    "Dorman",
]

SEARCHSPRING_SITE_IDS = ("y2a01u", "8f3w1b", "jbtools")


def norm_brand(b: Any) -> str:
    s = unicodedata.normalize("NFKD", str(b or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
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


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    b = norm_brand(brand)
    if not b or b in ("JB TOOLS", "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 48:
            return val
    return 1


def fetch_jb_searchspring_catalog(blocked: Set[str], max_items: int = 0) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    seen_keys: Set[Tuple[str, str]] = set()
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/json",
    }

    active_site_id = None
    for sid in SEARCHSPRING_SITE_IDS:
        try:
            r = requests.get(
                "https://api.searchspring.net/api/search/search.json",
                params={"siteId": sid, "resultsFormat": "native", "q": "", "resultsPerPage": 100, "page": 1},
                headers=headers,
                timeout=15,
            )
            if r.status_code == 200 and (r.json().get("results") or []):
                active_site_id = sid
                break
        except Exception:
            continue

    if not active_site_id:
        logger.info("SearchSpring endpoint unavailable; using Keepa JB Tools brand discovery.")
        return []

    max_pages = 500 if max_items <= 0 else max(1, (max_items // 100) + 1)
    for page in range(1, max_pages + 1):
        if max_items > 0 and len(records) >= max_items:
            break
        try:
            r = requests.get(
                "https://api.searchspring.net/api/search/search.json",
                params={"siteId": active_site_id, "resultsFormat": "native", "q": "", "resultsPerPage": 100, "page": page},
                headers=headers,
                timeout=20,
            )
            if r.status_code != 200:
                break
            results = r.json().get("results") or []
            if not results:
                break

            for it in results:
                if max_items > 0 and len(records) >= max_items:
                    break
                brand = str(it.get("brand") or it.get("manufacturer") or "").strip()
                if not brand or is_blocked(brand, blocked):
                    continue
                title = str(it.get("name") or it.get("title") or "").strip()
                mpn = str(it.get("mpn") or it.get("sku") or "").strip()
                upc = normalize_upc(it.get("upc") or it.get("gtin") or "")
                try:
                    price = float(str(it.get("price") or 0).replace("$", "").replace(",", ""))
                except ValueError:
                    price = 0.0
                if not title or price < 3.0 or price > 1500.0 or (not upc and not mpn):
                    continue

                raw_url = str(it.get("url") or "").strip()
                direct_url = (
                    raw_url if raw_url.startswith("http")
                    else f"https://www.jbtools.com/{raw_url.lstrip('/')}" if raw_url
                    else f"https://www.jbtools.com/search?search_query={urllib.parse.quote_plus(mpn or upc)}"
                )
                key = (norm_brand(brand), upc or mpn.upper())
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                records.append({
                    "vendor": "JB TOOLS",
                    "brand": norm_brand(brand),
                    "mpn": mpn,
                    "upc": upc,
                    "gtin14": upc.zfill(14) if upc else "",
                    "title": title[:180],
                    "wholesale_cost": round(price, 2),
                    "unit_cost": round(price, 2),
                    "uom": "EA",
                    "pack_qty": extract_pack_count(title),
                    "direct_url": direct_url,
                })

            if page % 25 == 0:
                logger.info(f"  SearchSpring page {page} | Harvested {len(records):,} unique JB Tools SKUs so far...")
        except Exception:
            break
        time.sleep(0.35)

    logger.info(f"SearchSpring harvested {len(records):,} clean JB Tools SKUs.")
    return records


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    """Inserts clean JB Tools rows into `catalog_ingest_queue` using exact `(vendor, gtin14)` schema."""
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
    for r in records:
        mpn = str(r.get("mpn") or "").strip().upper()
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "JB TOOLS",
            gtin14,
            raw_upc,
            mpn,
            str(r.get("title") or "").strip()[:180],
            round(float(r["wholesale_cost"]), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def keepa_request_with_retry(
    method: str,
    url: str,
    params: Dict[str, Any],
    json_body: Optional[Dict[str, Any]] = None,
    max_retries: int = 20,
) -> Dict[str, Any]:
    for attempt in range(1, max_retries + 1):
        try:
            if method == "POST":
                resp = requests.post(url, params=params, json=json_body, headers={"Content-Type": "application/json"}, timeout=45)
            else:
                resp = requests.get(url, params=params, timeout=35)
        except Exception as exc:
            logger.warning(f"Keepa request error ({exc}); retrying in 6s...")
            time.sleep(6)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                refill_ms = int(resp.json().get("refillIn") or 0)
                if refill_ms > 0:
                    wait_sec = max(20, int(refill_ms / 1000) + 6)
            except Exception:
                pass
            logger.info(f"[KEEPA-429] Token bucket empty ({attempt}/{max_retries}). Waiting {wait_sec}s...")
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()
        tokens_left = data.get("tokensLeft")
        if isinstance(tokens_left, (int, float)) and tokens_left <= 35:
            refill_ms = int(data.get("refillIn") or 45000)
            wait_sec = max(30, min(90, int(refill_ms / 1000) + 8))
            logger.info(f"[KEEPA-THROTTLE] tokensLeft={tokens_left}; pausing {wait_sec}s for refill...")
            time.sleep(wait_sec)
        return data

    raise RuntimeError("Keepa rate limit persisted.")


def run_jb_keepa_finder(blocked: Set[str], per_page: int = 500, pages: int = 3) -> int:
    if not KEEPA_API_KEY:
        logger.warning("KEEPA_API_KEY not set; skipping JB Tools Keepa Finder.")
        return 0

    clean_brands = [b for b in JB_TOOLS_BRANDS if not is_blocked(b, blocked)]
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
            "current_BUY_BOX_SHIPPING_gte": 1200,
            "offerCountFBA_lte": 8,
            "current_COUNT_NEW_gte": 2,
            "buyBoxIsAmazon": False,
            "salesRankDrops30_gte": 6,
            "sort": [["salesRankDrops30", "desc"]],
            "perPage": max(50, min(per_page, 500)),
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
            logger.info(f"[JB-KEEPA-FINDER] Matched {data.get('totalResults', len(batch))} total ASINs (page {page}: {len(batch)})")
            candidate_asins.extend(batch)
            if len(batch) < per_page:
                break
        except Exception as e:
            logger.warning(f"JB Keepa Finder error: {e}")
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
            title = str(prod.get("title") or "").strip()
            if len(asin) != 10 or not title or not brand or is_blocked(brand, blocked):
                continue

            stats = prod.get("stats") or {}
            current = stats.get("current") or []
            avg90 = stats.get("avg90") or []
            bb_cents = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            avg90_cents = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_cents)
            bb = min(round(bb_cents / 100.0, 2), round(avg90_cents / 100.0, 2)) if avg90_cents > 0 else round(bb_cents / 100.0, 2)
            if bb < 12.0:
                continue

            fba = max(0, int(stats.get("offerCountFBA") or 0))
            fbm = max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(
                fba + fbm,
                int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0),
            )
            if total_sellers < 2:
                continue
            if not ((fba == 0 and fbm >= 2) or (1 <= fba <= 8)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            our_share = round(vel / (fba + 1), 1)
            if our_share < 5.0:
                continue

            ref_fee = round(bb * 0.15, 2)
            fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            surcharge_35 = round(base_fba * 0.035, 2)
            sub15_fee = 0.38 if bb < 15.0 else 0.0
            fba_fee = round(base_fba + surcharge_35 + sub15_fee, 2)

            net_payout = round(bb - ref_fee - fba_fee, 2)
            max_cogs = round(net_payout / 1.18, 2)
            if max_cogs <= 2.0:
                continue

            min_profit = round(net_payout - max_cogs, 2)
            monthly_pool = round(vel * min_profit, 2)
            if (our_share * min_profit) < 150.0:
                continue

            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            upc = ""
            for fld in ("upcList", "eanList"):
                for c in prod.get(fld) or []:
                    upc = normalize_upc(c)
                    if upc:
                        break
                if upc:
                    break

            lookup = mpn or upc or title[:45]
            jb_url = f"https://www.jbtools.com/search?search_query={urllib.parse.quote_plus(lookup)}"
            seen.add(asin)
            qualified.append({
                "asin": asin,
                "title": title,
                "brand": norm_brand(brand),
                "pack_count": extract_pack_count(title),
                "monthly_velocity": vel,
                "drops_90": drops_90,
                "competitive_fba": fba,
                "total_sellers": total_sellers,
                "sales_rank": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
                "buy_box_price": bb,
                "avg90_bb": round(avg90_cents / 100.0, 2),
                "wholesale_cost": max_cogs,
                "net_profit": min_profit,
                "roi_pct": 18.0,
                "monthly_profit_pool": monthly_pool,
                "vendor": "JB TOOLS",
                "mpn": mpn,
                "upc": upc,
                "direct_url": jb_url,
                "notes": f"TARGET JB TOOLS BUY <= ${max_cogs:.2f} (18%+ ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {jb_url}",
            })
        time.sleep(2.0)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if not qualified:
        return 0

    if os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()
        cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
        now_iso = datetime.now(timezone.utc).isoformat()
        for item in qualified:
            row_map = {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "vendor": "JB TOOLS",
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
                "status": "ACTIVE",
                "created_at": now_iso,
                "updated_at": now_iso,
            }
            use_cols = [c for c in cols if c in row_map]
            cur.execute(
                f"INSERT OR REPLACE INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)})",
                [row_map[c] for c in use_cols],
            )
        conn.commit()
        conn.close()

    if WEBHOOK_URL:
        s_lock = open(WEBHOOK_LOCK, "w")
        try:
            fcntl.flock(s_lock, fcntl.LOCK_EX)
            for i in range(0, len(qualified), 100):
                chunk = qualified[i : i + 100]
                is_last = (i + 100) >= len(qualified)
                requests.post(
                    WEBHOOK_URL,
                    json={
                        "action": "APPEND_LEADS",
                        "preserve_formulas": True,
                        "preserve_tab_order": True,
                        "sort_ungated_roi": True,
                        "leads": chunk,
                        "skip_sync": not is_last,
                    },
                    timeout=180,
                )
                time.sleep(2.0)
        finally:
            try:
                fcntl.flock(s_lock, fcntl.LOCK_UN)
                s_lock.close()
            except Exception:
                pass

    logger.info(f"Saved & synced {len(qualified)} qualified JB Tools leads.")
    return len(qualified)


def run_jb_tools_ingestion(max_items: int = 0) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another JBToolsScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        logger.info("Starting full-catalog hybrid JB Tools & Keepa sourcing ingestion (v2.4)...")
        blocked = load_blocked_brands()

        ss_records = fetch_jb_searchspring_catalog(blocked, max_items=max_items)
        if ss_records:
            df = pd.DataFrame(ss_records).drop_duplicates(subset=["brand", "mpn"])
            df.to_csv(OUT_CSV, index=False)
            shutil.copy2(OUT_CSV, INDEXED_CSV)
            enq = enqueue_to_sqlite(df.to_dict(orient="records"))
            logger.info(f"Exported {len(df):,} JB Tools SKUs -> {OUT_CSV} & {INDEXED_CSV} (enqueued {enq:,} into queue).")

            norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
            if norm_script.exists():
                subprocess.run(
                    [sys.executable, str(norm_script), str(OUT_CSV), str(INDEXED_DIR), "JB"],
                    check=False,
                )

        keepa_leads = run_jb_keepa_finder(blocked, per_page=500, pages=3)
        return len(ss_records) + keepa_leads
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="JB Tools Full-Catalog Storefront + Keepa Sourcing Engine v2.4")
    parser.add_argument("--max-items", "--max-urls", dest="max_items", type=int, default=0, help="Max catalog items to fetch (0 = all)")
    parser.add_argument("--workers", type=int, default=8, help="Compatibility flag")
    args = parser.parse_args()
    count = run_jb_tools_ingestion(max_items=args.max_items)
    sys.exit(0 if count > 0 else 1)
