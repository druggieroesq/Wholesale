#!/usr/bin/env python3
"""
tools/scrape_contarmarket_deals.py (v3.1 — Shopify /products.json + HTTP/1.1 Chromium + 60 u/mo Gate)
-----------------------------------------------------------------------------------------------------
Contarmarket Wholesale Catalog Scraper (Token-Optimized + 429 Auto-Retry):
- Discovers Contarmarket SKUs via Shopify `/products.json?limit=250`, XML sitemaps, `/collections/all`,
  and headless Playwright Chromium (`--disable-http2`) login fallback (`CONTARMARKET_USER` / `DISTRIBUTOR_USER`).
- Exports `incoming/Contarmarket_Catalog.csv`, `indexed/Contarmarket_Catalog.csv`, and
  `indexed/contarmarket_normalized.csv/.parquet`, and registers SKUs in SQLite `catalog_ingest_queue`.
- Enforces MIN_MONTHLY_VELOCITY (60 u/mo), MIN_UNIT_NET_PROFIT ($3.00/u), and MIN_MONTHLY_PROFIT_POOL
  ($500.00/mo on our rotational share) before saving to `verified_deals` or pushing to Google Sheets.
"""

import argparse
import fcntl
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
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import pandas as pd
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
    format="%(asctime)s [%(levelname)s] ContarmarketScraper: %(message)s"
)
logger = logging.getLogger("ContarmarketScraper")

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

OUT_CSV = INCOMING_DIR / "Contarmarket_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Contarmarket_Catalog.csv"
NORM_CSV = INDEXED_DIR / "contarmarket_normalized.csv"
NORM_PQ = INDEXED_DIR / "contarmarket_normalized.parquet"
CACHE_FILE = DATA_DIR / "contarmarket_upc_cache.json"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
SCRAPER_LOCK = Path("/tmp/scrape_contarmarket.lock")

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

BASE_SITE = "https://contarmarket.com"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
}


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


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    b = norm_brand(brand)
    if not b or b in ("CONTARMARKET", "UNKNOWN", "GENERIC", "NA"):
        return False
    if b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def load_cache() -> Dict[str, Dict[str, Any]]:
    if CACHE_FILE.exists():
        try:
            data = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def save_cache(cache: Dict[str, Dict[str, Any]]) -> None:
    try:
        CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
        CACHE_FILE.write_text(json.dumps(cache, indent=2), encoding="utf-8")
    except Exception as exc:
        logger.warning(f"Could not save Contarmarket cache: {exc}")


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 144:
            return val
    return 1


def create_contarmarket_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update(HEADERS)
    user = (os.getenv("CONTARMARKET_USER") or os.getenv("DISTRIBUTOR_USER") or "").strip()
    pwd = (os.getenv("CONTARMARKET_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()
    if not user or not pwd:
        return sess
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            browser = p.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-dev-shm-usage", "--disable-http2", "--disable-blink-features=AutomationControlled"],
            )
            ctx = browser.new_context(user_agent=HEADERS["User-Agent"], ignore_https_errors=True)
            page = ctx.new_page()
            for login_path in ("/account/login", "/login"):
                try:
                    resp = page.goto(f"{BASE_SITE}{login_path}", timeout=25000, wait_until="domcontentloaded")
                    if resp and resp.status < 400:
                        u_loc = page.locator("input[type='email']:visible, input[name*='email' i]:visible").first
                        p_loc = page.locator("input[type='password']:visible").first
                        if u_loc.count() > 0 and p_loc.count() > 0:
                            u_loc.fill(user, timeout=10000)
                            p_loc.fill(pwd, timeout=10000)
                            page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=10000)
                            page.wait_for_timeout(4000)
                            logger.info(f"Authenticated Contarmarket session for {user}")
                            break
                except Exception:
                    continue
            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".contarmarket.com"))
            browser.close()
    except Exception:
        pass
    return sess


def harvest_shopify_products_json(sess: requests.Session, cache: Dict[str, Dict[str, Any]]) -> int:
    """Fast-path Shopify /products.json endpoint (250 items per page)."""
    added = 0
    for pg in range(1, 25):
        try:
            resp = sess.get(f"{BASE_SITE}/products.json?limit=250&page={pg}", timeout=25)
            if resp.status_code != 200 or "json" not in (resp.headers.get("content-type") or "").lower():
                break
            products = resp.json().get("products") or []
            if not products:
                break
            for prod in products:
                handle = str(prod.get("handle") or "").strip()
                url = f"{BASE_SITE}/products/{handle}" if handle else ""
                base_title = str(prod.get("title") or "").strip()
                brand = str(prod.get("vendor") or "CONTARMARKET").strip()
                for var in prod.get("variants") or []:
                    if not isinstance(var, dict) or not var.get("available", True):
                        continue
                    v_title = str(var.get("title") or "").strip()
                    title = base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                    upc = normalize_upc(var.get("barcode") or "")
                    sku = str(var.get("sku") or var.get("id") or handle).strip().upper()
                    try:
                        price = float(var.get("price") or 0)
                    except ValueError:
                        price = 0.0
                    key = f"{url}#variant={var.get('id', sku)}" if url else sku
                    if price > 0 and (upc or sku):
                        cache[key] = {
                            "url": url or f"{BASE_SITE}/search?q={urllib.parse.quote_plus(sku)}",
                            "upc": upc,
                            "sku": sku,
                            "mpn": sku,
                            "title": title,
                            "brand": brand,
                            "price": price,
                        }
                        added += 1
            time.sleep(0.35)
        except Exception:
            break
    if added > 0:
        logger.info(f"Shopify /products.json fast-path harvested {added:,} Contarmarket variants.")
    return added


def discover_product_urls(sess: requests.Session) -> List[str]:
    urls: Set[str] = set()
    sitemap_candidates = [f"{BASE_SITE}/sitemap.xml", f"{BASE_SITE}/sitemap_index.xml"]
    visited_sitemaps: Set[str] = set()

    while sitemap_candidates:
        sm_url = sitemap_candidates.pop(0)
        if sm_url in visited_sitemaps:
            continue
        visited_sitemaps.add(sm_url)
        try:
            resp = sess.get(sm_url, timeout=25)
            if resp.status_code != 200:
                continue
            root = ET.fromstring(resp.content)
            for elem in root.iter():
                tag = elem.tag.split("}")[-1].lower()
                if tag == "loc" and elem.text:
                    loc = elem.text.strip()
                    if loc.endswith(".xml") or "sitemap" in loc.lower():
                        if loc not in visited_sitemaps:
                            sitemap_candidates.append(loc)
                    elif "/products/" in loc or "/product/" in loc:
                        urls.add(loc.split("?")[0])
        except Exception as exc:
            logger.warning(f"Sitemap fetch issue on {sm_url}: {exc}")

    if len(urls) < 50:
        for pg in range(1, 35):
            try:
                r = sess.get(f"{BASE_SITE}/collections/all?page={pg}", timeout=20)
                if r.status_code != 200:
                    break
                found = re.findall(r'href="(/products/[^"#?]+)"', r.text)
                before = len(urls)
                for path in found:
                    urls.add(BASE_SITE + path)
                if len(urls) == before:
                    break
            except Exception:
                break

    logger.info(f"Contarmarket discovered {len(urls)} product URLs")
    return sorted(urls)


def parse_product_html(url: str, html: str) -> Optional[Dict[str, Any]]:
    ld_blocks = re.findall(r'<script[^>]+type="application/ld\+json"[^>]*>(.*?)</script>', html, re.S | re.I)
    title = ""
    brand = ""
    sku = ""
    mpn = ""
    upc = ""
    price = 0.0
    in_stock = True

    for raw_ld in ld_blocks:
        try:
            obj = json.loads(raw_ld.strip())
            items = obj if isinstance(obj, list) else [obj]
            for it in items:
                if str(it.get("@type") or "").lower() == "product":
                    title = str(it.get("name") or title).strip()
                    b = it.get("brand")
                    if isinstance(b, dict):
                        brand = str(b.get("name") or brand).strip()
                    elif isinstance(b, str):
                        brand = b.strip()
                    sku = str(it.get("sku") or sku).strip()
                    mpn = str(it.get("mpn") or mpn).strip()
                    for g_key in ("gtin12", "gtin13", "gtin14", "gtin", "upc", "barcode"):
                        if it.get(g_key):
                            upc = normalize_upc(it.get(g_key))
                            if upc:
                                break
                    offers = it.get("offers")
                    if isinstance(offers, list) and offers:
                        offers = offers[0]
                    if isinstance(offers, dict):
                        p_val = float(offers.get("price") or 0)
                        if p_val > 0:
                            price = p_val
                        avail = str(offers.get("availability") or "")
                        if "outofstock" in avail.lower():
                            in_stock = False
        except Exception:
            continue

    if not upc or price <= 0:
        for raw_code in re.findall(r'"(?:barcode|gtin|upc)"\s*:\s*"(\d{11,14})"', html, re.I):
            nc = normalize_upc(raw_code)
            if nc:
                upc = nc
                break
        if price <= 0:
            m_p = re.search(r'"price"\s*:\s*(\d+)', html)
            if m_p:
                cents = int(m_p.group(1))
                if cents >= 100:
                    price = round(cents / 100.0, 2)

    if not upc:
        for raw_code in re.findall(r"(?:upc|gtin|ean|barcode)[^0-9]{0,25}(\d{11,14})", html, re.I):
            nc = normalize_upc(raw_code)
            if nc:
                upc = nc
                break

    if (not upc and not sku and not mpn) or price <= 0 or not in_stock:
        return None

    return {
        "url": url,
        "upc": upc,
        "sku": sku or mpn,
        "mpn": mpn or sku,
        "title": title,
        "brand": brand,
        "price": price,
    }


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
    for r in records:
        raw_upc = normalize_upc(r.get("upc"))
        mpn = str(r.get("mpn") or r.get("sku") or "").strip().upper()
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "CONTARMARKET",
            gtin14,
            raw_upc,
            mpn,
            str(r.get("title") or "").strip()[:180],
            round(float(r["single_unit_cost"]), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def save_verified_deals_to_sqlite(leads: List[Dict[str, Any]]) -> int:
    if not leads or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()
    cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not cols:
        conn.close()
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    saved = 0
    for item in leads:
        row_map = {
            "asin": item["asin"],
            "title": item["title"][:180],
            "brand": norm_brand(item["brand"]),
            "vendor": "CONTARMARKET",
            "confidence_tier": "[VERIFIED WHOLESALE]",
            "mpn": item.get("mpn", ""),
            "upc": item.get("upc", ""),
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
        saved += 1

    conn.commit()
    conn.close()
    return saved


def fetch_keepa_by_upcs(upcs: List[str], blocked: Set[str]) -> Dict[str, Dict[str, Any]]:
    if not KEEPA_API_KEY or not upcs:
        return {}
    out: Dict[str, Dict[str, Any]] = {}

    for i in range(0, len(upcs), 50):
        batch = upcs[i : i + 50]
        params = {
            "key": KEEPA_API_KEY,
            "domain": 1,
            "code": ",".join(batch),
            "stats": 90,
            "history": 0,
        }
        payload: Optional[Dict[str, Any]] = None

        for attempt in range(1, 15):
            try:
                resp = requests.get("https://api.keepa.com/product", params=params, timeout=35)
                if resp.status_code == 429:
                    wait_sec = 65
                    try:
                        refill_ms = int(resp.json().get("refillIn") or 0)
                        if refill_ms > 0:
                            wait_sec = max(20, int(refill_ms / 1000) + 6)
                    except Exception:
                        pass
                    logger.info(
                        f"[KEEPA-429] Token bucket empty on batch {i // 50 + 1} "
                        f"(attempt {attempt}/14). Waiting {wait_sec}s for refill..."
                    )
                    time.sleep(wait_sec)
                    continue

                resp.raise_for_status()
                payload = resp.json()
                tokens_left = payload.get("tokensLeft")
                if isinstance(tokens_left, (int, float)) and tokens_left <= 35:
                    refill_ms = int(payload.get("refillIn") or 45000)
                    wait_sec = max(30, min(90, int(refill_ms / 1000) + 8))
                    logger.info(f"[KEEPA-THROTTLE] tokensLeft={tokens_left}; pausing {wait_sec}s for refill...")
                    time.sleep(wait_sec)
                break
            except Exception as exc:
                logger.warning(f"Keepa lookup failed on batch {i // 50 + 1}: {exc}")
                time.sleep(6)

        if not payload:
            continue

        for prod in payload.get("products") or []:
            asin = str(prod.get("asin") or "").strip().upper()
            if not asin:
                continue
            brand = str(prod.get("brand") or "").strip()
            if brand and is_blocked(brand, blocked):
                continue

            pkg_weight_g = prod.get("packageWeight") or prod.get("itemWeight") or 0
            if pkg_weight_g and (pkg_weight_g / 453.592) > 10.0:
                continue

            stats = prod.get("stats") or {}
            current = stats.get("current") or []
            avg90 = stats.get("avg90") or []

            bb_cents = next(
                (current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0),
                0,
            )
            avg90_cents = next(
                (avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0),
                bb_cents,
            )
            bsr = current[3] if len(current) > 3 and current[3] and current[3] > 0 else 0
            fba = max(0, int(stats.get("offerCountFBA") or 0))
            fbm = max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(
                fba + fbm,
                int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0),
            )

            rec = {
                "asin": asin,
                "title": prod.get("title") or "",
                "brand": brand,
                "category": (prod.get("categoryTree") or [{}])[0].get("name", ""),
                "buy_box_price": round(bb_cents / 100.0, 2),
                "avg90_bb": round(avg90_cents / 100.0, 2),
                "sales_rank": int(bsr),
                "competitive_fba": fba,
                "fbm_sellers": fbm,
                "total_sellers": total_sellers,
                "monthly_velocity": int(prod.get("monthlySold") or 0),
                "drops_90": int(stats.get("salesRankDrops90") or 0),
                "fba_fee": round(((prod.get("fbaFees") or {}).get("pickAndPackFee") or 0) / 100.0, 2),
            }
            for field in ("upcList", "eanList"):
                for c in prod.get(field) or []:
                    nc = normalize_upc(c)
                    if nc:
                        out[nc] = rec

        if (i // 50 + 1) % 5 == 0:
            logger.info(
                f"[KEEPA] Processed {min(i + 50, len(upcs))}/{len(upcs)} UPCs | "
                f"tokensLeft={payload.get('tokensLeft')}"
            )
        time.sleep(1.5)

    return out


def push_to_sheets_safe(leads: List[Dict[str, Any]]) -> None:
    if not leads or not WEBHOOK_URL:
        return
    sheet_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(sheet_lock, fcntl.LOCK_EX)
        for i in range(0, len(leads), 40):
            chunk = leads[i : i + 40]
            is_last = (i + 40) >= len(leads)
            for attempt in range(1, 6):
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
                        logger.info(f"[POST] Batch {i // 40 + 1}: {resp.text[:160]}")
                        break
                except Exception:
                    pass
                time.sleep(6 * attempt)
            time.sleep(2.0)
    finally:
        try:
            fcntl.flock(sheet_lock, fcntl.LOCK_UN)
            sheet_lock.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Contarmarket Wholesale Catalog Scraper v3.1")
    parser.add_argument("--discount", type=float, default=0.0, help="Account/volume discount rate (default 0.0)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Inbound shipping/prep per unit ($)")
    parser.add_argument("--max-html-fetches", type=int, default=500, help="Max uncached product pages to fetch per run")
    parser.add_argument("--refresh-cache", action="store_true", help="Re-fetch cached product pages for fresh prices")
    parser.add_argument("--dry-run", action="store_true", help="Do not post to Google Sheets webhook")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ContarmarketScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        cache = load_cache()
        sess = create_contarmarket_session()

        harvest_shopify_products_json(sess, cache)
        urls = discover_product_urls(sess)

        to_fetch = urls if args.refresh_cache else [u for u in urls if u not in cache]
        to_fetch = to_fetch[: args.max_html_fetches]
        logger.info(f"Contarmarket cache size: {len(cache)} | Fetching {len(to_fetch)} product pages...")

        for idx, u in enumerate(to_fetch, 1):
            try:
                resp = sess.get(u, timeout=20)
                if resp.status_code == 200:
                    parsed = parse_product_html(u, resp.text)
                    if parsed:
                        cache[u] = parsed
                    elif u in cache:
                        del cache[u]
                if idx % 100 == 0:
                    logger.info(f"Fetched {idx}/{len(to_fetch)} HTML pages | Cached valid items: {len(cache)}")
                time.sleep(0.25)
            except Exception:
                continue

        save_cache(cache)

        parsed_items: Dict[str, Dict[str, Any]] = {}
        for res in cache.values():
            if not isinstance(res, dict):
                continue
            upc = normalize_upc(res.get("upc"))
            mpn_val = str(res.get("mpn") or res.get("sku") or upc).strip().upper()
            price = float(res.get("price") or 0)
            if (not upc and not mpn_val) or price <= 0:
                continue
            brand = str(res.get("brand") or "").strip()
            if brand and is_blocked(brand, blocked):
                continue

            title = str(res.get("title") or "")
            net_pack = price * (1.0 - args.discount)
            pack_qty = extract_pack_count(title)
            unit_cost = round((net_pack / pack_qty) + args.inbound_per_unit, 4)
            prod_url = str(res.get("url") or "").strip() or f"{BASE_SITE}/search?q={urllib.parse.quote_plus(upc or mpn_val)}"

            dedup_key = upc if upc else f"MPN:{mpn_val}"
            if dedup_key in parsed_items and unit_cost >= parsed_items[dedup_key]["single_unit_cost"]:
                continue

            parsed_items[dedup_key] = {
                "vendor": "CONTARMARKET",
                "upc": upc,
                "gtin14": upc.zfill(14) if upc else "",
                "sku": str(res.get("sku") or mpn_val),
                "mpn": mpn_val,
                "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn_val),
                "title": title,
                "brand": norm_brand(brand) if brand else "CONTARMARKET",
                "pack_qty": pack_qty,
                "case_qty": pack_qty,
                "single_unit_cost": unit_cost,
                "unit_cost": unit_cost,
                "wholesale_cost": unit_cost,
                "direct_url": prod_url,
            }

        if parsed_items and not args.dry_run:
            df = pd.DataFrame(list(parsed_items.values())).drop_duplicates(subset=["mpn", "title"], keep="last")
            df.to_csv(OUT_CSV, index=False)
            shutil.copy2(OUT_CSV, INDEXED_CSV)
            df.to_csv(NORM_CSV, index=False)
            try:
                df.to_parquet(NORM_PQ, index=False)
            except Exception:
                pass
            enq = enqueue_to_sqlite(list(parsed_items.values()))
            logger.info(f"Exported {len(df):,} Contarmarket SKUs -> {INDEXED_CSV} & {NORM_PQ} (enqueued {enq:,} into SQLite queue).")

            norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
            if norm_script.exists():
                subprocess.run(
                    [sys.executable, str(norm_script), str(OUT_CSV), str(INDEXED_DIR), "CONTARMARKET"],
                    check=False,
                )

        upc_items = {v["upc"]: v for v in parsed_items.values() if v.get("upc")}
        logger.info(f"[FUNNEL] Contarmarket valid UPCs: {len(upc_items)}. Querying Keepa...")
        keepa_map = fetch_keepa_by_upcs(list(upc_items.keys()), blocked=blocked)
        logger.info(f"[FUNNEL] Keepa ASIN matches: {len(keepa_map)}")

        rejections = {
            "no_keepa_or_low_bb": 0,
            "single_seller_or_bad_fba": 0,
            "negative_margin": 0,
            "roi_out_of_bounds": 0,
            "below_60u_or_500_pool": 0,
        }
        qualified: List[Dict[str, Any]] = []

        for upc, item in upc_items.items():
            kp = keepa_map.get(upc)
            if not kp or kp["buy_box_price"] < 12.0:
                rejections["no_keepa_or_low_bb"] += 1
                continue
            if kp["total_sellers"] < 2:
                rejections["single_seller_or_bad_fba"] += 1
                continue

            amz_title = kp["title"] or item["title"]
            amz_pack = extract_pack_count(amz_title)
            landed_bundle_cogs = round(item["single_unit_cost"] * amz_pack, 2)
            bb = min(kp["buy_box_price"], kp["avg90_bb"]) if kp["avg90_bb"] > 0 else kp["buy_box_price"]
            if landed_bundle_cogs >= bb:
                rejections["negative_margin"] += 1
                continue

            ref_fee = round(bb * 0.15, 2)
            base_fba = kp["fba_fee"] if kp["fba_fee"] > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            fba_fee = round(base_fba + (base_fba * 0.035) + (0.38 if bb < 15.0 else 0.0), 2)
            net_profit = round(bb - ref_fee - fba_fee - landed_bundle_cogs, 2)
            if net_profit < float(MIN_UNIT_NET_PROFIT):
                rejections["negative_margin"] += 1
                continue

            roi_pct = round((net_profit / landed_bundle_cogs) * 100.0, 1)
            if roi_pct < 18.0 or roi_pct > 350.0:
                rejections["roi_out_of_bounds"] += 1
                continue

            vel = kp["monthly_velocity"] if kp["monthly_velocity"] > 0 else max(1, round((kp["drops_90"] / 3.0) * 1.15))
            our_share = max(1, round(vel / float(max(2, kp["competitive_fba"] + 1))))
            our_monthly_profit = round(our_share * net_profit, 2)
            if vel < int(MIN_MONTHLY_VELOCITY) or our_monthly_profit < float(MIN_MONTHLY_PROFIT_POOL):
                rejections["below_60u_or_500_pool"] += 1
                continue

            qualified.append({
                "asin": kp["asin"],
                "title": amz_title,
                "brand": kp["brand"] or item["brand"],
                "category": kp["category"],
                "pack_count": amz_pack,
                "monthly_velocity": vel,
                "competitive_fba": kp["competitive_fba"],
                "fbm_sellers": kp["fbm_sellers"],
                "total_sellers": kp["total_sellers"],
                "sales_rank": kp["sales_rank"],
                "days_to_fba": 6,
                "buy_box_price": bb,
                "avg90_bb": kp["avg90_bb"],
                "wholesale_cost": landed_bundle_cogs,
                "vendor_unit_cost": round(item["single_unit_cost"], 2),
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": round(vel * net_profit, 2),
                "vendor": "CONTARMARKET",
                "mpn": item["mpn"],
                "upc": item["upc"],
                "direct_url": item["direct_url"],
                "notes": (
                    f"CONTAR SKU {item['sku']} (MPN {item['mpn']}) | "
                    f"${item['single_unit_cost']:.2f}/u x {amz_pack}-pk = ${landed_bundle_cogs:.2f} COGS | "
                    f"{roi_pct:.1f}% ROI | ${our_monthly_profit:,.0f}/mo Our Share | {item['direct_url']}"
                ),
            })

        logger.info(f"[FUNNEL] Qualified: {len(qualified)} | Rejections: {rejections}")
        if args.dry_run or not qualified:
            return

        save_verified_deals_to_sqlite(qualified)
        push_to_sheets_safe(qualified)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
