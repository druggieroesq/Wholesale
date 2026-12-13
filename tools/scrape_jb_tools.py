#!/usr/bin/env python3
"""
tools/scrape_jb_tools.py
------------------------
Permanent Live Product-Page Catalog Scraper & Queue Ingestor for JB Tools (jbtools.com)
- Crawls all jbtools.com XML product sitemaps for automotive/shop/diagnostic SKUs.
- Extracts live pricing, UPC/GTIN-12/13/14, Brand, and MPN from JSON-LD & PDP markup
  across 8 concurrent workers.
- Strictly filters out IP-blocked brands (`data/ip_blocklist.json`), oversized shop
  equipment (> 45 lbs), and slug-only rows lacking a real UPC or alphanumeric MPN.
- Exports normalized CSV to `data/catalogs/wholesale_catalogs/incoming/Jb_Tools_Catalog.csv`
  AND automatically enqueues all clean SKUs into SQLite `catalog_ingest_queue`.
"""

import os
import re
import sys
import json
import time
import fcntl
import sqlite3
import logging
import argparse
import xml.etree.ElementTree as ET
from pathlib import Path
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Set, Tuple

import requests
import pandas as pd
from bs4 import BeautifulSoup

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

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
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
OUT_CSV = INCOMING_DIR / "Jb_Tools_Catalog.csv"
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path("/tmp/scrape_jb_tools.lock")

SITEMAP_INDEX = "https://www.jbtools.com/xmlsitemap.php"
XML_NS = {"ns": "http://www.sitemaps.org/schemas/sitemap/0.9"}

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def load_blocked_brands() -> Set[str]:
    if not BLOCKLIST_PATH.exists():
        return set()
    try:
        raw = json.loads(BLOCKLIST_PATH.read_text(encoding="utf-8", errors="ignore"))
        items = raw if isinstance(raw, list) else raw.get("brands", [])
        return {str(b).upper().strip() for b in items if b}
    except Exception:
        return set()


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    b = brand.upper().strip()
    if not b or b in ("JB TOOLS", "UNKNOWN", "GENERIC", "N/A") or b in blocked:
        return True
    return any(blk in b or b in blk for blk in blocked if len(blk) >= 4)


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


def discover_product_urls(max_urls: int = 5000) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()
    try:
        r = requests.get(SITEMAP_INDEX, headers=HEADERS, timeout=25)
        sub_maps: List[str] = []
        if r.status_code == 200:
            root = ET.fromstring(r.content)
            sub_maps = [
                loc.text.strip()
                for loc in root.findall(".//ns:sitemap/ns:loc", XML_NS)
                if loc.text and "product" in loc.text.lower()
            ]
        if not sub_maps:
            sub_maps = [
                f"https://www.jbtools.com/xmlsitemap.php?type=products&page={i}"
                for i in range(1, 20)
            ]

        logger.info(f"Scanning {len(sub_maps)} JB Tools product sitemaps...")
        for sm in sub_maps:
            if len(urls) >= max_urls:
                break
            try:
                sr = requests.get(sm, headers=HEADERS, timeout=25)
                if sr.status_code != 200:
                    continue
                sroot = ET.fromstring(sr.content)
                for loc in sroot.findall(".//ns:url/ns:loc", XML_NS):
                    if not loc.text:
                        continue
                    u = loc.text.strip()
                    low = u.lower()
                    if u in seen or any(skip in low for skip in ("/blog/", "/brands/", "/categories/", "/search.php")):
                        continue
                    seen.add(u)
                    urls.append(u)
                    if len(urls) >= max_urls:
                        break
            except Exception as exc:
                logger.debug(f"Sitemap slice notice ({sm}): {exc}")
    except Exception as exc:
        logger.warning(f"JB Tools sitemap discovery notice: {exc}")
    return urls


def parse_product_page(url: str, blocked: Set[str]) -> Optional[Dict[str, Any]]:
    try:
        resp = requests.get(url, headers=HEADERS, timeout=18)
        if resp.status_code == 429:
            time.sleep(2.5)
            resp = requests.get(url, headers=HEADERS, timeout=18)
        if resp.status_code != 200:
            return None

        html = resp.text
        if "OUT OF STOCK" in html.upper() and "ADD TO CART" not in html.upper():
            return None

        soup = BeautifulSoup(html, "html.parser")
        title, brand, mpn, upc, price = "", "", "", "", 0.0

        for script in soup.find_all("script", type="application/ld+json"):
            if not script.string:
                continue
            try:
                data = json.loads(script.string)
                items = data if isinstance(data, list) else [data]
                for it in items:
                    if not isinstance(it, dict):
                        continue
                    if "@graph" in it and isinstance(it["@graph"], list):
                        items.extend(it["@graph"])
                    if "PRODUCT" in str(it.get("@type", "")).upper():
                        title = str(it.get("name", "")).strip()
                        b_val = it.get("brand", "")
                        brand = str(b_val.get("name") if isinstance(b_val, dict) else b_val or "").strip()
                        mpn = str(it.get("mpn") or it.get("sku") or "").strip()
                        for gk in ("gtin12", "gtin13", "gtin14", "gtin", "upc", "ean"):
                            upc = normalize_upc(it.get(gk))
                            if upc:
                                break
                        offers = it.get("offers", {})
                        if isinstance(offers, list) and offers:
                            offers = offers[0]
                        if isinstance(offers, dict):
                            if "OUTOFSTOCK" in str(offers.get("availability", "")).upper():
                                return None
                            price = float(str(offers.get("price", 0.0) or 0.0).replace("$", "").replace(",", ""))
                        break
            except Exception:
                continue

        if not brand:
            b_el = soup.select_one(".productView-brand a, [itemprop='brand']")
            if b_el:
                brand = (b_el.get("content") or b_el.get_text(strip=True) or "").strip()

        if not brand or is_blocked(brand, blocked):
            return None

        if not title:
            h1 = soup.find("h1")
            title = h1.get_text(strip=True) if h1 else ""

        if not mpn:
            sku_el = soup.select_one("[data-product-sku], dd.productView-info-value")
            if sku_el:
                mpn = sku_el.get_text(strip=True)

        if price <= 0:
            p_el = soup.select_one(".price--withoutTax, .productView-price .price, [data-product-price-without-tax]")
            if p_el:
                m = re.search(r"\$([0-9,]+\.[0-9]{2})", p_el.get_text())
                if m:
                    price = float(m.group(1).replace(",", ""))

        if not upc:
            m_upc = re.search(r'"(?:upc|gtin\d*)"\s*:\s*"(\d{11,14})"|\b(?:UPC|GTIN)[:\s#]*([0-9]{11,14})\b', html, re.IGNORECASE)
            if m_upc:
                upc = normalize_upc(m_upc.group(1) or m_upc.group(2))

        # Reject corrupted hex hashes, URL-slug words, or records with neither UPC nor alphanumeric MPN
        if not title or price < 3.0 or price > 1500.0:
            return None
        if re.fullmatch(r"[0-9A-Fa-f]{12,}", mpn) or mpn.upper() == title.upper():
            return None
        if not upc and (not mpn or not re.search(r"\d", mpn)):
            return None

        m_wt = re.search(r"\b(\d+(?:\.\d+)?)\s*(?:lbs?|pounds?)\b", html, re.IGNORECASE)
        if m_wt and float(m_wt.group(1)) > 45.0:
            return None

        pack_qty = 1
        m_pk = re.search(r"(?:pack\s*of|pk\s*of|set\s*of)\s*(\d+)|\b(\d+)[-\s]?(?:pack|pk|pc)\b", title, re.IGNORECASE)
        if m_pk:
            val = int(m_pk.group(1) or m_pk.group(2))
            if 1 <= val <= 48:
                pack_qty = val

        return {
            "vendor": "JB TOOLS",
            "brand": brand.upper(),
            "mpn": mpn,
            "upc": upc,
            "title": title[:180],
            "wholesale_cost": round(price, 2),
            "uom": "EA",
            "pack_qty": pack_qty,
            "direct_url": url,
        }
    except Exception:
        return None


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    """Inserts clean JB Tools rows into `catalog_ingest_queue` matching live table columns."""
    if not records or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cols = [r[1] for r in cur.execute("PRAGMA table_info(catalog_ingest_queue)").fetchall()]
    if not cols:
        conn.close()
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    inserted = 0
    for r in records:
        row_map = {
            "vendor": "JB TOOLS",
            "brand": r["brand"],
            "mpn": r["mpn"],
            "upc": r["upc"],
            "title": r["title"],
            "wholesale_cost": r["wholesale_cost"],
            "cost": r["wholesale_cost"],
            "pack_qty": r["pack_qty"],
            "direct_url": r["direct_url"],
            "source_file": OUT_CSV.name,
            "enqueued_at": now_iso,
            "created_at": now_iso,
            "spapi_checked": 0,
            "keepa_checked": 0,
        }
        use_cols = [c for c in cols if c in row_map]
        cur.execute(
            f"INSERT OR IGNORE INTO catalog_ingest_queue ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)})",
            [row_map[c] for c in use_cols],
        )
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def run_jb_tools_ingestion(max_items: int = 3500, workers: int = 8) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another JBToolsScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        logger.info("Starting live JB Tools catalog scrape...")
        blocked = load_blocked_brands()

        urls = discover_product_urls(max_urls=max_items)
        logger.info(f"Discovered {len(urls):,} JB Tools product URLs. Harvesting across {workers} workers...")

        records: List[Dict[str, Any]] = []
        seen_keys: Set[Tuple[str, str]] = set()

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(parse_product_page, u, blocked): u for u in urls}
            for idx, fut in enumerate(as_completed(futures), 1):
                item = fut.result()
                if item:
                    key = (item["brand"], item["upc"] or item["mpn"])
                    if key not in seen_keys:
                        seen_keys.add(key)
                        records.append(item)
                if idx % 250 == 0:
                    logger.info(f"Crawled {idx:,}/{len(urls):,} pages -> {len(records):,} IP-clean JB Tools SKUs...")

        if not records:
            logger.warning("No live records extracted from JB Tools.")
            return 0

        df = pd.DataFrame(records).drop_duplicates(subset=["brand", "mpn"])
        df.to_csv(OUT_CSV, index=False)
        enqueued = enqueue_to_sqlite(df.to_dict(orient="records"))
        logger.info(
            f"Exported {len(df):,} IP-clean JB Tools SKUs -> {OUT_CSV} "
            f"and enqueued {enqueued:,} into catalog_ingest_queue."
        )
        return len(df)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="JB Tools Live Product Scraper")
    parser.add_argument("--max-items", "--max-urls", dest="max_items", type=int, default=3500, help="Max product pages to crawl")
    parser.add_argument("--workers", type=int, default=8, help="Concurrent HTTP workers")
    args = parser.parse_args()
    count = run_jb_tools_ingestion(max_items=args.max_items, workers=args.workers)
    sys.exit(0 if count > 0 else 1)
