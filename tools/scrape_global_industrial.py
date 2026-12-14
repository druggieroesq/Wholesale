#!/usr/bin/env python3
"""
tools/scrape_global_industrial.py (v3.0 — Global Industrial B2B Catalog Scraper)
------------------------------------------------------------------------------
Authenticates to globalindustrial.com using DISTRIBUTOR_USER / DISTRIBUTOR_PASS,
harvests open-brand MRO, material handling, janitorial, safety, HVAC, and storage SKUs,
and writes Global_Industrial_Catalog.csv + global_normalized.csv/.parquet to
data/catalogs/wholesale_catalogs/indexed/.
"""

import argparse
import json
import logging
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote_plus, urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] GlobalIndustrialScraper: %(message)s",
)
logger = logging.getLogger("GlobalIndustrialScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.globalindustrial.com"
DIST_USER = (os.getenv("GLOBAL_INDUSTRIAL_USER") or os.getenv("DISTRIBUTOR_USER") or "wholesale.bizbridge@gmail.com").strip()
DIST_PASS = (os.getenv("GLOBAL_INDUSTRIAL_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

SEARCH_TERMS = [
    "storage bins",
    "casters wheels",
    "janitorial supplies",
    "safety equipment",
    "packaging shipping supplies",
    "hvac fans heaters",
    "plumbing hardware",
    "electrical supplies",
    "hand tools",
    "material handling",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for base in (DATA_DIR, ROOT_DIR / "data"):
        for fname in ("ip_blocklist.json", "ip_blacklist.json"):
            p = base / fname
            if not p.exists():
                continue
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, list):
                    blocked.update(str(b).strip().upper() for b in raw if b)
                elif isinstance(raw, dict):
                    for k in ("permanent_blocks", "brands"):
                        blocked.update(str(b).strip().upper() for b in raw.get(k, []) if isinstance(b, str) and b)
            except Exception:
                continue
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if b_up in blocked:
        return True
    return any(b and len(b) >= 4 and b in t_up for b in blocked)


def login_global_session(sess: requests.Session) -> requests.Session:
    if not DIST_USER or not DIST_PASS:
        return sess
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            ctx = browser.new_context(user_agent=HEADERS["User-Agent"])
            page = ctx.new_page()
            page.goto(f"{BASE_URL}/login", timeout=30000, wait_until="domcontentloaded")
            page.locator("input[type='email']:visible, input[name*='user' i]:visible, input[name*='email' i]:visible").first.fill(DIST_USER, timeout=15000)
            page.locator("input[type='password']:visible").first.fill(DIST_PASS, timeout=15000)
            page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=15000)
            page.wait_for_timeout(4500)
            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".globalindustrial.com"))
            browser.close()
            logger.info("Authenticated Global Industrial B2B session for %s", DIST_USER)
    except Exception as exc:
        logger.warning("Global Industrial Playwright login fallback (using public B2B catalog): %s", exc)
    return sess


def parse_price(text: str) -> float:
    m = re.search(r"\$\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of|pkg\s*qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs)\b", str(text or ""), re.I)
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
            return val
    return 1


def discover_product_urls(sess: requests.Session, max_pages: int = 4) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()
    for term in SEARCH_TERMS:
        for page in range(1, max_pages + 1):
            target = f"{BASE_URL}/searchResult?q={quote_plus(term)}&page={page}"
            try:
                r = sess.get(target, timeout=22)
                if r.status_code != 200:
                    break
                soup = BeautifulSoup(r.text, "html.parser")
                added = 0
                for a in soup.find_all("a", href=True):
                    href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
                    if BASE_URL in href and "/p/" in href.lower():
                        if href not in seen:
                            seen.add(href)
                            urls.append(href)
                            added += 1
                logger.info("Global Industrial term '%s' p.%d -> +%d URLs (total=%d)", term, page, added, len(urls))
                if added == 0:
                    break
                time.sleep(0.5)
            except Exception:
                break
    return urls


def scrape_product_page(sess: requests.Session, url: str, blocked: Set[str]) -> Optional[Dict[str, Any]]:
    try:
        r = sess.get(url, timeout=20)
        if r.status_code != 200:
            return None
        soup = BeautifulSoup(r.text, "html.parser")
        h1 = soup.find("h1")
        title = re.sub(r"\s+", " ", h1.get_text(" ", strip=True)) if h1 else ""
        if not title:
            return None

        full_text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
        brand_m = re.search(r"(?:Brand|Manufacturer)\s*:?\s*([A-Za-z0-9&\-\s]{2,35})", full_text)
        brand = brand_m.group(1).strip() if brand_m else title.split()[0]

        if is_blocked(brand, title, blocked):
            return None

        price = 0.0
        for sel in ("[class*='price']", "[data-price]", ".product-price", ".your-price"):
            el = soup.select_one(sel)
            if el:
                price = parse_price(el.get_text(" ", strip=True))
                if price > 0:
                    break
        if price <= 0:
            price = parse_price(full_text)
        if price <= 0:
            return None

        gi_item = url.rstrip("/").split("/")[-1].upper()
        mpn_m = re.search(r"(?:Model\s*#|Mfr\s*#|Manufacturer\s*Part\s*#|MPN)\s*:?\s*([A-Z0-9\-]{3,28})", full_text, re.I)
        mpn = (mpn_m.group(1) if mpn_m else gi_item).strip().upper()
        upc_m = re.search(r"(?:UPC|GTIN)\s*:?\s*(\d{11,14})", full_text, re.I)
        upc = upc_m.group(1).zfill(14) if upc_m else ""
        case_qty = parse_pack_qty(title + " " + full_text[:1500])
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        return {
            "vendor": "Global Industrial",
            "brand": brand,
            "sku": gi_item,
            "mpn": mpn,
            "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
            "upc": upc,
            "gtin14": upc,
            "title": title,
            "unit_cost": unit_cost,
            "pack_price": round(price, 4),
            "case_qty": case_qty,
            "direct_url": url,
        }
    except Exception:
        return None


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No Global Industrial rows scraped; skipping file overwrite.")
        return
    df = pd.DataFrame(rows).drop_duplicates(subset=["sku", "title"])
    raw_out = INCOMING_DIR / "Global_Industrial_Catalog.csv"
    idx_out = INDEXED_DIR / "Global_Industrial_Catalog.csv"
    norm_csv = INDEXED_DIR / "global_normalized.csv"
    norm_pq = INDEXED_DIR / "global_normalized.parquet"

    df.to_csv(raw_out, index=False)
    df.to_csv(idx_out, index=False)
    df.to_csv(norm_csv, index=False)
    try:
        df.to_parquet(norm_pq, index=False)
    except Exception:
        pass
    logger.info("Saved %d Global Industrial SKUs to %s and %s", len(df), idx_out, norm_csv)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-items", type=int, default=3000)
    parser.add_argument("--max-pages", type=int, default=4)
    args = parser.parse_args()

    blocked = load_blocked_brands()
    sess = requests.Session()
    sess.headers.update(HEADERS)
    sess = login_global_session(sess)

    urls = discover_product_urls(sess, max_pages=args.max_pages)[: args.max_items]
    logger.info("Discovered %d Global Industrial product URLs.", len(urls))

    records: List[Dict[str, Any]] = []
    for idx, url in enumerate(urls, 1):
        rec = scrape_product_page(sess, url, blocked)
        if rec:
            records.append(rec)
        if idx % 50 == 0:
            logger.info("Processed %d/%d Global Industrial pages | Valid SKUs: %d", idx, len(urls), len(records))
        time.sleep(0.35)

    save_catalog(records)


if __name__ == "__main__":
    main()
