#!/usr/bin/env python3
"""
tools/scrape_clearbrand.py (v3.0 — Clearbrand Wholesale B2B Catalog Scraper)
---------------------------------------------------------------------------
Authenticates to Clearbrand's wholesale portal using DISTRIBUTOR_USER /
DISTRIBUTOR_PASS (or CLEARBRAND_URL / CLEARBRAND_USER / CLEARBRAND_PASS),
harvests open-brand SKUs with MPN/UPC/pack-qty extraction, filters out all
blocked brands from ip_blocklist.json, and writes Clearbrand_Catalog.csv +
clearbrand_normalized.csv/.parquet to data/catalogs/wholesale_catalogs/indexed/.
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
    format="%(asctime)s [%(levelname)s] ClearbrandScraper: %(message)s",
)
logger = logging.getLogger("ClearbrandScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = (os.getenv("CLEARBRAND_URL") or "https://www.clearbrand.com").rstrip("/")
DIST_USER = (os.getenv("CLEARBRAND_USER") or os.getenv("DISTRIBUTOR_USER") or "wholesale.bizbridge@gmail.com").strip()
DIST_PASS = (os.getenv("CLEARBRAND_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

SEARCH_TERMS = [
    "cleaning",
    "personal care",
    "health beauty",
    "household",
    "kitchen",
    "office",
    "pet",
    "automotive",
    "tools",
    "outdoor",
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


def login_clearbrand_session(sess: requests.Session) -> requests.Session:
    if not DIST_USER or not DIST_PASS:
        return sess
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            ctx = browser.new_context(user_agent=HEADERS["User-Agent"])
            page = ctx.new_page()
            for login_path in ("/account/login", "/login", "/customer/account/login"):
                try:
                    resp = page.goto(f"{BASE_URL}{login_path}", timeout=25000, wait_until="domcontentloaded")
                    if resp and resp.status < 400:
                        email_loc = page.locator(
                            "input[type='email']:visible, input[name*='email' i]:visible, input[name*='user' i]:visible, input[type='text']:visible"
                        ).first
                        pass_loc = page.locator("input[type='password']:visible").first
                        if email_loc.count() > 0 and pass_loc.count() > 0:
                            email_loc.fill(DIST_USER, timeout=12000)
                            pass_loc.fill(DIST_PASS, timeout=12000)
                            page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=12000)
                            page.wait_for_timeout(4500)
                            break
                except Exception:
                    continue
            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ""))
            browser.close()
            logger.info("Authenticated Clearbrand B2B session for %s on %s", DIST_USER, BASE_URL)
    except Exception as exc:
        logger.warning("Clearbrand Playwright login fallback (using public B2B catalog): %s", exc)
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
    m = re.search(
        r"(?:case\s*of|pack\s*of|pk\s*of|box\s*of|cs\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:cs|case|pk|pack|bx)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 1000:
            return val
    return 1


def try_shopify_products_json(sess: requests.Session, max_items: int, blocked: Set[str]) -> List[Dict[str, Any]]:
    """Fast-path for Shopify/headless B2B storefronts exposing /products.json."""
    records: List[Dict[str, Any]] = []
    page = 1
    while len(records) < max_items and page <= 40:
        try:
            r = sess.get(f"{BASE_URL}/products.json?limit=250&page={page}", timeout=20)
            if r.status_code != 200 or "application/json" not in (r.headers.get("Content-Type") or ""):
                break
            products = r.json().get("products") or []
            if not products:
                break
            for prod in products:
                brand = str(prod.get("vendor") or "Clearbrand").strip()
                base_title = str(prod.get("title") or "").strip()
                handle = str(prod.get("handle") or "").strip()
                if not base_title or is_blocked(brand, base_title, blocked):
                    continue
                for var in prod.get("variants") or []:
                    v_title = str(var.get("title") or "").strip()
                    title = base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                    try:
                        price = float(var.get("price") or 0)
                    except (TypeError, ValueError):
                        price = 0.0
                    if price <= 0:
                        continue
                    sku = str(var.get("sku") or var.get("id") or handle).strip().upper()
                    barcode = re.sub(r"\D", "", str(var.get("barcode") or ""))
                    upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                    case_qty = parse_pack_qty(title)
                    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
                    records.append(
                        {
                            "vendor": "Clearbrand",
                            "brand": brand,
                            "sku": sku,
                            "mpn": sku,
                            "clean_mpn": re.sub(r"[^A-Z0-9]", "", sku),
                            "upc": upc,
                            "gtin14": upc,
                            "title": title,
                            "unit_cost": unit_cost,
                            "pack_price": round(price, 4),
                            "case_qty": case_qty,
                            "direct_url": f"{BASE_URL}/products/{handle}" if handle else BASE_URL,
                        }
                    )
                    if len(records) >= max_items:
                        break
            logger.info("Clearbrand JSON page %d -> total valid SKUs: %d", page, len(records))
            page += 1
            time.sleep(0.3)
        except Exception:
            break
    return records


def discover_product_urls(sess: requests.Session, max_pages: int = 4) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()
    for term in SEARCH_TERMS:
        for page in range(1, max_pages + 1):
            for pattern in (
                f"{BASE_URL}/search?q={quote_plus(term)}&page={page}",
                f"{BASE_URL}/catalogsearch/result/index/?p={page}&q={quote_plus(term)}",
            ):
                try:
                    r = sess.get(pattern, timeout=20)
                    if r.status_code != 200:
                        continue
                    soup = BeautifulSoup(r.text, "html.parser")
                    added = 0
                    for a in soup.find_all("a", href=True):
                        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
                        if BASE_URL in href and any(seg in href.lower() for seg in ("/products/", "/product/", "/item/", "/p/")):
                            if href not in seen:
                                seen.add(href)
                                urls.append(href)
                                added += 1
                    if added > 0:
                        logger.info("Clearbrand term '%s' p.%d -> +%d URLs (total=%d)", term, page, added, len(urls))
                        break
                except Exception:
                    continue
            time.sleep(0.4)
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
        brand_m = re.search(r"(?:Brand|Manufacturer|Vendor)\s*:?\s*([A-Za-z0-9&\-\s]{2,35})", full_text)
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

        item_code = url.rstrip("/").split("/")[-1].upper()
        mpn_m = re.search(r"(?:Mfr\s*#|Part\s*#|SKU|MPN)\s*:?\s*([A-Z0-9\-]{3,28})", full_text, re.I)
        mpn = (mpn_m.group(1) if mpn_m else item_code).strip().upper()
        upc_m = re.search(r"(?:UPC|GTIN|Barcode)\s*:?\s*(\d{11,14})", full_text, re.I)
        upc = upc_m.group(1).zfill(14) if upc_m else ""
        case_qty = parse_pack_qty(title + " " + full_text[:1500])
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        return {
            "vendor": "Clearbrand",
            "brand": brand,
            "sku": item_code,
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
        logger.warning("No Clearbrand rows scraped; skipping file overwrite.")
        return
    df = pd.DataFrame(rows).drop_duplicates(subset=["sku", "title"])
    raw_out = INCOMING_DIR / "Clearbrand_Catalog.csv"
    idx_out = INDEXED_DIR / "Clearbrand_Catalog.csv"
    norm_csv = INDEXED_DIR / "clearbrand_normalized.csv"
    norm_pq = INDEXED_DIR / "clearbrand_normalized.parquet"

    df.to_csv(raw_out, index=False)
    df.to_csv(idx_out, index=False)
    df.to_csv(norm_csv, index=False)
    try:
        df.to_parquet(norm_pq, index=False)
    except Exception:
        pass
    logger.info("Saved %d Clearbrand SKUs to %s and %s", len(df), idx_out, norm_csv)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-items", type=int, default=3000)
    parser.add_argument("--max-pages", type=int, default=4)
    args = parser.parse_args()

    blocked = load_blocked_brands()
    sess = requests.Session()
    sess.headers.update(HEADERS)
    sess = login_clearbrand_session(sess)

    records = try_shopify_products_json(sess, max_items=args.max_items, blocked=blocked)
    if not records:
        urls = discover_product_urls(sess, max_pages=args.max_pages)[: args.max_items]
        logger.info("Discovered %d Clearbrand product URLs.", len(urls))
        for idx, url in enumerate(urls, 1):
            rec = scrape_product_page(sess, url, blocked)
            if rec:
                records.append(rec)
            if idx % 50 == 0:
                logger.info("Processed %d/%d Clearbrand pages | Valid SKUs: %d", idx, len(urls), len(records))
            time.sleep(0.35)

    save_catalog(records)


if __name__ == "__main__":
    main()
