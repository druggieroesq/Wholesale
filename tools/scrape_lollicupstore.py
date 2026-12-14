#!/usr/bin/env python3
"""
tools/scrape_lollicupstore.py (v3.0 — LollicupStore B2B Catalog Scraper)
----------------------------------------------------------------------
Authenticates to lollicupstore.com using DISTRIBUTOR_USER / DISTRIBUTOR_PASS
(or LOLLICUP_USER / LOLLICUP_PASS), harvests open-brand Karat, Tea Zone, and
foodservice/janitorial SKUs via Shopify /products.json + HTML fallback, filters
out all blocked brands from ip_blocklist.json, and writes
LollicupStore_Catalog.csv + lollicupstore_normalized.csv/.parquet to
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
    format="%(asctime)s [%(levelname)s] LollicupStoreScraper: %(message)s",
)
logger = logging.getLogger("LollicupStoreScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = (os.getenv("LOLLICUP_URL") or "https://lollicupstore.com").rstrip("/")
DIST_USER = (os.getenv("LOLLICUP_USER") or os.getenv("DISTRIBUTOR_USER") or "wholesale.bizbridge@gmail.com").strip()
DIST_PASS = (os.getenv("LOLLICUP_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

SEARCH_TERMS = [
    "karat cups",
    "tea zone syrup",
    "popping pearls",
    "tapioca pearls",
    "nitrile gloves",
    "paper towels",
    "to go containers",
    "straws",
    "deli containers",
    "napkins",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json,text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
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


def login_lollicup_session(sess: requests.Session) -> requests.Session:
    if not DIST_USER or not DIST_PASS:
        return sess
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            ctx = browser.new_context(user_agent=HEADERS["User-Agent"])
            page = ctx.new_page()
            page.goto(f"{BASE_URL}/account/login", timeout=30000, wait_until="domcontentloaded")
            email_loc = page.locator("input[type='email']:visible, input[name='customer[email]']:visible").first
            pass_loc = page.locator("input[type='password']:visible, input[name='customer[password]']:visible").first
            if email_loc.count() > 0 and pass_loc.count() > 0:
                email_loc.fill(DIST_USER, timeout=12000)
                pass_loc.fill(DIST_PASS, timeout=12000)
                page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=12000)
                page.wait_for_timeout(4500)
            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".lollicupstore.com"))
            browser.close()
            logger.info("Authenticated LollicupStore B2B session for %s on %s", DIST_USER, BASE_URL)
    except Exception as exc:
        logger.warning("LollicupStore Playwright login fallback (using public B2B catalog): %s", exc)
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
        r"(?:case\s*of|pack\s*of|pk\s*of|box\s*of|cs\s*of|bag\s*of|jar\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:cs|case|pk|pack|bx|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 5000:
            return val
    return 1


def scrape_shopify_products_json(sess: requests.Session, max_items: int, blocked: Set[str]) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    page = 1
    while len(records) < max_items and page <= 60:
        try:
            r = sess.get(f"{BASE_URL}/products.json?limit=250&page={page}", timeout=22)
            if r.status_code != 200 or "application/json" not in (r.headers.get("Content-Type") or ""):
                break
            products = r.json().get("products") or []
            if not products:
                break
            for prod in products:
                brand = str(prod.get("vendor") or "Karat").strip()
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
                            "vendor": "LollicupStore",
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
            logger.info("LollicupStore JSON page %d -> total valid SKUs: %d", page, len(records))
            page += 1
            time.sleep(0.3)
        except Exception as exc:
            logger.warning("LollicupStore JSON pagination ended on page %d: %s", page, exc)
            break
    return records


def scrape_html_fallback(sess: requests.Session, max_items: int, max_pages: int, blocked: Set[str]) -> List[Dict[str, Any]]:
    urls: List[str] = []
    seen: Set[str] = set()
    for term in SEARCH_TERMS:
        for page in range(1, max_pages + 1):
            try:
                r = sess.get(f"{BASE_URL}/search?q={quote_plus(term)}&page={page}", timeout=20)
                if r.status_code != 200:
                    break
                soup = BeautifulSoup(r.text, "html.parser")
                added = 0
                for a in soup.find_all("a", href=True):
                    href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
                    if BASE_URL in href and "/products/" in href.lower() and href not in seen:
                        seen.add(href)
                        urls.append(href)
                        added += 1
                if added == 0:
                    break
                time.sleep(0.35)
            except Exception:
                break

    records: List[Dict[str, Any]] = []
    for url in urls[:max_items]:
        try:
            r = sess.get(url, timeout=18)
            if r.status_code != 200:
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            h1 = soup.find("h1")
            title = re.sub(r"\s+", " ", h1.get_text(" ", strip=True)) if h1 else ""
            if not title:
                continue
            full_text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
            brand = "Tea Zone" if "tea zone" in title.lower() else "Karat"
            if is_blocked(brand, title, blocked):
                continue
            price = parse_price(full_text)
            if price <= 0:
                continue
            item_code = url.rstrip("/").split("/")[-1].upper()
            upc_m = re.search(r"(?:UPC|GTIN|Barcode)\s*:?\s*(\d{11,14})", full_text, re.I)
            upc = upc_m.group(1).zfill(14) if upc_m else ""
            case_qty = parse_pack_qty(title)
            unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
            records.append(
                {
                    "vendor": "LollicupStore",
                    "brand": brand,
                    "sku": item_code,
                    "mpn": item_code,
                    "clean_mpn": re.sub(r"[^A-Z0-9]", "", item_code),
                    "upc": upc,
                    "gtin14": upc,
                    "title": title,
                    "unit_cost": unit_cost,
                    "pack_price": round(price, 4),
                    "case_qty": case_qty,
                    "direct_url": url,
                }
            )
        except Exception:
            continue
    return records


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No LollicupStore rows scraped; skipping file overwrite.")
        return
    df = pd.DataFrame(rows).drop_duplicates(subset=["sku", "title"])
    raw_out = INCOMING_DIR / "LollicupStore_Catalog.csv"
    idx_out = INDEXED_DIR / "LollicupStore_Catalog.csv"
    norm_csv = INDEXED_DIR / "lollicupstore_normalized.csv"
    norm_pq = INDEXED_DIR / "lollicupstore_normalized.parquet"

    df.to_csv(raw_out, index=False)
    df.to_csv(idx_out, index=False)
    df.to_csv(norm_csv, index=False)
    try:
        df.to_parquet(norm_pq, index=False)
    except Exception:
        pass
    logger.info("Saved %d LollicupStore SKUs to %s and %s", len(df), idx_out, norm_csv)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-items", type=int, default=4000)
    parser.add_argument("--max-pages", type=int, default=4)
    args = parser.parse_args()

    blocked = load_blocked_brands()
    sess = requests.Session()
    sess.headers.update(HEADERS)
    sess = login_lollicup_session(sess)

    records = scrape_shopify_products_json(sess, max_items=args.max_items, blocked=blocked)
    if not records:
        records = scrape_html_fallback(sess, max_items=args.max_items, max_pages=args.max_pages, blocked=blocked)

    save_catalog(records)


if __name__ == "__main__":
    main()
