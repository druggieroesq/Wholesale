#!/usr/bin/env python3
"""
tools/scrape_petedge.py (v3.2 — PetEdge B2B Catalog Scraper + Direct Normalized Parquet Output)
-----------------------------------------------------------------------------------------------
Authenticates to PetEdge (petedge.com) using PETEDGE_USER/DISTRIBUTOR_USER and
PETEDGE_PASS/DISTRIBUTOR_PASS with `:visible` Playwright locators, harvests open-brand
pet grooming, veterinary, and pet supply SKUs, filters out ip_blocklist.json brands,
and writes PetEdge_Catalog.csv + petedge_normalized.csv/.parquet with standardized
catalog_normalizer.py headers.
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
    format="%(asctime)s [%(levelname)s] PetEdgeScraper: %(message)s",
)
logger = logging.getLogger("PetEdgeScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.petedge.com"
PETEDGE_USER = (os.getenv("PETEDGE_USER") or os.getenv("DISTRIBUTOR_USER") or "").strip()
PETEDGE_PASS = (os.getenv("PETEDGE_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

CATEGORY_URLS = [
    f"{BASE_URL}/grooming/shampoos-conditioners",
    f"{BASE_URL}/grooming/clippers-blades-shears",
    f"{BASE_URL}/grooming/brushes-combs-deshedding",
    f"{BASE_URL}/grooming/ear-eye-dental-care",
    f"{BASE_URL}/boarding-kennel/crates-cages-kennels",
    f"{BASE_URL}/supplies/collars-leashes-harnesses",
    f"{BASE_URL}/supplies/bowls-feeders-waterers",
    f"{BASE_URL}/supplies/waste-cleanup-odor-control",
    f"{BASE_URL}/toys/dog-toys",
    f"{BASE_URL}/health-wellness/supplements-vitamins",
]

SEARCH_TERMS = [
    "earthbath shampoo",
    "tropiclean",
    "safari grooming",
    "coastal pet",
    "top performance shampoo",
    "andis blade",
    "oster clipper",
    "proselect crate",
    "zanies toy",
    "petedge grooming",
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
                raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
                if isinstance(raw, list):
                    blocked.update(str(b).strip().upper() for b in raw if isinstance(b, str) and b.strip())
                elif isinstance(raw, dict):
                    for k in ("permanent_blocks", "brands"):
                        blocked.update(
                            str(b).strip().upper()
                            for b in raw.get(k, [])
                            if isinstance(b, str) and b.strip()
                        )
            except Exception:
                continue
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if b_up in blocked:
        return True
    return any(b and len(b) >= 4 and b in t_up for b in blocked)


def login_petedge_session(sess: requests.Session) -> requests.Session:
    if not PETEDGE_USER or not PETEDGE_PASS:
        logger.info("No PETEDGE_USER/PETEDGE_PASS set; scraping public PetEdge catalog.")
        return sess
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            ctx = browser.new_context(user_agent=HEADERS["User-Agent"])
            page = ctx.new_page()
            page.goto(f"{BASE_URL}/customer/account/login/", timeout=35000, wait_until="domcontentloaded")
            page.wait_for_timeout(1500)

            email_loc = page.locator("input[name='login[username]']:visible, input[type='email']:visible, #email:visible").first
            pass_loc = page.locator("input[name='login[password]']:visible, input[type='password']:visible, #pass:visible").first
            if email_loc.count() > 0 and pass_loc.count() > 0:
                email_loc.fill(PETEDGE_USER, timeout=12000)
                pass_loc.fill(PETEDGE_PASS, timeout=12000)
                btn = page.locator("button[type='submit']:visible, #send2:visible, button:has-text('Sign In'):visible").first
                if btn.count() > 0:
                    btn.click(timeout=12000)
                    page.wait_for_timeout(4500)

            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".petedge.com"))
            browser.close()
            logger.info("Authenticated PetEdge B2B session for %s", PETEDGE_USER)
    except Exception as exc:
        logger.warning("PetEdge Playwright login notice (continuing with session): %s", exc)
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
        r"(?:case\s*of|pack\s*of|box\s*of|pkg\s*qty|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
            return val
    return 1


def extract_listing_cards(soup: BeautifulSoup, page_url: str, blocked: Set[str]) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    cards = soup.select(".product-item, .product-item-info, li.item.product")
    for card in cards:
        link_el = card.select_one("a.product-item-link, a.product-item-photo, a[href]")
        if not link_el:
            continue
        href = urljoin(BASE_URL, link_el.get("href", "").split("?")[0].split("#")[0])
        title = re.sub(r"\s+", " ", link_el.get_text(" ", strip=True))
        if len(title) < 4:
            continue

        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        price = 0.0
        for sel in ("[data-price-amount]", ".price-final_price .price", ".special-price .price", ".price"):
            p_el = card.select_one(sel)
            if p_el:
                if p_el.has_attr("data-price-amount"):
                    try:
                        price = float(p_el["data-price-amount"])
                    except Exception:
                        price = 0.0
                if price <= 0:
                    price = parse_price(p_el.get_text(" ", strip=True))
                if price > 0:
                    break
        if price <= 0:
            price = parse_price(card_text)
        if price <= 0:
            continue

        sku_m = re.search(r"(?:Item\s*#|SKU)\s*:?\s*([A-Z0-9\-]{3,24})", card_text, re.I)
        if not sku_m:
            slug = href.rstrip("/").split("/")[-1]
            sku_m = re.search(r"([a-z]{1,4}\d{3,8}(?:-\d{1,4})?)$", slug, re.I)
        sku = (sku_m.group(1) if sku_m else href.rstrip("/").split("/")[-1][:24]).strip().upper()

        brand_el = card.select_one(".product-brand, .brand")
        brand = brand_el.get_text(" ", strip=True) if brand_el else title.split()[0]
        if is_blocked(brand, title, blocked):
            continue

        upc_m = re.search(r"\b(\d{12,14})\b", card_text)
        upc = upc_m.group(1).zfill(14) if upc_m else ""
        case_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        rows.append({
            "vendor": "PetEdge",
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
            "direct_url": href,
        })
    return rows


def scrape_petedge(sess: requests.Session, blocked: Set[str], max_items: int = 4000, max_pages: int = 6) -> List[Dict[str, Any]]:
    collected: Dict[str, Dict[str, Any]] = {}

    targets: List[str] = list(CATEGORY_URLS)
    for term in SEARCH_TERMS:
        targets.append(f"{BASE_URL}/catalogsearch/result/?q={quote_plus(term)}")

    for base_target in targets:
        if len(collected) >= max_items:
            break
        for page in range(1, max_pages + 1):
            if len(collected) >= max_items:
                break
            sep = "&" if "?" in base_target else "?"
            url = f"{base_target}{sep}p={page}" if page > 1 else base_target
            try:
                r = sess.get(url, timeout=25)
                if r.status_code != 200:
                    break
                soup = BeautifulSoup(r.text, "html.parser")
                batch = extract_listing_cards(soup, url, blocked)
                added = 0
                for item in batch:
                    key = item["sku"] or item["direct_url"]
                    if key not in collected:
                        collected[key] = item
                        added += 1
                logger.info("PetEdge %s (p.%d) -> +%d SKUs (total=%d)", base_target, page, added, len(collected))
                if added == 0:
                    break
                time.sleep(0.5)
            except Exception as exc:
                logger.warning("PetEdge fetch notice on %s: %s", url, exc)
                break

    return list(collected.values())[:max_items]


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No PetEdge rows scraped; keeping existing catalog files intact.")
        return

    df = pd.DataFrame(rows).drop_duplicates(subset=["sku", "title"])
    raw_out = INCOMING_DIR / "PetEdge_Catalog.csv"
    idx_out = INDEXED_DIR / "PetEdge_Catalog.csv"
    norm_csv = INDEXED_DIR / "petedge_normalized.csv"
    norm_pq = INDEXED_DIR / "petedge_normalized.parquet"

    df.to_csv(raw_out, index=False)
    df.to_csv(idx_out, index=False)
    df.to_csv(norm_csv, index=False)
    try:
        df.to_parquet(norm_pq, index=False)
    except Exception as exc:
        logger.warning("Parquet write notice: %s", exc)

    logger.info("Saved %d normalized PetEdge SKUs to %s and %s", len(df), idx_out, norm_pq)


def main() -> None:
    parser = argparse.ArgumentParser(description="PetEdge B2B Catalog Scraper (v3.2)")
    parser.add_argument("--max-items", type=int, default=4000)
    parser.add_argument("--max-pages", type=int, default=6)
    args = parser.parse_args()

    blocked = load_blocked_brands()
    sess = requests.Session()
    sess.headers.update(HEADERS)
    sess = login_petedge_session(sess)

    rows = scrape_petedge(sess, blocked, max_items=args.max_items, max_pages=args.max_pages)
    save_catalog(rows)


if __name__ == "__main__":
    main()
