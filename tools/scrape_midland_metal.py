#!/usr/bin/env python3
"""
tools/scrape_midland_metal.py (v3.0 — Midland Industries B2B Catalog Scraper)
--------------------------------------------------------------------------
Harvests open-brand brass/stainless pipe fittings, valves, nipples, and hose barbs
from midlandindustries.com using DISTRIBUTOR_USER / DISTRIBUTOR_PASS, saves
Midland_Metal_Catalog.csv + midland_normalized.csv/.parquet to
data/catalogs/wholesale_catalogs/indexed/, and filters out all blocked brands.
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
from urllib.parse import urljoin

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
    format="%(asctime)s [%(levelname)s] MidlandMetalScraper: %(message)s",
)
logger = logging.getLogger("MidlandMetalScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.midlandindustries.com"
DIST_USER = (os.getenv("MIDLAND_USER") or os.getenv("DISTRIBUTOR_USER") or "wholesale.bizbridge@gmail.com").strip()
DIST_PASS = (os.getenv("MIDLAND_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

CATEGORY_PATHS = [
    "/products/brass-fittings",
    "/products/stainless-steel-fittings",
    "/products/valves",
    "/products/pipe-nipples",
    "/products/hose-barbs",
    "/products/push-to-connect",
    "/products/compression-fittings",
    "/products/flare-fittings",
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


def login_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update(HEADERS)
    if not DIST_USER or not DIST_PASS:
        logger.warning("Missing DISTRIBUTOR_USER/PASS; running unauthenticated catalog scrape.")
        return sess

    try:
        r = sess.get(f"{BASE_URL}/login", timeout=20)
        soup = BeautifulSoup(r.text, "html.parser")
        form = soup.find("form", action=re.compile(r"login|signin|account", re.I)) or soup.find("form")
        payload: Dict[str, str] = {}
        action_url = f"{BASE_URL}/login"
        if form:
            if form.get("action"):
                action_url = urljoin(BASE_URL, form["action"])
            for inp in form.find_all("input"):
                name = inp.get("name")
                if not name:
                    continue
                itype = (inp.get("type") or "").lower()
                if itype == "password":
                    payload[name] = DIST_PASS
                elif any(k in name.lower() for k in ("user", "email", "login")):
                    payload[name] = DIST_USER
                else:
                    payload[name] = inp.get("value") or ""
        if payload:
            sess.post(action_url, data=payload, timeout=20)
            logger.info("Submitted Midland Industries B2B login for %s", DIST_USER)
    except Exception as exc:
        logger.warning("Midland HTTP login fallback notice: %s", exc)
    return sess


def parse_price(text: str) -> float:
    m = re.search(r"\$\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def extract_upc(text: str) -> str:
    m = re.search(r"(?:UPC|GTIN|Barcode)\s*:?\s*(\d{11,14})", str(text or ""), re.I)
    return m.group(1).zfill(14) if m else ""


def extract_mpn(text: str, fallback: str = "") -> str:
    m = re.search(r"(?:Part\s*#|Item\s*#|Model\s*#|MPN|SKU)\s*:?\s*([A-Z0-9\-]{3,24})", str(text or ""), re.I)
    return (m.group(1) if m else fallback).strip().upper()


def parse_pack_qty(text: str) -> int:
    m = re.search(r"(?:box\s*of|pack\s*of|pk\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|box)\b", str(text or ""), re.I)
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
            return val
    return 1


def discover_product_urls(sess: requests.Session, max_pages: int = 8) -> List[str]:
    urls: List[str] = []
    seen: Set[str] = set()
    for path in CATEGORY_PATHS:
        for page in range(1, max_pages + 1):
            target = f"{BASE_URL}{path}?page={page}"
            try:
                r = sess.get(target, timeout=20)
                if r.status_code != 200:
                    break
                soup = BeautifulSoup(r.text, "html.parser")
                found_on_page = 0
                for a in soup.find_all("a", href=True):
                    href = urljoin(BASE_URL, a["href"].split("#")[0])
                    if BASE_URL in href and any(seg in href.lower() for seg in ("/product/", "/item/", "/p/")):
                        if href not in seen:
                            seen.add(href)
                            urls.append(href)
                            found_on_page += 1
                logger.info("Category %s p.%d -> +%d URLs (total=%d)", path, page, found_on_page, len(urls))
                if found_on_page == 0:
                    break
                time.sleep(0.4)
            except Exception:
                break
    return urls


def scrape_product_page(sess: requests.Session, url: str, blocked: Set[str]) -> Optional[Dict[str, Any]]:
    try:
        r = sess.get(url, timeout=18)
        if r.status_code != 200:
            return None
        soup = BeautifulSoup(r.text, "html.parser")
        h1 = soup.find("h1")
        title = re.sub(r"\s+", " ", h1.get_text(" ", strip=True)) if h1 else ""
        if not title:
            return None

        full_text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
        brand = "Midland Metal"
        b_match = re.search(r"Brand\s*:?\s*([A-Za-z0-9&\-\s]{2,30})", full_text)
        if b_match:
            brand = b_match.group(1).strip()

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

        slug_part = url.rstrip("/").split("/")[-1].upper()
        mpn = extract_mpn(full_text, fallback=re.sub(r"[^A-Z0-9\-]", "", slug_part)[:20])
        upc = extract_upc(full_text)
        case_qty = parse_pack_qty(title + " " + full_text[:1200])
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        return {
            "vendor": "Midland Metal",
            "brand": brand,
            "mpn": mpn,
            "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
            "upc": upc,
            "gtin14": upc.zfill(14) if upc else "",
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
        logger.warning("No Midland Metal rows scraped; skipping file overwrite.")
        return
    df = pd.DataFrame(rows).drop_duplicates(subset=["mpn", "title"])
    raw_out = INCOMING_DIR / "Midland_Metal_Catalog.csv"
    idx_out = INDEXED_DIR / "Midland_Metal_Catalog.csv"
    norm_csv = INDEXED_DIR / "midland_normalized.csv"
    norm_pq = INDEXED_DIR / "midland_normalized.parquet"

    df.to_csv(raw_out, index=False)
    df.to_csv(idx_out, index=False)
    df.to_csv(norm_csv, index=False)
    try:
        df.to_parquet(norm_pq, index=False)
    except Exception:
        pass
    logger.info("Saved %d Midland Metal SKUs to %s and %s", len(df), idx_out, norm_csv)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-items", type=int, default=3000)
    parser.add_argument("--max-pages", type=int, default=8)
    args = parser.parse_args()

    blocked = load_blocked_brands()
    sess = login_session()
    urls = discover_product_urls(sess, max_pages=args.max_pages)[: args.max_items]
    logger.info("Discovered %d Midland Metal product URLs.", len(urls))

    records: List[Dict[str, Any]] = []
    for idx, url in enumerate(urls, 1):
        rec = scrape_product_page(sess, url, blocked)
        if rec:
            records.append(rec)
        if idx % 50 == 0:
            logger.info("Processed %d/%d Midland pages | Valid SKUs: %d", idx, len(urls), len(records))
        time.sleep(0.25)

    save_catalog(records)


if __name__ == "__main__":
    main()
