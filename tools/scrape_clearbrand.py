#!/usr/bin/env python3
"""
tools/scrape_clearbrand.py (v3.2 — ClearBrand Distribution Chromium + Live JSON Interception)
---------------------------------------------------------------------------------------------
Authenticates to ClearBrand Distribution's wholesale portal (`https://www.clearbranddistribution.com`)
inside headless Chromium, intercepts live product search / catalog JSON API responses
(`page.on("response", ...)`), drives the on-page search input + `/collections/all`, extracts rendered
B2B product cards and PDP pricing/MPN/UPC/pack-qty, filters out blocked brands from `ip_blocklist.json`,
and writes `Clearbrand_Catalog.csv` + `clearbrand_normalized.csv/.parquet` to `indexed/`.
"""

import argparse
import json
import logging
import os
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote_plus, urljoin

import pandas as pd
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

_raw_cb_url = (os.getenv("CLEARBRAND_URL") or "https://www.clearbranddistribution.com").strip().rstrip("/")
if _raw_cb_url in ("https://www.clearbrand.com", "https://clearbrand.com"):
    _raw_cb_url = "https://www.clearbranddistribution.com"
BASE_URL = _raw_cb_url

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

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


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


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        val = float(text)
        return val / 100.0 if val >= 5000 and float(int(val)) == val else val
    if isinstance(text, dict):
        for k in ("wholesale_price", "b2b_price", "price", "unit_price", "minPrice", "amount", "value"):
            if text.get(k) is not None:
                v = parse_price(text[k])
                if v > 0:
                    return v
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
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


def extract_records_from_json_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    """Recursively extracts product dicts from Shopify, Algolia, GraphQL, or custom B2B JSON payloads."""
    found: List[Dict[str, Any]] = []

    def _walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                _walk(item)
            return
        if not isinstance(node, dict):
            return

        # Case A: Shopify-style product object with variants
        if "title" in node and isinstance(node.get("variants"), list) and node["variants"]:
            brand = str(node.get("vendor") or node.get("brand") or "Clearbrand").strip()
            base_title = str(node.get("title") or "").strip()
            handle = str(node.get("handle") or "").strip()
            if base_title and not is_blocked(brand, base_title, blocked):
                for var in node["variants"]:
                    if not isinstance(var, dict):
                        continue
                    v_title = str(var.get("title") or "").strip()
                    title = base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                    price = parse_price(var.get("price") or var.get("wholesale_price") or 0)
                    if price <= 0:
                        continue
                    sku = str(var.get("sku") or var.get("id") or handle).strip().upper()
                    barcode = re.sub(r"\D", "", str(var.get("barcode") or var.get("upc") or ""))
                    upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                    case_qty = parse_pack_qty(title)
                    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
                    found.append(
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
            return

        # Case B: Flat product/hit object (Algolia / search API / custom B2B JSON)
        title_val = node.get("title") or node.get("name") or node.get("productTitle") or node.get("product_name")
        price_val = (
            node.get("wholesale_price")
            or node.get("b2b_price")
            or node.get("price")
            or node.get("unit_price")
            or node.get("minPrice")
        )
        if title_val and price_val is not None:
            title = str(title_val).strip()
            brand = str(node.get("vendor") or node.get("brand") or node.get("manufacturer") or title.split()[0]).strip()
            price = parse_price(price_val)
            if len(title) >= 5 and price > 0 and not is_blocked(brand, title, blocked):
                raw_sku = str(
                    node.get("sku") or node.get("mpn") or node.get("partNumber") or node.get("objectID") or node.get("id") or ""
                ).strip().upper()
                if raw_sku:
                    barcode = re.sub(r"\D", "", str(node.get("barcode") or node.get("upc") or node.get("gtin") or ""))
                    upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                    raw_url = str(node.get("url") or node.get("handle") or "").strip()
                    if raw_url and not raw_url.startswith("http"):
                        raw_url = urljoin(BASE_URL, raw_url if raw_url.startswith("/") else f"/products/{raw_url}")
                    case_qty = parse_pack_qty(title)
                    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
                    found.append(
                        {
                            "vendor": "Clearbrand",
                            "brand": brand,
                            "sku": raw_sku,
                            "mpn": raw_sku,
                            "clean_mpn": re.sub(r"[^A-Z0-9]", "", raw_sku),
                            "upc": upc,
                            "gtin14": upc,
                            "title": title,
                            "unit_cost": unit_cost,
                            "pack_price": round(price, 4),
                            "case_qty": case_qty,
                            "direct_url": raw_url or BASE_URL,
                        }
                    )

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v)

    _walk(payload)
    return found


def harvest_rendered_cards(html: str, blocked: Set[str]) -> tuple[List[Dict[str, Any]], List[str]]:
    """Extracts product records directly from rendered search cards AND discovers PDP links."""
    soup = BeautifulSoup(html, "html.parser")
    cards_found: List[Dict[str, Any]] = []
    pdp_urls: List[str] = []

    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if BASE_URL in href and any(seg in href.lower() for seg in ("/products/", "/product/", "/item/", "/p/", "/catalog/")):
            if href not in pdp_urls:
                pdp_urls.append(href)

    for card in soup.select("[class*='product'], [class*='grid-item'], [class*='card'], li, article"):
        link = card.find("a", href=True)
        if not link:
            continue
        href = urljoin(BASE_URL, link["href"].split("?")[0].split("#")[0])
        if not any(seg in href.lower() for seg in ("/products/", "/product/", "/item/", "/p/", "/catalog/")):
            continue
        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        price = parse_price(card_text)
        if price <= 0 or len(card_text) < 12 or len(card_text) > 650:
            continue
        title_el = card.find(["h2", "h3", "h4"]) or link
        title = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True))
        if len(title) < 5:
            continue
        brand = title.split()[0]
        if is_blocked(brand, title, blocked):
            continue
        sku_m = re.search(r"(?:SKU|MPN|Item\s*#)\s*:?\s*([A-Z0-9\-]{3,28})", card_text, re.I)
        sku = (sku_m.group(1) if sku_m else href.rstrip("/").split("/")[-1]).strip().upper()
        case_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
        cards_found.append(
            {
                "vendor": "Clearbrand",
                "brand": brand,
                "sku": sku,
                "mpn": sku,
                "clean_mpn": re.sub(r"[^A-Z0-9]", "", sku),
                "upc": "",
                "gtin14": "",
                "title": title,
                "unit_cost": unit_cost,
                "pack_price": round(price, 4),
                "case_qty": case_qty,
                "direct_url": href,
            }
        )
    return cards_found, pdp_urls


def parse_pdp_html(html: str, url: str, blocked: Set[str]) -> Optional[Dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")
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
    records_by_key: Dict[str, Dict[str, Any]] = {}
    discovered_pdps: Set[str] = set()

    def _add_records(items: List[Dict[str, Any]]) -> int:
        added = 0
        for rec in items:
            if len(records_by_key) >= args.max_items:
                break
            k = f"{rec['sku']}::{rec['title'][:60]}"
            if k not in records_by_key:
                records_by_key[k] = rec
                added += 1
        return added

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.error("Playwright not installed in environment; cannot launch Chromium.")
        return

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
        ctx = browser.new_context(user_agent=USER_AGENT, viewport={"width": 1366, "height": 900})
        page = ctx.new_page()

        def _on_response(resp) -> None:
            try:
                ct = (resp.headers.get("content-type") or "").lower()
                if "json" not in ct or resp.status >= 400:
                    return
                url_l = resp.url.lower()
                if not any(k in url_l for k in ("product", "search", "catalog", "collection", "graphql", "algolia", "suggest")):
                    return
                body = resp.json()
                extracted = extract_records_from_json_payload(body, blocked)
                if extracted:
                    added = _add_records(extracted)
                    if added > 0:
                        logger.info("Intercepted +%d SKUs from Clearbrand JSON (%s) | total=%d", added, resp.url[:75], len(records_by_key))
            except Exception:
                pass

        page.on("response", _on_response)

        # 1) Authenticate inside Chromium on clearbranddistribution.com
        if DIST_USER and DIST_PASS:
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
                            logger.info("Authenticated Clearbrand Chromium session for %s on %s", DIST_USER, BASE_URL)
                            break
                except Exception:
                    continue

        # 2) Probe /products.json directly inside the authenticated Chromium context
        for pg_num in range(1, 15):
            if len(records_by_key) >= args.max_items:
                break
            try:
                resp = page.goto(f"{BASE_URL}/products.json?limit=250&page={pg_num}", timeout=20000, wait_until="domcontentloaded")
                if not resp or resp.status != 200 or "json" not in (resp.headers.get("content-type") or "").lower():
                    break
                page.wait_for_timeout(600)
                if len(records_by_key) == 0:
                    break
            except Exception:
                break

        # 3) Crawl /collections/all and drive on-page search input
        for coll_pg in range(1, args.max_pages + 1):
            if len(records_by_key) >= args.max_items:
                break
            try:
                resp = page.goto(f"{BASE_URL}/collections/all?page={coll_pg}", timeout=25000, wait_until="domcontentloaded")
                if not resp or resp.status >= 400:
                    break
                page.wait_for_timeout(1500)
                cards, pdps = harvest_rendered_cards(page.content(), blocked)
                discovered_pdps.update(pdps)
                _add_records(cards)
            except Exception:
                break

        for term in SEARCH_TERMS:
            if len(records_by_key) >= args.max_items:
                break
            try:
                page.goto(BASE_URL, timeout=25000, wait_until="domcontentloaded")
                page.wait_for_timeout(1200)
                search_box = page.locator(
                    "input[type='search']:visible, input[placeholder*='Search' i]:visible, input[aria-label*='Search' i]:visible"
                ).first
                if search_box.count() > 0:
                    search_box.click(timeout=8000)
                    search_box.fill(term, timeout=8000)
                    page.keyboard.press("Enter")
                else:
                    page.goto(f"{BASE_URL}/search?q={quote_plus(term)}", timeout=25000, wait_until="domcontentloaded")

                page.wait_for_timeout(2500)
                cards, pdps = harvest_rendered_cards(page.content(), blocked)
                discovered_pdps.update(pdps)
                added = _add_records(cards)
                if added > 0 or pdps:
                    logger.info(
                        "Clearbrand Chromium '%s' -> +%d card SKUs, %d PDPs (total=%d)",
                        term,
                        added,
                        len(pdps),
                        len(records_by_key),
                    )
            except Exception:
                continue

        # 4) Visit discovered PDPs inside Chromium if cards lacked full pricing/SKU details
        if len(records_by_key) < 50 and discovered_pdps:
            logger.info("Visiting %d discovered Clearbrand PDPs inside Chromium...", min(len(discovered_pdps), args.max_items))
            for idx, pdp_url in enumerate(sorted(discovered_pdps)[: args.max_items], 1):
                if len(records_by_key) >= args.max_items:
                    break
                try:
                    resp = page.goto(pdp_url, timeout=20000, wait_until="domcontentloaded")
                    if resp and resp.status == 200:
                        page.wait_for_timeout(800)
                        rec = parse_pdp_html(page.content(), pdp_url, blocked)
                        if rec:
                            _add_records([rec])
                    if idx % 25 == 0:
                        logger.info("Visited %d/%d Clearbrand PDPs | Valid SKUs: %d", idx, len(discovered_pdps), len(records_by_key))
                except Exception:
                    continue

        browser.close()

    save_catalog(list(records_by_key.values()))


if __name__ == "__main__":
    main()
