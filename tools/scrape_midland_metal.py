#!/usr/bin/env python3
"""
tools/scrape_midland_metal.py (v3.1 — HTTP/1.1 Chromium + Live JSON Interception + DOM Harvester)
-------------------------------------------------------------------------------------------------
Authenticates to Midland Industries (`midlandindustries.com`) inside headless Chromium
(`--disable-http2`), intercepts live XHR product/catalog JSON payloads (`page.on("response", ...)`),
crawls brass/stainless pipe fittings, valves, nipples, and hose barbs, filters out `ip_blocklist.json`
brands, and writes `Midland_Metal_Catalog.csv` + `midland_normalized.csv/.parquet` to `indexed/`.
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

SEARCH_TERMS = [
    "brass ball valve",
    "brass pipe fitting",
    "stainless nipple",
    "hose barb",
    "compression fitting",
    "flare fitting",
    "check valve",
    "needle valve",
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
        return float(text) if float(text) > 0 else 0.0
    if isinstance(text, dict):
        for k in ("customerPrice", "yourPrice", "unitPrice", "listPrice", "price", "value", "amount"):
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


def extract_upc(text: str) -> str:
    m = re.search(r"(?:UPC|GTIN|Barcode)\s*:?\s*(\d{11,14})", str(text or ""), re.I)
    return m.group(1).zfill(14) if m else ""


def extract_mpn(text: str, fallback: str = "") -> str:
    m = re.search(r"(?:Part\s*#|Item\s*#|Model\s*#|MPN|SKU)\s*:?\s*([A-Z0-9\-]{3,24})", str(text or ""), re.I)
    return (m.group(1) if m else fallback).strip().upper()


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:box\s*of|pack\s*of|pk\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|box|cs)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
            return val
    return 1


def extract_records_from_json_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    """Extracts Midland Metal SKU objects from intercepted XHR catalog/pricing JSON responses."""
    found: List[Dict[str, Any]] = []

    def _walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                _walk(item)
            return
        if not isinstance(node, dict):
            return

        sku_raw = (
            node.get("partNumber")
            or node.get("sku")
            or node.get("itemNumber")
            or node.get("mpn")
            or node.get("id")
        )
        title_raw = (
            node.get("description")
            or node.get("shortDescription")
            or node.get("title")
            or node.get("name")
        )
        price_raw = (
            node.get("customerPrice")
            or node.get("yourPrice")
            or node.get("unitPrice")
            or node.get("listPrice")
            or node.get("price")
            or node.get("pricing")
        )

        if sku_raw and title_raw and price_raw is not None:
            mpn = str(sku_raw).strip().upper()
            title = re.sub(r"\s+", " ", str(title_raw)).strip()
            brand = str(node.get("brand") or node.get("manufacturer") or "Midland Metal").strip()
            price = parse_price(price_raw)

            if len(mpn) >= 3 and len(title) >= 5 and price > 0 and not is_blocked(brand, title, blocked):
                barcode = re.sub(r"\D", "", str(node.get("upc") or node.get("gtin") or ""))
                upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                pkg_raw = node.get("boxQuantity") or node.get("packageQuantity") or node.get("pkgQty")
                try:
                    case_qty = int(float(pkg_raw)) if pkg_raw else parse_pack_qty(title)
                except (TypeError, ValueError):
                    case_qty = parse_pack_qty(title)
                case_qty = max(1, case_qty)
                unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

                pdp_slug = str(node.get("url") or node.get("pdpUrl") or f"/product/{mpn}").strip()
                direct_url = pdp_slug if pdp_slug.startswith("http") else urljoin(BASE_URL, pdp_slug)

                found.append(
                    {
                        "vendor": "Midland Metal",
                        "brand": brand,
                        "sku": mpn,
                        "mpn": mpn,
                        "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
                        "upc": upc,
                        "gtin14": upc,
                        "title": title,
                        "unit_cost": unit_cost,
                        "pack_price": round(price, 4),
                        "case_qty": case_qty,
                        "direct_url": direct_url,
                    }
                )

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v)

    _walk(payload)
    return found


def harvest_rendered_cards(html: str, blocked: Set[str]) -> tuple[List[Dict[str, Any]], List[str]]:
    soup = BeautifulSoup(html, "html.parser")
    cards_found: List[Dict[str, Any]] = []
    pdp_urls: List[str] = []

    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if BASE_URL in href and any(seg in href.lower() for seg in ("/product/", "/item/", "/p/")) and href not in pdp_urls:
            pdp_urls.append(href)

    for card in soup.select("[class*='product'], [class*='item'], [data-testid*='product'], article, tr, li"):
        link = card.find("a", href=True)
        if not link:
            continue
        href = urljoin(BASE_URL, link["href"].split("?")[0].split("#")[0])
        if not any(seg in href.lower() for seg in ("/product/", "/item/", "/p/")):
            continue
        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        price = parse_price(card_text)
        if price <= 0 or len(card_text) < 10 or len(card_text) > 700:
            continue

        title_el = card.find(["h2", "h3", "h4"]) or link
        title = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True))
        if len(title) < 4:
            continue

        brand = "Midland Metal"
        b_match = re.search(r"Brand\s*:?\s*([A-Za-z0-9&\-\s]{2,30})", card_text, re.I)
        if b_match:
            brand = b_match.group(1).strip()
        if is_blocked(brand, title, blocked):
            continue

        slug_part = href.rstrip("/").split("/")[-1].upper()
        mpn = extract_mpn(card_text, fallback=re.sub(r"[^A-Z0-9\-]", "", slug_part)[:20])
        upc = extract_upc(card_text)
        case_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        cards_found.append(
            {
                "vendor": "Midland Metal",
                "brand": brand,
                "sku": mpn,
                "mpn": mpn,
                "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
                "upc": upc,
                "gtin14": upc,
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
        "sku": mpn,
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
    logger.info("Saved %d Midland Metal SKUs to %s and %s", len(df), idx_out, norm_pq)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-items", type=int, default=3000)
    parser.add_argument("--max-pages", type=int, default=8)
    args = parser.parse_args()

    blocked = load_blocked_brands()
    records_by_key: Dict[str, Dict[str, Any]] = {}
    discovered_pdps: Set[str] = set()

    def _add_records(items: List[Dict[str, Any]]) -> int:
        added = 0
        for rec in items:
            if len(records_by_key) >= args.max_items:
                break
            k = f"{rec['mpn']}::{rec['title'][:60]}"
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
        browser = p.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-http2",
                "--disable-blink-features=AutomationControlled",
            ],
        )
        ctx = browser.new_context(
            user_agent=USER_AGENT,
            viewport={"width": 1366, "height": 900},
            ignore_https_errors=True,
        )
        page = ctx.new_page()

        def _on_response(resp) -> None:
            try:
                ct = (resp.headers.get("content-type") or "").lower()
                if "json" not in ct or resp.status >= 400:
                    return
                url_l = resp.url.lower()
                if not any(k in url_l for k in ("product", "search", "catalog", "item", "price", "graphql", "query")):
                    return
                extracted = extract_records_from_json_payload(resp.json(), blocked)
                if extracted:
                    added = _add_records(extracted)
                    if added > 0:
                        logger.info("Intercepted +%d Midland Metal SKUs from JSON (%s) | total=%d", added, resp.url[:75], len(records_by_key))
            except Exception:
                pass

        page.on("response", _on_response)

        # 1) Authenticate inside Chromium
        if DIST_USER and DIST_PASS:
            try:
                page.goto(f"{BASE_URL}/login", timeout=30000, wait_until="domcontentloaded")
                page.wait_for_timeout(1500)
                email_loc = page.locator("input[type='email']:visible, input[name*='user' i]:visible, input[name*='email' i]:visible").first
                pass_loc = page.locator("input[type='password']:visible").first
                if email_loc.count() > 0 and pass_loc.count() > 0:
                    email_loc.fill(DIST_USER, timeout=12000)
                    pass_loc.fill(DIST_PASS, timeout=12000)
                    page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=12000)
                    page.wait_for_timeout(4500)
                    logger.info("Authenticated Midland Industries Chromium session for %s", DIST_USER)
            except Exception as exc:
                logger.warning("Midland Industries Chromium login fallback: %s", exc)

        # 2) Crawl category pages inside Chromium
        for path in CATEGORY_PATHS:
            if len(records_by_key) >= args.max_items:
                break
            for pg_num in range(1, args.max_pages + 1):
                if len(records_by_key) >= args.max_items:
                    break
                target = f"{BASE_URL}{path}?page={pg_num}"
                try:
                    resp = page.goto(target, timeout=25000, wait_until="domcontentloaded")
                    if not resp or resp.status >= 400:
                        break
                    page.wait_for_timeout(1800)
                    cards, pdps = harvest_rendered_cards(page.content(), blocked)
                    discovered_pdps.update(pdps)
                    added = _add_records(cards)
                    if added > 0 or pdps:
                        logger.info(
                            "Midland Category %s p.%d -> +%d card SKUs, %d PDPs (total=%d)",
                            path,
                            pg_num,
                            added,
                            len(pdps),
                            len(records_by_key),
                        )
                    if not cards and not pdps and added == 0:
                        break
                except Exception:
                    break

        # 3) Drive on-page search bar for MPN/valve queries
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
                    search_box.click(timeout=6000)
                    search_box.fill(term, timeout=6000)
                    page.keyboard.press("Enter")
                else:
                    page.goto(f"{BASE_URL}/search?q={quote_plus(term)}", timeout=25000, wait_until="domcontentloaded")

                page.wait_for_timeout(2500)
                cards, pdps = harvest_rendered_cards(page.content(), blocked)
                discovered_pdps.update(pdps)
                _add_records(cards)
            except Exception:
                continue

        # 4) Visit discovered PDPs inside Chromium if listing cards lacked pricing
        if len(records_by_key) < 50 and discovered_pdps:
            logger.info("Visiting %d discovered Midland Metal PDPs inside Chromium...", min(len(discovered_pdps), args.max_items))
            for idx, pdp_url in enumerate(sorted(discovered_pdps)[: args.max_items], 1):
                if len(records_by_key) >= args.max_items:
                    break
                try:
                    resp = page.goto(pdp_url, timeout=20000, wait_until="domcontentloaded")
                    if resp and resp.status == 200:
                        page.wait_for_timeout(900)
                        rec = parse_pdp_html(page.content(), pdp_url, blocked)
                        if rec:
                            _add_records([rec])
                    if idx % 25 == 0:
                        logger.info("Visited %d/%d Midland PDPs | Valid SKUs: %d", idx, len(discovered_pdps), len(records_by_key))
                except Exception:
                    continue

        browser.close()

    save_catalog(list(records_by_key.values()))


if __name__ == "__main__":
    main()
