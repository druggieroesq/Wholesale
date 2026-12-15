#!/usr/bin/env python3
"""
tools/scrape_motion_industries.py (v3.3 — Headless Chromium + tRPC Search Input + Live JSON Interception)
----------------------------------------------------------------------------------------------------------
Authenticates to Motion Industries (motion.com) inside headless Chromium (`W1028784`), types search
terms directly into the live SPA search bar so Motion's `/api/trpc/products...` endpoints fire,
intercepts all tRPC JSON product payloads (`page.on("response", ...)`), extracts rendered MRO cards
and PDP specs, filters out `ip_blocklist.json` brands, and writes `Motion_Industries_Catalog.csv` +
`motion_industries_normalized.csv/.parquet` to `indexed/`.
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
    format="%(asctime)s [%(levelname)s] MotionScraper: %(message)s",
)
logger = logging.getLogger("MotionScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.motion.com"
MOTION_USER = (os.getenv("MOTION_USER") or "W1028784").strip()
MOTION_PASS = (os.getenv("MOTION_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

SEARCH_TERMS = [
    "timken bearing",
    "skf bearing",
    "gates v-belt",
    "parker hydraulic fitting",
    "baldor motor",
    "loctite adhesive",
    "crc cleaner",
    "3m abrasive",
    "bussmann fuse",
    "square d relay",
    "smc pneumatic",
    "festo valve",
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


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        return float(text) if float(text) > 0 else 0.0
    if isinstance(text, dict):
        for k in ("customerPrice", "netPrice", "unitPrice", "listPrice", "price", "value", "amount"):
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
        r"(?:pkg\s*qty|pack\s*of|box\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 1000:
            return val
    return 1


def extract_records_from_json_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    """Extracts Motion Industries SKU objects from intercepted `/api/trpc/` JSON responses."""
    found: List[Dict[str, Any]] = []

    def _walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                _walk(item)
            return
        if not isinstance(node, dict):
            return

        sku_raw = (
            node.get("itemNumber")
            or node.get("miItemNumber")
            or node.get("sku")
            or node.get("productId")
            or node.get("id")
        )
        mpn_raw = (
            node.get("mfrPartNumber")
            or node.get("manufacturerPartNumber")
            or node.get("partNumber")
            or node.get("mpn")
            or sku_raw
        )
        title_raw = (
            node.get("description")
            or node.get("shortDescription")
            or node.get("productDescription")
            or node.get("title")
            or node.get("name")
        )
        price_raw = (
            node.get("customerPrice")
            or node.get("netPrice")
            or node.get("unitPrice")
            or node.get("listPrice")
            or node.get("pricing")
            or node.get("price")
        )

        if sku_raw and title_raw and price_raw is not None:
            sku = str(sku_raw).strip().upper()
            mpn = str(mpn_raw or sku).strip().upper()
            title = re.sub(r"\s+", " ", str(title_raw)).strip()
            brand = str(
                node.get("manufacturerName")
                or node.get("brandName")
                or node.get("manufacturer")
                or node.get("brand")
                or (title.split()[0] if title else "Motion")
            ).strip()
            price = parse_price(price_raw)

            if len(sku) >= 3 and len(title) >= 5 and price > 0 and not is_blocked(brand, title, blocked):
                barcode = re.sub(r"\D", "", str(node.get("upc") or node.get("gtin") or ""))
                upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                pkg_raw = node.get("packageQuantity") or node.get("pkgQty") or node.get("uomQty")
                try:
                    case_qty = int(float(pkg_raw)) if pkg_raw else parse_pack_qty(title)
                except (TypeError, ValueError):
                    case_qty = parse_pack_qty(title)
                case_qty = max(1, case_qty)
                unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

                pdp_slug = str(node.get("seoUrl") or node.get("url") or f"/products/sku/{sku}").strip()
                direct_url = pdp_slug if pdp_slug.startswith("http") else urljoin(BASE_URL, pdp_slug)

                found.append(
                    {
                        "vendor": "Motion Industries",
                        "brand": brand,
                        "sku": sku,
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
        if "motion.com/products/" in href.lower() and "/search" not in href.lower() and href not in pdp_urls:
            pdp_urls.append(href)

    for card in soup.select("[class*='product'], [class*='search'], [data-testid*='product'], article, li"):
        link = card.find("a", href=True)
        if not link:
            continue
        href = urljoin(BASE_URL, link["href"].split("?")[0].split("#")[0])
        if "motion.com/products/" not in href.lower() or "/search" in href.lower():
            continue
        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        price = parse_price(card_text)
        if price <= 0 or len(card_text) < 12 or len(card_text) > 700:
            continue

        title_el = card.find(["h2", "h3", "h4"]) or link
        title = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True))
        if len(title) < 5:
            continue

        brand_m = re.search(r"(?:Manufacturer|Brand)\s*:?\s*([A-Za-z0-9&\-\s]{2,30})", card_text, re.I)
        brand = brand_m.group(1).strip() if brand_m else title.split()[0]
        if is_blocked(brand, title, blocked):
            continue

        sku = href.rstrip("/").split("/")[-1].upper()
        mpn_m = re.search(r"(?:Mfr\s*Part\s*#|Part\s*#|MPN)\s*:?\s*([A-Z0-9\-]{3,28})", card_text, re.I)
        mpn = (mpn_m.group(1) if mpn_m else sku).strip().upper()
        case_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        cards_found.append(
            {
                "vendor": "Motion Industries",
                "brand": brand,
                "sku": sku,
                "mpn": mpn,
                "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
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
    brand_m = re.search(r"(?:Manufacturer|Brand)\s*:?\s*([A-Za-z0-9&\-\s]{2,35})", full_text)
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
    mpn_m = re.search(r"(?:Mfr\s*Part\s*#|Part\s*#|MPN)\s*:?\s*([A-Z0-9\-]{3,28})", full_text, re.I)
    mpn = (mpn_m.group(1) if mpn_m else item_code).strip().upper()
    upc_m = re.search(r"(?:UPC|GTIN)\s*:?\s*(\d{11,14})", full_text, re.I)
    upc = upc_m.group(1).zfill(14) if upc_m else ""
    case_qty = parse_pack_qty(title + " " + full_text[:1500])
    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

    return {
        "vendor": "Motion Industries",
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
        logger.warning("No Motion Industries rows scraped; keeping existing catalog files intact.")
        return

    df = pd.DataFrame(rows).drop_duplicates(subset=["sku", "title"])
    raw_out = INCOMING_DIR / "Motion_Industries_Catalog.csv"
    idx_out = INDEXED_DIR / "Motion_Industries_Catalog.csv"
    norm_csv = INDEXED_DIR / "motion_industries_normalized.csv"
    norm_pq = INDEXED_DIR / "motion_industries_normalized.parquet"

    df.to_csv(raw_out, index=False)
    df.to_csv(idx_out, index=False)
    df.to_csv(norm_csv, index=False)
    try:
        df.to_parquet(norm_pq, index=False)
    except Exception as exc:
        logger.warning("Parquet write notice: %s", exc)

    logger.info("Saved %d normalized Motion Industries SKUs to %s and %s", len(df), idx_out, norm_pq)


def main() -> None:
    parser = argparse.ArgumentParser(description="Motion Industries B2B Catalog Scraper (v3.3)")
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
                if not any(k in url_l for k in ("trpc", "product", "search", "catalog", "sku", "price", "graphql", "query")):
                    return
                body = resp.json()
                extracted = extract_records_from_json_payload(body, blocked)
                if extracted:
                    added = _add_records(extracted)
                    if added > 0:
                        logger.info("Intercepted +%d SKUs from Motion JSON (%s) | total=%d", added, resp.url[:80], len(records_by_key))
            except Exception:
                pass

        page.on("response", _on_response)

        # 1) Authenticate inside Chromium
        if MOTION_USER and MOTION_PASS:
            try:
                page.goto(f"{BASE_URL}/login", timeout=35000, wait_until="domcontentloaded")
                page.wait_for_timeout(1500)
                user_loc = page.locator(
                    "input[type='text']:visible, input[name*='user' i]:visible, input[id*='user' i]:visible"
                ).first
                pass_loc = page.locator("input[type='password']:visible").first
                if user_loc.count() > 0 and pass_loc.count() > 0:
                    user_loc.fill(MOTION_USER, timeout=12000)
                    pass_loc.fill(MOTION_PASS, timeout=12000)
                    btn = page.locator(
                        "button[type='submit']:visible, button:has-text('Sign In'):visible, button:has-text('Log In'):visible"
                    ).first
                    if btn.count() > 0:
                        btn.click(timeout=12000)
                        page.wait_for_timeout(4500)
                logger.info("Authenticated Motion Industries Chromium session for %s", MOTION_USER)
            except Exception as exc:
                logger.warning("Motion Industries Chromium login fallback (using public B2B catalog): %s", exc)

        # 2) Type directly into Motion's on-page search input to trigger `/api/trpc/products...` queries
        page.goto(BASE_URL, timeout=30000, wait_until="domcontentloaded")
        page.wait_for_timeout(2000)

        for term in SEARCH_TERMS:
            if len(records_by_key) >= args.max_items:
                break
            try:
                search_box = page.locator(
                    "input[type='search']:visible, input[placeholder*='Search' i]:visible, input[aria-label*='Search' i]:visible"
                ).first
                if search_box.count() > 0:
                    search_box.click(timeout=8000)
                    search_box.fill(term, timeout=8000)
                    page.keyboard.press("Enter")
                else:
                    page.goto(f"{BASE_URL}/products?q={quote_plus(term)}", timeout=30000, wait_until="domcontentloaded")

                page.wait_for_timeout(3200)
                cards, pdps = harvest_rendered_cards(page.content(), blocked)
                discovered_pdps.update(pdps)
                added = _add_records(cards)
                logger.info(
                    "Motion Search '%s' -> +%d card SKUs, %d PDPs (total=%d)",
                    term,
                    added,
                    len(pdps),
                    len(records_by_key),
                )

                for pg_num in range(2, args.max_pages + 1):
                    if len(records_by_key) >= args.max_items:
                        break
                    next_btn = page.locator(
                        "button:has-text('Next'):visible, a:has-text('Next'):visible, [aria-label*='Next' i]:visible"
                    ).first
                    if next_btn.count() == 0:
                        break
                    next_btn.click(timeout=8000)
                    page.wait_for_timeout(2800)
                    cards, p_next = harvest_rendered_cards(page.content(), blocked)
                    discovered_pdps.update(p_next)
                    _add_records(cards)
            except Exception as exc:
                logger.warning("Motion search notice on '%s': %s", term, exc)
                continue

        # 3) Visit discovered PDPs inside Chromium if cards lacked full B2B pricing
        if len(records_by_key) < 50 and discovered_pdps:
            logger.info("Visiting %d discovered Motion PDPs inside Chromium...", min(len(discovered_pdps), args.max_items))
            for idx, pdp_url in enumerate(sorted(discovered_pdps)[: args.max_items], 1):
                if len(records_by_key) >= args.max_items:
                    break
                try:
                    resp = page.goto(pdp_url, timeout=25000, wait_until="domcontentloaded")
                    if resp and resp.status == 200:
                        page.wait_for_timeout(1000)
                        rec = parse_pdp_html(page.content(), pdp_url, blocked)
                        if rec:
                            _add_records([rec])
                    if idx % 25 == 0:
                        logger.info("Visited %d/%d Motion PDPs | Valid SKUs: %d", idx, len(discovered_pdps), len(records_by_key))
                except Exception:
                    continue

        browser.close()

    save_catalog(list(records_by_key.values()))


if __name__ == "__main__":
    main()
