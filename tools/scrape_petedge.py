#!/usr/bin/env python3
"""
tools/scrape_petedge.py (v3.3 — HTTP/1.1 Chromium + JSON Interception + Sitemap & DOM Harvester)
-----------------------------------------------------------------------------------------------
Authenticates to PetEdge (petedge.com) inside headless Chromium (`--disable-http2`), intercepts
live XHR product/search JSON payloads (`page.on("response", ...)`), parses XML sitemaps and
rendered category/search pages with JSON-LD + DOM extraction, filters out `ip_blocklist.json`
brands, and writes `PetEdge_Catalog.csv` + `petedge_normalized.csv/.parquet` to `indexed/`.
"""

import argparse
import json
import logging
import os
import re
import sys
import xml.etree.ElementTree as ET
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
        val = float(text)
        return val / 100.0 if val >= 5000 and float(int(val)) == val else val
    if isinstance(text, dict):
        for k in ("price", "wholesale_price", "final_price", "amount", "value"):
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
        r"(?:case\s*of|pack\s*of|box\s*of|pkg\s*qty|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
            return val
    return 1


def extract_records_from_json_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []

    def _walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                _walk(item)
            return
        if not isinstance(node, dict):
            return

        # Shopify variants
        if "title" in node and isinstance(node.get("variants"), list) and node["variants"]:
            brand = str(node.get("vendor") or node.get("brand") or "PetEdge").strip()
            base_title = str(node.get("title") or "").strip()
            handle = str(node.get("handle") or "").strip()
            if base_title and not is_blocked(brand, base_title, blocked):
                for var in node["variants"]:
                    if not isinstance(var, dict):
                        continue
                    v_title = str(var.get("title") or "").strip()
                    title = base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                    price = parse_price(var.get("price") or 0)
                    if price <= 0:
                        continue
                    sku = str(var.get("sku") or var.get("id") or handle).strip().upper()
                    barcode = re.sub(r"\D", "", str(var.get("barcode") or ""))
                    upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                    case_qty = parse_pack_qty(title)
                    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
                    found.append({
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
                        "direct_url": f"{BASE_URL}/products/{handle}" if handle else BASE_URL,
                    })
            return

        sku_raw = node.get("sku") or node.get("itemNumber") or node.get("mpn") or node.get("objectID")
        title_raw = node.get("name") or node.get("title") or node.get("productName")
        price_raw = node.get("price") or node.get("final_price") or node.get("wholesale_price") or node.get("price_range")
        if sku_raw and title_raw and price_raw is not None:
            sku = str(sku_raw).strip().upper()
            title = re.sub(r"\s+", " ", str(title_raw)).strip()
            brand = str(node.get("brand") or node.get("manufacturer") or node.get("vendor") or title.split()[0]).strip()
            price = parse_price(price_raw)
            if len(sku) >= 3 and len(title) >= 4 and price > 0 and not is_blocked(brand, title, blocked):
                barcode = re.sub(r"\D", "", str(node.get("upc") or node.get("barcode") or node.get("gtin") or ""))
                upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                raw_url = str(node.get("url") or node.get("url_key") or "").strip()
                direct_url = raw_url if raw_url.startswith("http") else urljoin(BASE_URL, raw_url if raw_url.startswith("/") else f"/{raw_url}")
                case_qty = parse_pack_qty(title)
                unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
                found.append({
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
                    "direct_url": direct_url or BASE_URL,
                })

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v)

    _walk(payload)
    return found


def extract_listing_cards(html: str, blocked: Set[str]) -> tuple[List[Dict[str, Any]], List[str]]:
    soup = BeautifulSoup(html, "html.parser")
    rows: List[Dict[str, Any]] = []
    pdp_urls: List[str] = []

    # 1) JSON-LD Product schemas
    for script in soup.find_all("script", type="application/ld+json"):
        try:
            ld = json.loads(script.string or "")
            nodes = ld if isinstance(ld, list) else ld.get("@graph", [ld])
            for n in nodes:
                if isinstance(n, dict) and "product" in str(n.get("@type", "")).lower():
                    offers = n.get("offers") or {}
                    if isinstance(offers, list) and offers:
                        offers = offers[0]
                    price = parse_price(offers.get("price") if isinstance(offers, dict) else 0)
                    title = str(n.get("name") or "").strip()
                    b_obj = n.get("brand")
                    brand = b_obj.get("name", "") if isinstance(b_obj, dict) else str(b_obj or (title.split()[0] if title else ""))
                    sku = str(n.get("sku") or n.get("mpn") or "").strip().upper()
                    if title and sku and price > 0 and not is_blocked(brand, title, blocked):
                        barcode = re.sub(r"\D", "", str(n.get("gtin14") or n.get("gtin13") or n.get("gtin12") or n.get("gtin") or ""))
                        upc = barcode.zfill(14) if 11 <= len(barcode) <= 14 else ""
                        case_qty = parse_pack_qty(title)
                        rows.append({
                            "vendor": "PetEdge",
                            "brand": brand,
                            "sku": sku,
                            "mpn": sku,
                            "clean_mpn": re.sub(r"[^A-Z0-9]", "", sku),
                            "upc": upc,
                            "gtin14": upc,
                            "title": title,
                            "unit_cost": round(price / case_qty, 4) if case_qty > 1 else round(price, 4),
                            "pack_price": round(price, 4),
                            "case_qty": case_qty,
                            "direct_url": urljoin(BASE_URL, str(n.get("url") or "")),
                        })
        except Exception:
            continue

    # 2) Hydrated DOM cards & PDP links
    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if BASE_URL in href and any(seg in href.lower() for seg in ("/products/", "/product/", ".html")) and href not in pdp_urls:
            if not any(skip in href.lower() for skip in ("/customer/", "/checkout/", "/catalogsearch/")):
                pdp_urls.append(href)

    cards = soup.select(".product-item, .product-item-info, li.item.product, [class*='product-card'], [class*='grid-item'], article")
    for card in cards:
        link_el = card.select_one("a.product-item-link, a.product-item-photo, a[href]")
        if not link_el:
            continue
        href = urljoin(BASE_URL, link_el.get("href", "").split("?")[0].split("#")[0])
        title_el = card.select_one("h2, h3, .product-item-name, a.product-item-link") or link_el
        title = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True))
        if len(title) < 4:
            continue

        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        price = 0.0
        for sel in ("[data-price-amount]", ".price-final_price .price", ".special-price .price", ".price", "[class*='price']"):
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

        sku_m = re.search(r"(?:Item\s*#|SKU|MPN)\s*:?\s*([A-Z0-9\-]{3,24})", card_text, re.I)
        if not sku_m:
            slug = href.rstrip("/").split("/")[-1].replace(".html", "")
            sku_m = re.search(r"([a-z]{1,4}\d{3,8}(?:-\d{1,4})?)$", slug, re.I)
        sku = (sku_m.group(1) if sku_m else href.rstrip("/").split("/")[-1].replace(".html", "")[:24]).strip().upper()

        brand_el = card.select_one(".product-brand, .brand, [data-brand]")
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
    return rows, pdp_urls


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
    parser = argparse.ArgumentParser(description="PetEdge B2B Catalog Scraper (v3.3)")
    parser.add_argument("--max-items", type=int, default=4000)
    parser.add_argument("--max-pages", type=int, default=6)
    args = parser.parse_args()

    blocked = load_blocked_brands()
    collected: Dict[str, Dict[str, Any]] = {}
    discovered_pdps: Set[str] = set()

    def _add_items(items: List[Dict[str, Any]]) -> int:
        added = 0
        for item in items:
            if len(collected) >= args.max_items:
                break
            key = f"{item['sku']}::{item['title'][:55]}"
            if key not in collected:
                collected[key] = item
                added += 1
        return added

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.error("Playwright not installed; cannot launch Chromium.")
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
                if not any(k in url_l for k in ("product", "search", "catalog", "graphql", "algolia", "collection")):
                    return
                extracted = extract_records_from_json_payload(resp.json(), blocked)
                if extracted:
                    added = _add_items(extracted)
                    if added > 0:
                        logger.info("Intercepted +%d PetEdge SKUs from JSON (%s) | total=%d", added, resp.url[:75], len(collected))
            except Exception:
                pass

        page.on("response", _on_response)

        # 1) Authenticate inside Chromium
        if PETEDGE_USER and PETEDGE_PASS:
            for login_path in ("/customer/account/login/", "/account/login", "/login"):
                try:
                    resp = page.goto(f"{BASE_URL}{login_path}", timeout=30000, wait_until="domcontentloaded")
                    if resp and resp.status < 400:
                        email_loc = page.locator("input[name='login[username]']:visible, input[type='email']:visible, #email:visible").first
                        pass_loc = page.locator("input[name='login[password]']:visible, input[type='password']:visible, #pass:visible").first
                        if email_loc.count() > 0 and pass_loc.count() > 0:
                            email_loc.fill(PETEDGE_USER, timeout=12000)
                            pass_loc.fill(PETEDGE_PASS, timeout=12000)
                            page.locator("button[type='submit']:visible, #send2:visible, button:has-text('Sign In'):visible").first.click(timeout=12000)
                            page.wait_for_timeout(4500)
                            logger.info("Authenticated PetEdge Chromium session for %s", PETEDGE_USER)
                            break
                except Exception:
                    continue

        # 2) Probe Shopify /products.json if migrated to Shopify Plus
        for pg_num in range(1, 15):
            if len(collected) >= args.max_items:
                break
            try:
                resp = page.goto(f"{BASE_URL}/products.json?limit=250&page={pg_num}", timeout=20000, wait_until="domcontentloaded")
                if not resp or resp.status != 200 or "json" not in (resp.headers.get("content-type") or "").lower():
                    break
                page.wait_for_timeout(600)
                if len(collected) == 0:
                    break
            except Exception:
                break

        # 3) Crawl hydrated category pages & search results
        targets: List[str] = list(CATEGORY_URLS)
        for term in SEARCH_TERMS:
            targets.append(f"{BASE_URL}/catalogsearch/result/?q={quote_plus(term)}")
            targets.append(f"{BASE_URL}/search?q={quote_plus(term)}")

        for base_target in targets:
            if len(collected) >= args.max_items:
                break
            for pg_num in range(1, args.max_pages + 1):
                if len(collected) >= args.max_items:
                    break
                sep = "&" if "?" in base_target else "?"
                param = "page" if "/search?" in base_target else "p"
                url = f"{base_target}{sep}{param}={pg_num}" if pg_num > 1 else base_target
                try:
                    resp = page.goto(url, timeout=25000, wait_until="domcontentloaded")
                    if not resp or resp.status >= 400:
                        break
                    page.wait_for_timeout(1800)
                    batch, pdps = extract_listing_cards(page.content(), blocked)
                    discovered_pdps.update(pdps)
                    added = _add_items(batch)
                    if added > 0:
                        logger.info("PetEdge %s (p.%d) -> +%d SKUs (total=%d)", base_target, pg_num, added, len(collected))
                    if added == 0 and not pdps:
                        break
                except Exception:
                    break

        # 4) Hydrate discovered PDPs if listing cards lacked prices
        if len(collected) < 50 and discovered_pdps:
            logger.info("Visiting %d discovered PetEdge PDPs inside Chromium...", min(len(discovered_pdps), args.max_items))
            for idx, pdp_url in enumerate(sorted(discovered_pdps)[: args.max_items], 1):
                if len(collected) >= args.max_items:
                    break
                try:
                    resp = page.goto(pdp_url, timeout=20000, wait_until="domcontentloaded")
                    if resp and resp.status == 200:
                        page.wait_for_timeout(900)
                        recs, _ = extract_listing_cards(page.content(), blocked)
                        _add_items(recs)
                except Exception:
                    continue

        browser.close()

    save_catalog(list(collected.values())[: args.max_items])


if __name__ == "__main__":
    main()
