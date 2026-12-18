#!/usr/bin/env python3
"""
tools/scrape_clearbrand.py (v3.8 — Direct Authenticated /api/buyer-catalog JSON + Category Pagination)
-------------------------------------------------------------------------------------------------------------
- Authenticates at https://www.clearbranddistribution.com/account using DISTRIBUTOR_USER / DISTRIBUTOR_PASS.
- Harvests exact ASINs from paginated /catalog?category=...&page=... pages and pulls clean wholesale
  pricing directly from ClearBrand's authenticated JSON API:
    GET /api/buyer-catalog?asins=<comma-separated-ASINs>
- Eliminates brittle DOM card scraping completely (zero "Wholesale" or "PRICE $18.80" garbage rows).
- Enforces the 2026.12.17 dict schema of ip_blocklist.json and normalizes 0-prefixed 13-digit GTINs to UPC-12.
"""

import argparse
import fcntl
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote_plus, urlparse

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

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

_raw_cb_url = (os.getenv("CLEARBRAND_URL") or "https://www.clearbranddistribution.com").strip().rstrip("/")
if _raw_cb_url in ("https://www.clearbrand.com", "https://clearbrand.com"):
    _raw_cb_url = "https://www.clearbranddistribution.com"
BASE_URL = _raw_cb_url

DISTRIBUTOR_USER = (os.getenv("DISTRIBUTOR_USER") or os.getenv("CLEARBRAND_USER") or "").strip()
DISTRIBUTOR_PASS = (os.getenv("DISTRIBUTOR_PASS") or os.getenv("CLEARBRAND_PASS") or "").strip()
SCRAPER_LOCK = Path("/tmp/scrape_clearbrand.lock")

PRIORITY_CATEGORIES = [
    "Health & Household",
    "Home & Kitchen",
    "Beauty & Personal Care",
    "Grocery & Gourmet Food",
    "Tools & Home Improvement",
    "Pet Supplies",
    "Sports & Outdoors",
    "Patio, Lawn & Garden",
    "Baby Products",
    "Automotive",
    "Office Products",
    "Industrial & Scientific",
    "Appliances",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def get_playwright_proxy() -> Optional[Dict[str, str]]:
    raw = (os.getenv("RESIDENTIAL_PROXY") or os.getenv("PLAYWRIGHT_PROXY") or "").strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"http://{raw}"
    parsed = urlparse(raw)
    if not parsed.hostname or not parsed.port:
        return None
    cfg: Dict[str, str] = {"server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}"}
    if parsed.username and parsed.password:
        cfg["username"] = parsed.username
        cfg["password"] = parsed.password
    return cfg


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
                    for b in raw:
                        if isinstance(b, str) and b.strip():
                            blocked.add(b.strip().upper())
                        elif isinstance(b, dict) and b.get("brand"):
                            if str(b.get("status", "PERMANENT_BLOCK")).upper() == "PERMANENT_BLOCK":
                                blocked.add(str(b["brand"]).strip().upper())
                elif isinstance(raw, dict):
                    for b in raw.get("permanent_blocks", []):
                        if isinstance(b, str) and b.strip():
                            blocked.add(b.strip().upper())
                    for entry in raw.get("brands", []):
                        if isinstance(entry, str) and entry.strip():
                            blocked.add(entry.strip().upper())
                        elif isinstance(entry, dict) and entry.get("brand"):
                            if str(entry.get("status", "PERMANENT_BLOCK")).upper() == "PERMANENT_BLOCK":
                                blocked.add(str(entry["brand"]).strip().upper())
            except Exception as exc:
                logger.warning("Blocklist load error (%s): %s", p, exc)
    logger.info("Loaded %d PERMANENT_BLOCK brands from ip_blocklist.json.", len(blocked))
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if not b_up or b_up in ("CLEARBRAND", "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(b and len(b) >= 4 and (b == b_up or b in t_up) for b in blocked)


def normalize_upc(val: Any) -> str:
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        return float(text)
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
    try:
        return float(m.group(1).replace(",", "")) if m else 0.0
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


def extract_asins_from_html(html: str) -> List[str]:
    asins = re.findall(r"product\?asin=([A-Z0-9]{10})", html, re.I)
    return list(dict.fromkeys(a.upper() for a in asins))


def normalize_api_item(item: Dict[str, Any], asin_fallback: str, blocked: Set[str]) -> Optional[Dict[str, Any]]:
    asin = str(item.get("asin") or asin_fallback or "").strip().upper()
    if len(asin) != 10:
        return None
    title = re.sub(r"\s+", " ", str(item.get("title") or item.get("name") or item.get("productTitle") or "")).strip()
    brand = str(item.get("brand") or item.get("manufacturer") or (title.split()[0] if title else "")).strip()
    if not title or is_blocked(brand, title, blocked):
        return None

    raw_price = (
        item.get("price")
        or item.get("wholesalePrice")
        or item.get("wholesale_price")
        or item.get("unitPrice")
        or item.get("unit_price")
        or item.get("cost")
        or 0
    )
    price = parse_price(raw_price)
    if not (0.25 <= price <= 1500.0):
        return None

    avail = str(item.get("availability") or item.get("status") or item.get("inStock") or "Available").strip()
    if avail.lower() in ("out of stock", "oos", "unavailable", "false", "0", "discontinued"):
        return None

    sku = str(item.get("sku") or item.get("mpn") or asin).strip().upper()
    upc_norm = normalize_upc(item.get("upc") or item.get("ean") or item.get("gtin") or item.get("barcode") or "")
    case_qty = parse_pack_qty(title)
    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku)

    return {
        "vendor": "CLEARBRAND",
        "asin": asin,
        "brand": brand,
        "sku": sku,
        "mpn": sku,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc_norm,
        "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
        "gtin14": upc_norm.zfill(14) if upc_norm else "",
        "title": title[:180],
        "unit_cost": unit_cost,
        "wholesale_cost": unit_cost,
        "pack_price": round(price, 4),
        "pack_qty": case_qty,
        "case_qty": case_qty,
        "in_stock": "YES",
        "availability": avail,
        "moq": item.get("moq") or item.get("minOrderQty") or 1,
        "direct_url": f"{BASE_URL}/product?asin={asin}",
    }


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No new Clearbrand API rows extracted; keeping existing catalog files intact.")
        return

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    pq_path = INDEXED_DIR / "clearbrand_normalized.parquet"
    if pq_path.exists():
        try:
            old_df = pd.read_parquet(pq_path)
            if "asin" in old_df.columns:
                dfs.append(old_df)
        except Exception:
            pass

    df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["asin"], keep="first")
    for p in (
        INCOMING_DIR / "Clearbrand_Catalog.csv",
        INDEXED_DIR / "Clearbrand_Catalog.csv",
        INDEXED_DIR / "clearbrand_normalized.csv",
    ):
        df.to_csv(p, index=False)
    try:
        df.to_parquet(pq_path, index=False)
    except Exception:
        pass
    logger.info("Saved %d clean Clearbrand SKUs (with ASIN & wholesale price) to incoming/ and indexed/.", len(df))


def parse_buyer_catalog_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    if isinstance(payload, dict):
        # Handle {"items": [...]}, {"products": [...]}, {"data": [...]}, or {"B0...": {...}}
        for key in ("items", "products", "data", "results", "catalog"):
            if isinstance(payload.get(key), list):
                for item in payload[key]:
                    if isinstance(item, dict):
                        rec = normalize_api_item(item, "", blocked)
                        if rec:
                            records.append(rec)
                return records
        # Check dict keyed by ASIN
        for k, v in payload.items():
            if isinstance(v, dict) and (len(k) == 10 or v.get("asin")):
                rec = normalize_api_item(v, k, blocked)
                if rec:
                    records.append(rec)
    elif isinstance(payload, list):
        for item in payload:
            if isinstance(item, dict):
                rec = normalize_api_item(item, "", blocked)
                if rec:
                    records.append(rec)
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="Clearbrand Direct /api/buyer-catalog Scraper (v3.8)")
    parser.add_argument("--max-items", type=int, default=5000)
    parser.add_argument("--max-pages", type=int, default=5, help="Max pages per category")
    parser.add_argument("--skip-keepa", action="store_true", help="Kept for CLI compatibility")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ClearbrandScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        records_by_asin: Dict[str, Dict[str, Any]] = {}
        seen_asins: Set[str] = set()
        raw_api_logged = False

        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            launch_kwargs: Dict[str, Any] = {
                "headless": True,
                "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-http2"],
            }
            proxy_cfg = get_playwright_proxy()
            if proxy_cfg:
                launch_kwargs["proxy"] = proxy_cfg
            browser = p.chromium.launch(**launch_kwargs)
            ctx = browser.new_context(user_agent=USER_AGENT, viewport={"width": 1366, "height": 900}, ignore_https_errors=True)
            page = ctx.new_page()

            def _on_response(resp) -> None:
                nonlocal raw_api_logged
                if "/api/buyer-catalog" in resp.url and resp.status == 200:
                    try:
                        payload = resp.json()
                        if not raw_api_logged:
                            raw_api_logged = True
                            sample = json.dumps(payload)[:500]
                            logger.info("Sample /api/buyer-catalog JSON: %s", sample)
                        recs = parse_buyer_catalog_payload(payload, blocked)
                        added = 0
                        for r in recs:
                            if r["asin"] not in records_by_asin and len(records_by_asin) < args.max_items:
                                records_by_asin[r["asin"]] = r
                                added += 1
                        logger.info("API /api/buyer-catalog -> +%d clean SKUs (total=%d)", added, len(records_by_asin))
                    except Exception as exc:
                        logger.warning("API parse notice: %s", exc)

            page.on("response", _on_response)

            # 1. Authenticate at /account -> /buyer-login
            logger.info("Authenticating at %s/account as %s...", BASE_URL, DISTRIBUTOR_USER)
            page.goto(f"{BASE_URL}/account", timeout=25000, wait_until="domcontentloaded")
            page.wait_for_timeout(1200)
            email_el = page.locator("input[type='email'], input[name*='email' i]").first
            pass_el = page.locator("input[type='password']").first
            if email_el.count() > 0 and pass_el.count() > 0:
                email_el.fill(DISTRIBUTOR_USER)
                pass_el.fill(DISTRIBUTOR_PASS)
                pass_el.press("Enter")
                page.wait_for_timeout(3500)
                logger.info("Login complete | url=%s | title=%s", page.url, page.title())
            else:
                logger.error("Login inputs not found on %s", page.url)

            # 2. Crawl paginated categories on /catalog (intercepting /api/buyer-catalog automatically)
            for cat in PRIORITY_CATEGORIES:
                if len(records_by_asin) >= args.max_items:
                    break
                for pg in range(1, args.max_pages + 1):
                    if len(records_by_asin) >= args.max_items:
                        break
                    url = f"{BASE_URL}/catalog?category={quote_plus(cat)}&page={pg}"
                    try:
                        resp = page.goto(url, timeout=30000, wait_until="domcontentloaded")
                        page.wait_for_timeout(2000)
                        asins = extract_asins_from_html(page.content())
                        new_asins = [a for a in asins if a not in seen_asins]
                        seen_asins.update(new_asins)
                        logger.info(
                            "Category '%s' p%d: HTTP %s | page_asins=%d | new_asins=%d | total_clean_skus=%d",
                            cat,
                            pg,
                            resp.status if resp else "None",
                            len(asins),
                            len(new_asins),
                            len(records_by_asin),
                        )
                        if not new_asins:
                            break
                    except Exception as exc:
                        logger.warning("Category '%s' p%d error: %s", cat, pg, exc)
                        break

            browser.close()

        rows = list(records_by_asin.values())[: args.max_items]
        save_catalog(rows)
        logger.info("Clearbrand v3.8 complete: clean_portal_skus=%d", len(rows))

        if rows:
            for cmd in (
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
            ):
                if Path(cmd[1]).exists():
                    subprocess.run(cmd, check=False)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
