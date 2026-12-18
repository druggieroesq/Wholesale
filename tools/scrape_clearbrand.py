#!/usr/bin/env python3
"""
tools/scrape_clearbrand.py (v4.5 — /buyer-login + /api/buyer-catalog exact keys)
--------------------------------------------------------------------------------
Scrapes https://www.clearbranddistribution.com using the verified /buyer-login
route and intercepts GET /api/buyer-catalog?asins=... JSON responses.

Verified JSON schema:
  {
    "asin": "B002TSA916",
    "upc": "011111013667",
    "title": "...",
    "brand": "DOVE MEN + CARE",
    "category": "Beauty & Personal Care > ...",
    "approved_wholesale_price": 15.76,
    "case_pack": 6,
    "product_status": "active"
  }
"""

import argparse
import fcntl
import json
import logging
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote_plus, urlparse

import pandas as pd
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

BASE_URL = "https://www.clearbranddistribution.com"
SCRAPER_LOCK = Path("/tmp/scrape_clearbrand.lock")

CLEARBRAND_USER = (os.getenv("CLEARBRAND_USER") or os.getenv("DISTRIBUTOR_USER") or "").strip()
CLEARBRAND_PASS = (os.getenv("CLEARBRAND_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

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
                raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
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
    logger.info("Loaded %d PERMANENT_BLOCK brands.", len(blocked))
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


def parse_price(val: Any) -> float:
    if isinstance(val, (int, float)):
        return float(val) if float(val) > 0 else 0.0
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,4})?)", str(val or ""))
    try:
        return float(m.group(1).replace(",", "")) if m else 0.0
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:case\s*of|pack\s*of|pk\s*of|box\s*of|cs\s*of|qty)\s*:?\s*(\d+)"
        r"|\b(\d+)[-\s]?(?:cs|case|pk|pack|bx|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 1000:
            return val
    return 1


def extract_buyer_catalog_products(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    """Extract products from GET /api/buyer-catalog JSON payloads."""
    found: List[Dict[str, Any]] = []
    products = payload.get("products", []) if isinstance(payload, dict) else []
    if not isinstance(products, list):
        return found

    for node in products:
        if not isinstance(node, dict):
            continue
        if str(node.get("product_status") or "active").strip().lower() not in ("active", ""):
            continue

        asin = str(node.get("asin") or node.get("ASIN") or "").strip().upper()
        asin_clean = re.sub(r"[^A-Z0-9]", "", asin)
        title = re.sub(r"\s+", " ", str(node.get("title") or node.get("name") or "")).strip()
        brand = str(node.get("brand") or "").strip()

        price_raw = (
            node.get("approved_wholesale_price")
            or node.get("unit_cost")
            or node.get("wholesale_cost")
            or node.get("wholesalePrice")
            or node.get("unitPrice")
            or node.get("casePrice")
            or node.get("cost")
            or node.get("price")
        )
        price = parse_price(price_raw)
        if not asin_clean or not title or not (0.05 <= price <= 2000.0):
            continue
        if is_blocked(brand, title, blocked):
            continue

        upc_norm = normalize_upc(node.get("upc") or node.get("gtin") or "")
        try:
            pack_qty = max(
                1,
                int(float(node.get("case_pack") or node.get("pack_qty") or node.get("caseQty") or 0)),
            )
        except Exception:
            pack_qty = parse_pack_qty(title)
        unit_cost = round(price / pack_qty, 4) if pack_qty > 1 else round(price, 4)

        found.append({
            "vendor": "CLEARBRAND",
            "brand": brand,
            "mpn": asin_clean,
            "mpn_clean": asin_clean,
            "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
            "title": title[:180],
            "unit_cost": unit_cost,
            "pack_qty": pack_qty,
            "uom": str(unit_cost),
            "in_stock": "YES",
            "direct_url": f"{BASE_URL}/product?asin={asin_clean}",
            "source_tab": "API",
        })
    return found


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    pq_path = INDEXED_DIR / "clearbrand_normalized.parquet"
    if pq_path.exists():
        try:
            dfs.append(pd.read_parquet(pq_path))
        except Exception:
            pass

    df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["mpn_clean"], keep="first")
    for p in (
        INCOMING_DIR / "ClearBrand_Catalog.csv",
        INDEXED_DIR / "clearbrand_normalized.csv",
    ):
        df.to_csv(p, index=False)
    try:
        df.to_parquet(pq_path, index=False)
    except Exception:
        pass
    logger.info("Saved %d clean Clearbrand SKUs to incoming/ and indexed/.", len(df))


def login_clearbrand(page) -> bool:
    if not CLEARBRAND_USER or not CLEARBRAND_PASS:
        logger.error("CLEARBRAND_USER / CLEARBRAND_PASS not set in .env.")
        return False
    try:
        page.goto(f"{BASE_URL}/buyer-login", timeout=30000, wait_until="domcontentloaded")
        page.wait_for_timeout(1500)
        email_el = page.locator("input[type='email'], input[name*='email' i], input[name*='user' i]").first
        pass_el = page.locator("input[type='password']").first
        if email_el.count() > 0 and pass_el.count() > 0:
            email_el.fill(CLEARBRAND_USER)
            pass_el.fill(CLEARBRAND_PASS)
            pass_el.press("Enter")
            page.wait_for_timeout(4000)
            logger.info("Submitted /buyer-login; landed on %s", page.url)
            return "/account" in page.url or "/buyer-login" not in page.url
    except Exception as exc:
        logger.warning("Login attempt error: %s", exc)
    return False


def scrape_category(
    cat: str,
    max_pages: int,
    max_items: int,
    blocked: Set[str],
    records_by_asin: Dict[str, Dict[str, Any]],
) -> None:
    """Launch a fresh Chromium instance for a single category to avoid memory crashes."""
    from playwright.sync_api import sync_playwright

    launch_kwargs: Dict[str, Any] = {
        "headless": True,
        "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-http2"],
    }
    proxy_cfg = get_playwright_proxy()
    if proxy_cfg:
        launch_kwargs["proxy"] = proxy_cfg

    with sync_playwright() as p:
        browser = p.chromium.launch(**launch_kwargs)
        ctx = browser.new_context(
            user_agent=USER_AGENT,
            viewport={"width": 1366, "height": 900},
            ignore_https_errors=True,
        )
        page = ctx.new_page()

        if not login_clearbrand(page):
            logger.warning("Clearbrand /buyer-login failed for category '%s'; skipping.", cat)
            browser.close()
            return

        page_added = 0
        raw_api_count = 0

        def _on_response(resp) -> None:
            nonlocal page_added, raw_api_count
            try:
                if "/api/buyer-catalog" not in resp.url or resp.status != 200:
                    return
                payload = resp.json()
                raw_api_count += len(payload.get("products", [])) if isinstance(payload, dict) else 0
                for rec in extract_buyer_catalog_products(payload, blocked):
                    if len(records_by_asin) >= max_items:
                        break
                    k = rec["mpn_clean"]
                    if k not in records_by_asin:
                        records_by_asin[k] = rec
                        page_added += 1
            except Exception:
                pass

        page.on("response", _on_response)

        try:
            for pg in range(1, max_pages + 1):
                if len(records_by_asin) >= max_items:
                    break
                page_added = 0
                raw_api_count = 0
                url = f"{BASE_URL}/catalog?category={quote_plus(cat)}&page={pg}"
                try:
                    resp = page.goto(url, timeout=30000, wait_until="domcontentloaded")
                    page.wait_for_timeout(2200)
                    status = resp.status if resp else 0
                    logger.info(
                        "Category '%s' p%d: HTTP %s | api_raw=%d | api_clean=+%d | total=%d",
                        cat,
                        pg,
                        status,
                        raw_api_count,
                        page_added,
                        len(records_by_asin),
                    )
                    if status == 404 or (raw_api_count == 0 and pg > 1):
                        break
                except Exception as exc:
                    logger.warning("Category '%s' p%d error: %s", cat, pg, exc)
                    break
        finally:
            browser.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Clearbrand Scraper v4.5 (/buyer-login + /api/buyer-catalog)")
    parser.add_argument("--max-items", type=int, default=50000)
    parser.add_argument("--max-pages", type=int, default=200, help="Max pages per category")
    parser.add_argument(
        "--categories",
        default="",
        help="Pipe-delimited category subset (e.g. 'Beauty & Personal Care|Patio, Lawn & Garden')",
    )
    parser.add_argument("--skip-keepa", action="store_true", help="Kept for CLI compatibility")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ClearbrandScraper instance is active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        categories = (
            [c.strip() for c in args.categories.split("|") if c.strip()]
            if args.categories.strip()
            else PRIORITY_CATEGORIES
        )
        records_by_asin: Dict[str, Dict[str, Any]] = {}

        for cat in categories:
            if len(records_by_asin) >= args.max_items:
                break
            scrape_category(cat, args.max_pages, args.max_items, blocked, records_by_asin)
            save_catalog(list(records_by_asin.values()))

        rows = list(records_by_asin.values())[: args.max_items]
        save_catalog(rows)
        logger.info("Clearbrand v4.5 complete: clean_portal_skus=%d", len(rows))

        if rows:
            for cmd in (
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                [
                    sys.executable,
                    str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"),
                    "--batch-size",
                    "75",
                    "--max-modeled",
                    "10500",
                ],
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
