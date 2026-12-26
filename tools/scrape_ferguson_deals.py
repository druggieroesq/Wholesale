#!/usr/bin/env python3
"""
tools/scrape_ferguson_deals.py (v3.7 — Safe Upsert + Word-Boundary Blocklist + --run-pipeline Fix)
--------------------------------------------------------------------------------------------------
Upgrades in v3.7:
- Replaces `INSERT OR REPLACE INTO verified_deals` with `upsert_verified_deal_safe()`
  preserving terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on normalized brand only.
- Strictly gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`,
  `push_full_backlog_to_sheet.py`, and `multipack_reverse_upc_hunter.py` behind explicit `--run-pipeline`.
- Checks vendor-specific `FERGUSON_USER` / `FERGUSON_PASS` first before falling back to
  shared `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`.
- Guards Parquet merge in `save_normalized_catalog()` against legacy rows missing key columns.
- Preserves v3.6 `ferguson_normalized.parquet` export, `yield_if_catalog_priority`, MPN-first
  `order_method`, `COGS / Buy Box >= 15%` guard, `clean_title()`, and `RESIDENTIAL_PROXY` support.
"""

import argparse
import fcntl
import html as html_lib
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

try:
    from tools.keepa_priority import yield_if_catalog_priority
except Exception:
    def yield_if_catalog_priority(_logger=None):
        return None

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] FergusonScraper: %(message)s",
)
logger = logging.getLogger("FergusonScraper")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

OUT_CSV = INCOMING_DIR / "Ferguson_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Ferguson_Catalog.csv"
NORM_CSV = INDEXED_DIR / "ferguson_normalized.csv"
NORM_PQ = INDEXED_DIR / "ferguson_normalized.parquet"
SEEN_ASINS_FILE = DATA_DIR / "ferguson_keepa_seen_asins.json"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
SCRAPER_LOCK = Path("/tmp/scrape_ferguson.lock")

BASE_URL = "https://www.ferguson.com"
LOGIN_URL = f"{BASE_URL}/login"
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv(
            "WEBHOOK_URL",
            "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
        ),
    ),
).strip()

PRESERVED_STATUSES: Tuple[str, ...] = (
    "REJECTED",
    "REJECTED_BAD_COGS",
    "REJECTED_PACK_AMBIGUOUS",
    "BLOCKED_IP_BRAND",
    "PO #1 FINALIZED",
    "ZORO_PAUSED",
    "PAUSED_VENDOR",
    "LOW_VELOCITY_PRUNED",
    "MANUAL_REVIEW",
    "DISMISSED",
)

FERGUSON_CATEGORY_URLS = [
    f"{BASE_URL}/category/plumbing",
    f"{BASE_URL}/category/hvac",
    f"{BASE_URL}/category/pipe-valves-fittings",
    f"{BASE_URL}/category/tools-safety",
    f"{BASE_URL}/category/electrical",
    f"{BASE_URL}/category/water-heaters",
]

FERGUSON_SEARCH_TERMS = [
    "proflo valve",
    "proflo faucet",
    "proselect filter",
    "fnw valve",
    "moen cartridge",
    "kohler repair part",
    "delta faucet cartridge",
    "watts regulator",
    "zurn flush valve",
    "sloan diaphragm",
    "honeywell thermostat",
    "brasscraft supply line",
    "oatey cement",
    "rectorseal",
    "nibco valve",
    "apollo ball valve",
    "sioux chief",
    "jones stephens",
    "fluidmaster",
    "taco circulator",
    "bell gossett",
    "white rodgers",
    "copeland",
    "diversitech",
]

DEFAULT_FERGUSON_BRANDS = [
    "PROFLO",
    "PROSELECT",
    "FNW",
    "Mirabelle",
    "RAPTOR",
    "Durastar",
    "Moen",
    "Kohler",
    "Delta",
    "Jones Stephens",
    "Watts",
    "Zurn",
    "Sloan",
    "Honeywell Home",
    "BrassCraft",
    "Oatey",
    "RectorSeal",
    "Nibco",
    "Apollo Valves",
    "Sioux Chief",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/html, */*",
    "Accept-Language": "en-US,en;q=0.9",
}


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific FERGUSON_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("FERGUSON_USER", "FERGUSON_EMAIL")
    pwd = first("FERGUSON_PASS", "FERGUSON_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")
    return user, pwd


def get_playwright_proxy() -> Optional[Dict[str, str]]:
    """
    Parses RESIDENTIAL_PROXY (or PLAYWRIGHT_PROXY) into Playwright's
    required {'server', 'username', 'password'} dictionary.
    """
    raw = (
        os.getenv("RESIDENTIAL_PROXY")
        or os.getenv("PLAYWRIGHT_PROXY")
        or ""
    ).strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"http://{raw}"

    parsed = urlparse(raw)
    if not parsed.hostname or not parsed.port:
        logger.warning("Invalid RESIDENTIAL_PROXY format (expected http://[user:pass@]host:port): %s", raw)
        return None

    proxy_cfg: Dict[str, str] = {
        "server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}",
    }
    if parsed.username and parsed.password:
        proxy_cfg["username"] = parsed.username
        proxy_cfg["password"] = parsed.password
    return proxy_cfg


def clean_title(text: Any) -> str:
    t = html_lib.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_BLOCKLIST_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_brand(b) for b in raw if isinstance(b, str) and b}
            elif isinstance(raw, dict):
                blocked |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if b}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(norm_brand(entry.get("brand", "")))
        except Exception:
            pass
    return blocked


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    """v3.7: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in ("FERGUSON", "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    """v3.7: Safe upsert that never revives rejected, IP-blocked, or finalized rows."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not cols or not row.get("asin"):
        return 0
    row["updated_at"] = datetime.now(timezone.utc).isoformat()
    use_cols = [c for c in row if c in cols]
    if "asin" not in use_cols:
        return 0
    sets = ",".join(f"{c}=excluded.{c}" for c in use_cols if c != "asin")
    preserved_sql = ", ".join(f"'{s}'" for s in PRESERVED_STATUSES)
    cur = conn.execute(
        f"INSERT INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)}) "
        f"ON CONFLICT(asin) DO UPDATE SET {sets} "
        f"WHERE verified_deals.status NOT IN ({preserved_sql}) "
        f"AND UPPER(COALESCE(verified_deals.notes, '')) NOT LIKE '%FINALIZED%'",
        [row[c] for c in use_cols],
    )
    return cur.rowcount


def load_seen_asins() -> Set[str]:
    if SEEN_ASINS_FILE.exists():
        try:
            data = json.loads(SEEN_ASINS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return set(str(x).upper() for x in data if x)
        except Exception:
            pass
    return set()


def save_seen_asins(seen: Set[str]) -> None:
    try:
        SEEN_ASINS_FILE.parent.mkdir(parents=True, exist_ok=True)
        SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    except Exception as exc:
        logger.warning(f"Could not save seen ASINs cache: {exc}")


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 144:
            return val
    return 1


def extract_products_recursive(obj: Any, depth: int = 0) -> List[Dict[str, Any]]:
    if depth > 7:
        return []
    found: List[Dict[str, Any]] = []
    if isinstance(obj, list):
        for el in obj:
            if isinstance(el, dict) and any(
                k in el for k in ("sku", "productId", "partNumber", "fergusonPartNumber", "manufacturerPartNumber")
            ):
                found.append(el)
            else:
                found.extend(extract_products_recursive(el, depth + 1))
    elif isinstance(obj, dict):
        for v in obj.values():
            if isinstance(v, (dict, list)):
                found.extend(extract_products_recursive(v, depth + 1))
    return found


def parse_ferguson_json_item(
    item: Dict[str, Any],
    blocked: Set[str],
    seen_skus: Set[str],
    inbound_per_unit: float = 0.35,
) -> Optional[Dict[str, Any]]:
    if not isinstance(item, dict):
        return None

    sku = str(
        item.get("sku")
        or item.get("productId")
        or item.get("partNumber")
        or item.get("fergusonPartNumber")
        or item.get("id")
        or ""
    ).strip().upper()
    if not sku or sku in seen_skus:
        return None

    brand = str(
        item.get("brand")
        or item.get("brandName")
        or item.get("manufacturer")
        or item.get("manufacturerName")
        or ""
    ).strip()
    if not brand or is_blocked(brand, blocked):
        return None

    title = clean_title(
        item.get("title")
        or item.get("name")
        or item.get("description")
        or item.get("displayName")
        or ""
    )
    mpn = str(
        item.get("manufacturerPartNumber")
        or item.get("mpn")
        or item.get("modelNumber")
        or sku
    ).strip().upper()
    upc = normalize_upc(item.get("upc") or item.get("gtin") or item.get("ean") or "")

    raw_price = 0.0
    for p_key in ("netPrice", "contractPrice", "tradePrice", "yourPrice", "price", "listPrice", "unitPrice"):
        val = item.get(p_key)
        if isinstance(val, dict):
            val = val.get("amount") or val.get("value") or val.get("price") or val.get("formattedValue")
        if val is not None:
            try:
                f_val = float(str(val).replace("$", "").replace(",", "").strip())
                if f_val > 0:
                    raw_price = f_val
                    break
            except ValueError:
                continue

    if not title or raw_price < 0.50 or raw_price > 1500.0:
        return None

    pack_qty = extract_pack_count(title)
    unit_cogs = round((raw_price / pack_qty) + inbound_per_unit, 2)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn)
    prod_url = str(item.get("url") or item.get("pdpUrl") or item.get("productUrl") or "").strip()
    direct_url = (
        prod_url if prod_url.startswith("http")
        else f"{BASE_URL}{prod_url}" if prod_url.startswith("/")
        else f"{BASE_URL}/search?searchTerm={urllib.parse.quote_plus(mpn or sku)}"
    )

    seen_skus.add(sku)
    return {
        "vendor": "FERGUSON",
        "brand": norm_brand(brand),
        "sku": sku,
        "mpn": mpn,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "ferguson_sku": sku,
        "upc": upc,
        "upc_gtin14": upc.zfill(14) if upc else "",
        "gtin14": upc.zfill(14) if upc else "",
        "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
        "title": title[:180],
        "wholesale_cost": unit_cogs,
        "unit_cost": unit_cogs,
        "case_cost": round(raw_price, 2),
        "uom": str(item.get("uom") or "EA").upper(),
        "pack_qty": pack_qty,
        "case_qty": pack_qty,
        "in_stock": "YES",
        "direct_url": direct_url,
    }


def extract_page_candidates(html: str, fallback_brand_hint: str) -> List[Dict[str, Any]]:
    batch_candidates: List[Dict[str, Any]] = []
    soup = BeautifulSoup(html, "html.parser")

    for sc in soup.find_all("script"):
        stxt = sc.string or ""
        if "fergusonPartNumber" in stxt or "manufacturerPartNumber" in stxt:
            for m_obj in re.finditer(r"\{[^{}]{40,1400}\}", stxt):
                try:
                    cand = json.loads(m_obj.group(0))
                    if isinstance(cand, dict) and (cand.get("sku") or cand.get("partNumber")):
                        batch_candidates.append(cand)
                except Exception:
                    pass

    for script in soup.find_all("script", type="application/ld+json"):
        try:
            ld = json.loads(script.string or "")
            nodes = ld if isinstance(ld, list) else ld.get("@graph", [ld])
            for n in nodes:
                if isinstance(n, dict) and "product" in str(n.get("@type", "")).lower():
                    offers = n.get("offers") or {}
                    if isinstance(offers, list) and offers:
                        offers = offers[0]
                    b_obj = n.get("brand")
                    b_name = b_obj.get("name", "") if isinstance(b_obj, dict) else str(b_obj or "")
                    batch_candidates.append({
                        "sku": n.get("sku") or n.get("mpn"),
                        "mpn": n.get("mpn") or n.get("sku"),
                        "brand": b_name,
                        "title": n.get("name"),
                        "upc": n.get("gtin12") or n.get("gtin13") or n.get("gtin"),
                        "price": offers.get("price") if isinstance(offers, dict) else 0,
                        "url": n.get("url") or "",
                    })
        except Exception:
            continue

    for card in soup.select("[data-sku], [data-product-id], .sr-product-item, .product-card, .fg-product-card"):
        sku_val = card.get("data-sku") or card.get("data-product-id") or ""
        txt = card.get_text(" ", strip=True)
        if not sku_val:
            m_sku = re.search(r"(?:Part\s*#|Item\s*#|SKU)\s*[:#]?\s*([A-Z0-9-]{4,20})", txt, re.I)
            if m_sku:
                sku_val = m_sku.group(1)
        m_price = re.search(r"\$(\d[\d,]*\.\d{2})", txt)
        title_el = card.select_one("a[href*='/product/'], h2, h3, .product-title")
        brand_el = card.select_one(".brand, .manufacturer, [data-brand]")
        if sku_val and m_price and title_el:
            href = title_el.get("href", "") if title_el.name == "a" else ""
            batch_candidates.append({
                "sku": sku_val,
                "mpn": sku_val,
                "brand": brand_el.get_text(strip=True) if brand_el else fallback_brand_hint,
                "title": title_el.get_text(" ", strip=True),
                "price": m_price.group(1),
                "url": href,
            })

    return batch_candidates


def harvest_ferguson_catalog_playwright(
    blocked: Set[str],
    max_pages_per_term: int = 4,
    inbound_per_unit: float = 0.35,
) -> List[Dict[str, Any]]:
    proxy_cfg = get_playwright_proxy()
    if not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
        logger.info(
            "Skipping Ferguson Playwright portal crawl: RESIDENTIAL_PROXY is not set "
            "(Akamai blocks Railway IP with HTTP 403 'Access Denied'). "
            "Proceeding straight to Keepa MRO discovery."
        )
        return []

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright not installed; skipping Ferguson storefront crawl.")
        return []

    dist_user, dist_pass = get_distributor_credentials()
    records: List[Dict[str, Any]] = []
    seen_skus: Set[str] = set()

    with sync_playwright() as p:
        launch_kwargs: Dict[str, Any] = {
            "headless": True,
            "args": [
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-http2",
                "--disable-blink-features=AutomationControlled",
            ],
        }
        if proxy_cfg:
            launch_kwargs["proxy"] = proxy_cfg
            logger.info("Routing Ferguson Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

        browser = p.chromium.launch(**launch_kwargs)
        ctx = browser.new_context(
            user_agent=HEADERS["User-Agent"],
            viewport={"width": 1366, "height": 900},
            locale="en-US",
            ignore_https_errors=True,
        )
        ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
        page = ctx.new_page()

        captured_items: List[Dict[str, Any]] = []

        def on_response(resp):
            try:
                if resp.status != 200:
                    return
                ct = resp.headers.get("content-type", "").lower()
                if "json" not in ct:
                    return
                u = resp.url.lower()
                if not any(k in u for k in ("search", "product", "catalog", "plp", "sku", "items", "graphql")):
                    return
                captured_items.extend(extract_products_recursive(resp.json()))
            except Exception:
                pass

        page.on("response", on_response)

        try:
            logger.info("Initializing Ferguson Chromium session (HTTP/1.1 mode)...")
            page.goto(BASE_URL, wait_until="domcontentloaded", timeout=45000)
            page.wait_for_timeout(2500)

            if dist_user and dist_pass:
                logger.info(f"Signing into Ferguson B2B portal as {dist_user}...")
                page.goto(LOGIN_URL, wait_until="domcontentloaded", timeout=45000)
                page.wait_for_timeout(2000)

                user_input = page.locator(
                    "input[type='email']:visible, input[name*='user' i]:visible, input[name*='email' i]:visible, input[id*='user' i]:visible, input[id*='email' i]:visible"
                ).first
                if user_input.count() > 0:
                    user_input.fill(dist_user, timeout=10000)
                    next_btn = page.locator("button:has-text('Next'):visible, button:has-text('Continue'):visible, button[type='submit']:visible").first
                    if next_btn.count() > 0:
                        next_btn.click()
                        page.wait_for_timeout(1500)

                    pwd_input = page.locator("input[type='password']:visible").first
                    if pwd_input.count() > 0:
                        pwd_input.fill(dist_pass, timeout=10000)
                        submit_btn = page.locator("button:has-text('Sign In'):visible, button:has-text('Log In'):visible, button[type='submit']:visible").first
                        submit_btn.click()
                        page.wait_for_timeout(4500)

                html_low = page.content().lower()
                if any(tok in html_low for tok in ("sign out", "log out", "my account", "branch", "account #")):
                    logger.info(f"Ferguson B2B trade session verified ({dist_user})—contract pricing unlocked.")
                else:
                    logger.warning("Ferguson login did not confirm sign-out token; continuing with storefront session.")

            for cat_url in FERGUSON_CATEGORY_URLS:
                try:
                    captured_items.clear()
                    page.goto(cat_url, wait_until="domcontentloaded", timeout=30000)
                    page.wait_for_timeout(2500)
                    cands = list(captured_items) or extract_page_candidates(page.content(), cat_url.split("/")[-1])
                    for item in cands:
                        rec = parse_ferguson_json_item(item, blocked, seen_skus, inbound_per_unit=inbound_per_unit)
                        if rec:
                            records.append(rec)
                except Exception as nav_err:
                    logger.warning("Navigation error on %s: %s", cat_url, nav_err)
                    continue

            for term in FERGUSON_SEARCH_TERMS:
                term_hits = 0
                for page_num in range(1, max_pages_per_term + 1):
                    captured_items.clear()
                    offset = (page_num - 1) * 24
                    search_url = f"{BASE_URL}/search?searchTerm={urllib.parse.quote_plus(term)}"
                    if page_num > 1:
                        search_url += f"&offset={offset}&page={page_num}"

                    try:
                        page.goto(search_url, wait_until="domcontentloaded", timeout=35000)
                        page.wait_for_timeout(2800)
                    except Exception as nav_err:
                        logger.warning("Navigation error on %s page %d: %s", search_url, page_num, nav_err)
                        break

                    if not captured_items and page_num == 1:
                        search_box = page.locator(
                            "input[type='search']:visible, input[placeholder*='Search' i]:visible, input[aria-label*='Search' i]:visible"
                        ).first
                        if search_box.count() > 0:
                            try:
                                search_box.click(timeout=5000)
                                search_box.fill(term, timeout=5000)
                                page.keyboard.press("Enter")
                                page.wait_for_timeout(2800)
                            except Exception:
                                pass

                    batch_candidates = list(captured_items) or extract_page_candidates(page.content(), term.split()[0])
                    if not batch_candidates:
                        break

                    new_on_page = 0
                    for item in batch_candidates:
                        rec = parse_ferguson_json_item(item, blocked, seen_skus, inbound_per_unit=inbound_per_unit)
                        if rec:
                            records.append(rec)
                            term_hits += 1
                            new_on_page += 1

                    if new_on_page == 0:
                        break
                    time.sleep(0.4)

                if term_hits > 0:
                    logger.info(f"  [FERGUSON] '{term}' -> +{term_hits} clean SKUs (total={len(records):,})")
        except Exception as exc:
            logger.warning(f"Ferguson Playwright crawl notice: {exc}")
        finally:
            browser.close()

    logger.info(f"Ferguson B2B storefront harvested {len(records):,} IP-clean SKUs.")
    return records


def save_normalized_catalog(new_records: List[Dict[str, Any]]) -> Tuple[int, bool]:
    """
    Merges new Ferguson records with any existing `ferguson_normalized.parquet` and writes
    canonical `Ferguson_Catalog.csv` and `indexed/ferguson_normalized.csv/.parquet`.
    """
    if not new_records:
        return 0, False
    df_new = pd.DataFrame(new_records)
    dfs = [df_new]
    if NORM_PQ.exists():
        try:
            old_df = pd.read_parquet(NORM_PQ)
            if "ferguson_sku" in old_df.columns or "mpn_clean" in old_df.columns:
                dfs.append(old_df)
        except Exception:
            pass
    df = pd.concat(dfs, ignore_index=True)
    if "ferguson_sku" in df.columns:
        df = df.drop_duplicates(subset=["ferguson_sku"], keep="first")
    elif "mpn_clean" in df.columns:
        df = df.drop_duplicates(subset=["brand", "mpn_clean"], keep="first")

    df.to_csv(OUT_CSV, index=False)
    shutil.copy2(OUT_CSV, INDEXED_CSV)
    df.to_csv(NORM_CSV, index=False)
    try:
        df.to_parquet(NORM_PQ, index=False)
    except Exception as exc:
        logger.warning(f"Could not write {NORM_PQ}: {exc}")

    enq = enqueue_to_sqlite(df_new.to_dict(orient="records"))
    has_upcs = bool(
        "upc" in df.columns and df["upc"].fillna("").astype(str).str.strip().str.len().ge(11).any()
    )
    logger.info(
        f"Exported {len(df):,} Ferguson SKUs -> {NORM_PQ} & {INDEXED_CSV} "
        f"(enqueued {enq:,} new | has_upcs={has_upcs})."
    )
    return len(df), has_upcs


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    if not records or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS catalog_ingest_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            vendor TEXT NOT NULL,
            gtin14 TEXT NOT NULL,
            raw_upc TEXT,
            mpn TEXT,
            title TEXT,
            wholesale_cost REAL DEFAULT 0,
            pack_qty INTEGER DEFAULT 1,
            direct_url TEXT,
            asin TEXT DEFAULT '',
            spapi_checked INTEGER DEFAULT 0,
            keepa_checked INTEGER DEFAULT 0,
            created_at TEXT,
            updated_at TEXT,
            UNIQUE(vendor, gtin14)
        )
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    inserted = 0
    for r in records:
        mpn = str(r.get("mpn") or r.get("ferguson_sku") or "").strip().upper()
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "FERGUSON",
            gtin14,
            raw_upc,
            mpn,
            clean_title(r.get("title"))[:180],
            round(float(r["wholesale_cost"]), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount

    conn.commit()
    conn.close()
    return inserted


def keepa_request_with_retry(
    method: str,
    url: str,
    params: Dict[str, Any],
    json_body: Optional[Dict[str, Any]] = None,
    max_retries: int = 15,
) -> Dict[str, Any]:
    for attempt in range(1, max_retries + 1):
        yield_if_catalog_priority(logger)
        try:
            if method == "POST":
                resp = requests.post(
                    url,
                    params=params,
                    json=json_body,
                    headers={"Content-Type": "application/json"},
                    timeout=50,
                )
            else:
                resp = requests.get(url, params=params, timeout=40)
        except Exception as exc:
            logger.warning(f"Keepa network error ({exc}); retrying in 8s...")
            time.sleep(8)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                err_data = resp.json()
                refill_ms = int(err_data.get("refillIn") or 0)
                if refill_ms > 0:
                    wait_sec = max(20, int(refill_ms / 1000) + 6)
            except Exception:
                pass
            logger.info(f"[KEEPA-429] Token bucket empty ({attempt}/{max_retries}). Waiting {wait_sec}s...")
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()

        tokens_left = data.get("tokensLeft")
        if isinstance(tokens_left, (int, float)) and tokens_left <= 5:
            logger.info(f"[KEEPA-PACE] tokensLeft={tokens_left}; sleeping 15s...")
            time.sleep(15)

        return data

    raise RuntimeError("Keepa API rate limit (429) persisted after max retries.")


def query_keepa_finder(brands: List[str], per_page: int = 100, page: int = 0) -> List[str]:
    if not KEEPA_API_KEY:
        logger.warning("KEEPA_API_KEY is not set; skipping Keepa Product Finder.")
        return []

    selection = {
        "productType": [0],
        "brand": brands[:50],
        "current_BUY_BOX_SHIPPING_gte": 1350,
        "offerCountFBA_lte": 8,
        "current_COUNT_NEW_gte": 2,
        "buyBoxIsAmazon": False,
        "salesRankDrops30_gte": 12,
        "sort": [["salesRankDrops30", "desc"]],
        "perPage": max(50, min(per_page, 100)),
        "page": page,
    }

    try:
        data = keepa_request_with_retry(
            "POST",
            "https://api.keepa.com/query",
            params={"key": KEEPA_API_KEY, "domain": 1},
            json_body=selection,
        )
        asin_list = data.get("asinList") or []
        logger.info(
            f"[KEEPA-FINDER] Matched {data.get('totalResults', len(asin_list))} total ASINs "
            f"(fetched {len(asin_list)} on page {page} | tokensLeft={data.get('tokensLeft')})"
        )
        return [str(a).strip().upper() for a in asin_list if a]
    except Exception as exc:
        logger.warning(f"Keepa Product Finder query failed: {exc}")
        return []


def fetch_keepa_batch(asins: List[str], batch_idx: int, total_batches: int) -> List[Dict[str, Any]]:
    if not KEEPA_API_KEY or not asins:
        return []
    params = {
        "key": KEEPA_API_KEY,
        "domain": 1,
        "asin": ",".join(asins),
        "stats": 90,
        "history": 0,
    }
    try:
        payload = keepa_request_with_retry("GET", "https://api.keepa.com/product", params=params)
        products = payload.get("products") or []
        logger.info(
            f"[KEEPA-PRODUCT] Hydrated batch {batch_idx}/{total_batches} ({len(asins)} ASINs) | "
            f"tokensLeft={payload.get('tokensLeft')}"
        )
        return products
    except Exception as exc:
        logger.warning(f"Keepa product batch {batch_idx} failed: {exc}")
        return []


def save_candidates_to_sqlite(
    qualified: List[Dict[str, Any]],
    catalog_lookup: Dict[str, float],
) -> Tuple[int, List[Dict[str, Any]], List[Dict[str, Any]]]:
    if not qualified or not os.path.exists(DB_PATH):
        return 0, [], []

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cc_cols = {r[1] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}

    now_iso = datetime.now(timezone.utc).isoformat()
    verified_promoted: List[Dict[str, Any]] = []
    normalized_export: List[Dict[str, Any]] = []
    saved_cc = 0

    for item in qualified:
        mpn_key = re.sub(r"[^A-Z0-9]", "", str(item.get("mpn") or "").upper())
        upc_key = normalize_upc(item.get("upc"))
        real_cost = catalog_lookup.get(upc_key) or catalog_lookup.get(mpn_key) or 0.0
        has_real_price = real_cost > 0.25

        bb = item["buy_box_price"]
        ref_fee = round(bb * item["referral_pct"], 2)
        fba_fee = item["fba_fee"]
        landed = round(real_cost * item["pack_count"], 2) if has_real_price else round(bb * 0.48, 2)
        cogs_ratio = landed / bb if bb > 0 else 0.0
        net_profit = round(bb - ref_fee - fba_fee - landed, 2)
        roi_pct = round((net_profit / max(0.01, landed)) * 100.0, 1)
        vel = int(item["monthly_velocity"])
        our_share = max(1, round(vel / float(max(2, item["competitive_fba"] + 1))))
        your_pool = round(our_share * net_profit, 2)
        order_tag = "[HAS UPC]" if upc_key else "[ORDER BY MPN]"

        qualifies_for_sheet = (
            vel >= int(MIN_VERIFIED_VELOCITY)
            and net_profit >= float(MIN_VERIFIED_NET_PROFIT)
            and your_pool >= float(MIN_VERIFIED_PROFIT_POOL)
            and roi_pct >= 25.0
        )

        if qualifies_for_sheet:
            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "QUARANTINED_PACK_CHECK"
                conf_tier = "[QUARANTINED — SUB-15% COGS]"
            else:
                lead_status = "ACTIVE" if (has_real_price and roi_pct <= 150.0) else "MANUAL_REVIEW"
                conf_tier = "[VERIFIED WHOLESALE]" if has_real_price else "[KEEPA MRO DISCOVERY]"

            cost_note = (
                f"Verified Ferguson Catalog COGS ${landed:.2f}"
                if has_real_price
                else f"Est. Wholesale COGS ${landed:.2f} (Verify Ferguson Trade Quote)"
            )

            item = dict(item)
            item["wholesale_cost"] = landed
            item["net_profit"] = net_profit
            item["roi_pct"] = roi_pct
            item["monthly_profit_pool"] = round(vel * net_profit, 2)
            item["status"] = lead_status
            item["confidence_tier"] = conf_tier

            if lead_status != "QUARANTINED_PACK_CHECK":
                verified_promoted.append(item)

            normalized_export.append({
                "vendor": "FERGUSON",
                "brand": item["brand"],
                "sku": item.get("mpn") or item["asin"],
                "mpn": item.get("mpn") or item["asin"],
                "mpn_clean": mpn_key or item["asin"],
                "clean_mpn": mpn_key or item["asin"],
                "ferguson_sku": item.get("mpn") or item["asin"],
                "upc": upc_key,
                "upc_gtin14": upc_key.zfill(14) if upc_key else "",
                "gtin14": upc_key.zfill(14) if upc_key else "",
                "order_method": "HAS_UPC" if upc_key else "ORDER_BY_MPN",
                "title": item["title"][:180],
                "wholesale_cost": landed,
                "unit_cost": round(landed / max(1, item["pack_count"]), 4),
                "case_cost": landed,
                "uom": "EA",
                "pack_qty": item["pack_count"],
                "case_qty": item["pack_count"],
                "in_stock": "YES",
                "direct_url": item["direct_url"],
            })

            upsert_verified_deal_safe(conn, {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "vendor": "FERGUSON",
                "confidence_tier": conf_tier,
                "mpn": item.get("mpn", ""),
                "upc": item.get("upc", ""),
                "wholesale_cost": landed,
                "buy_box_price": bb,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "roi_percent": roi_pct,
                "monthly_velocity": vel,
                "monthly_profit_pool": item["monthly_profit_pool"],
                "sales_rank": item["sales_rank"],
                "notes": f"{order_tag} {cost_note} ({roi_pct:.1f}% ROI) | Your Pool ${your_pool:.2f}/mo | {item['direct_url']}",
                "direct_url": item["direct_url"],
                "status": lead_status,
                "created_at": now_iso,
                "updated_at": now_iso,
            })

        if cc_cols:
            cc_map = {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "upc": item.get("upc", ""),
                "mpn": item.get("mpn", ""),
                "sales_rank": item["sales_rank"],
                "drops_90": item["drops_90"],
                "monthly_sold": item["monthly_velocity"],
                "avg90_bb": item["avg90_bb"],
                "current_bb": item["buy_box_price"],
                "referral_pct": item["referral_pct"],
                "fba_fee": item["fba_fee"],
                "status": "ACTIVE" if (has_real_price and cogs_ratio >= MIN_VERIFIED_COGS_RATIO) else ("MANUAL_REVIEW" if qualifies_for_sheet else "UNMAPPED_CANDIDATE"),
                "num_sellers": item["total_sellers"],
                "amazon_pack_qty": item["pack_count"],
                "wholesale_cost": landed,
                "matched_vendor": "FERGUSON" if qualifies_for_sheet else "",
                "last_evaluated": now_iso,
            }
            use_cc = [c for c in cc_cols if c in cc_map]
            col_cc = ", ".join(use_cc)
            q_cc = ", ".join("?" for _ in use_cc)
            cur.execute(
                f"INSERT OR REPLACE INTO candidate_cache ({col_cc}) VALUES ({q_cc})",
                [cc_map[c] for c in use_cc],
            )
            saved_cc += 1

    conn.commit()
    conn.close()
    return saved_cc, verified_promoted, normalized_export


def evaluate_products(
    raw_products: List[Dict[str, Any]],
    blocked_brands: Set[str],
    target_roi: float,
    inbound_per_unit: float,
    seen_asins: Set[str],
) -> List[Dict[str, Any]]:
    qualified: List[Dict[str, Any]] = []

    for prod in raw_products:
        asin = str(prod.get("asin") or "").strip().upper()
        if not asin:
            continue

        seen_asins.add(asin)
        brand = str(prod.get("brand") or "").strip()
        if not brand or is_blocked(brand, blocked_brands):
            continue

        pkg_weight_g = prod.get("packageWeight") or prod.get("itemWeight") or 0
        if pkg_weight_g and (pkg_weight_g / 453.592) > 10.0:
            continue

        stats = prod.get("stats") or {}
        current = stats.get("current") or []
        avg90 = stats.get("avg90") or []

        bb_cents = next(
            (current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0),
            0,
        )
        avg90_cents = next(
            (avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0),
            bb_cents,
        )
        bsr = current[3] if len(current) > 3 and current[3] and current[3] > 0 else 0

        bb_curr = round(bb_cents / 100.0, 2)
        bb_90 = round(avg90_cents / 100.0, 2)
        bb = min(bb_curr, bb_90) if bb_90 > 0 else bb_curr
        if bb < 13.50:
            continue

        fba = max(0, int(stats.get("offerCountFBA") or 0))
        fbm = max(0, int(stats.get("offerCountFBM") or 0))
        total_sellers = max(
            fba + fbm,
            int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0),
        )
        if total_sellers < 2:
            continue
        if not ((fba == 0 and fbm >= 2) or (1 <= fba <= 8)):
            continue

        drops_90 = int(stats.get("salesRankDrops90") or 0)
        vel = int(prod.get("monthlySold") or 0)
        if vel <= 0:
            vel = max(1, round((drops_90 / 3.0) * 1.15))
        if vel < int(MIN_VERIFIED_VELOCITY):
            continue

        our_share = round(vel / (fba + 1), 1)
        if our_share < 8.0:
            continue

        ref_pct = 0.15
        ref_fee = round(bb * ref_pct, 2)
        fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
        base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
        surcharge_35 = round(base_fba * 0.035, 2)
        sub15_fee = 0.38 if bb < 15.0 else 0.0
        fba_fee = round(base_fba + surcharge_35 + sub15_fee, 2)

        net_payout = round(bb - ref_fee - fba_fee, 2)
        if net_payout <= 0:
            continue

        roi_mult = 1.0 + (target_roi / 100.0)
        max_landed_cogs = round(net_payout / roi_mult, 2)
        if max_landed_cogs <= 1.5:
            continue

        min_net_profit = round(net_payout - max_landed_cogs, 2)
        if min_net_profit < float(MIN_VERIFIED_NET_PROFIT):
            continue

        roi_pct = round((min_net_profit / max_landed_cogs) * 100.0, 2)
        monthly_pool = round(vel * min_net_profit, 2)
        our_monthly_profit = round(our_share * min_net_profit, 2)
        if our_monthly_profit < float(MIN_VERIFIED_PROFIT_POOL):
            continue

        title = clean_title(prod.get("title") or "")
        amz_pack = extract_pack_count(title)
        max_unit_cost_before_inbound = round(max(0.01, (max_landed_cogs / amz_pack) - inbound_per_unit), 2)

        upc = ""
        for field in ("upcList", "eanList"):
            for c in prod.get(field) or []:
                nc = normalize_upc(c)
                if nc:
                    upc = nc
                    break
            if upc:
                break

        mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
        lookup_term = mpn or upc or title[:45]
        ferguson_search_url = f"https://www.ferguson.com/search?searchTerm={urllib.parse.quote_plus(lookup_term)}"
        order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"

        qualified.append({
            "asin": asin,
            "title": title,
            "brand": norm_brand(brand),
            "pack_count": amz_pack,
            "monthly_velocity": vel,
            "drops_90": drops_90,
            "competitive_fba": fba,
            "total_sellers": total_sellers,
            "sales_rank": int(bsr),
            "buy_box_price": bb,
            "avg90_bb": bb_90,
            "wholesale_cost": max_landed_cogs,
            "vendor_unit_cost": max_unit_cost_before_inbound,
            "net_profit": min_net_profit,
            "roi_pct": roi_pct,
            "monthly_profit_pool": monthly_pool,
            "referral_pct": ref_pct,
            "fba_fee": fba_fee,
            "vendor": "FERGUSON",
            "mpn": mpn,
            "upc": upc,
            "direct_url": ferguson_search_url,
            "notes": (
                f"{order_tag} TARGET FERGUSON BUY <= ${max_unit_cost_before_inbound:.2f}/u (x{amz_pack}-pk = ${max_landed_cogs:.2f} Max COGS) | "
                f"UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {ferguson_search_url}"
            ),
        })

    return qualified


def push_to_sheets(verified_leads: List[Dict[str, Any]]) -> None:
    if not verified_leads or not WEBHOOK_URL:
        return
    sheet_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(sheet_lock, fcntl.LOCK_EX)
        for i in range(0, len(verified_leads), 40):
            chunk = verified_leads[i : i + 40]
            is_last = (i + 40) >= len(verified_leads)
            for attempt in range(1, 6):
                try:
                    resp = requests.post(
                        WEBHOOK_URL,
                        json={
                            "action": "APPEND_LEADS",
                            "preserve_formulas": True,
                            "preserve_tab_order": True,
                            "sort_ungated_roi": is_last,
                            "leads": chunk,
                            "skip_sync": not is_last,
                        },
                        timeout=180,
                    )
                    if resp.status_code == 200 and resp.text.strip().startswith("{"):
                        logger.info(f"[POST] Batch {i // 40 + 1}: {resp.text[:160]}")
                        break
                except Exception:
                    pass
                time.sleep(6 * attempt)
            time.sleep(2.0)
    finally:
        try:
            fcntl.flock(sheet_lock, fcntl.LOCK_UN)
            sheet_lock.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Ferguson B2B Catalog Scraper + Keepa Finder v3.7")
    parser.add_argument("--brands", type=str, default=",".join(DEFAULT_FERGUSON_BRANDS))
    parser.add_argument("--max-pages", type=int, default=4, help="Max storefront search pages per Ferguson keyword")
    parser.add_argument("--per-page", type=int, default=100)
    parser.add_argument("--pages", type=int, default=3)
    parser.add_argument("--target-roi", type=float, default=25.0)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--include-seen", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue to SQLite (skip Keepa/matcher/sheet sync)")
    parser.add_argument("--run-upc-hunter", action="store_true", help="Run multipack_reverse_upc_hunter.py --vendors Ferguson")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another FergusonScraper run is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked_brands = load_blocked_brands()

        catalog_lookup: Dict[str, float] = {}
        has_any_upc = False
        if NORM_PQ.exists():
            try:
                old_pq = pd.read_parquet(NORM_PQ)
                for _, row in old_pq.iterrows():
                    u = normalize_upc(row.get("upc") or row.get("upc_gtin14"))
                    m = re.sub(r"[^A-Z0-9]", "", str(row.get("mpn_clean") or row.get("mpn") or "").upper())
                    c = float(row.get("unit_cost") or row.get("wholesale_cost") or 0)
                    if c > 0.25:
                        if u:
                            catalog_lookup[u] = c
                            has_any_upc = True
                        if m:
                            catalog_lookup[m] = c
                logger.info(f"Loaded {len(old_pq):,} existing Ferguson SKUs from {NORM_PQ.name}.")
            except Exception as exc:
                logger.warning(f"Could not read existing {NORM_PQ}: {exc}")

        cat_records = harvest_ferguson_catalog_playwright(
            blocked=blocked_brands,
            max_pages_per_term=args.max_pages,
            inbound_per_unit=args.inbound_per_unit,
        )

        for r in cat_records:
            if r.get("upc"):
                catalog_lookup[r["upc"]] = float(r["unit_cost"])
                has_any_upc = True
            mpn_clean = re.sub(r"[^A-Z0-9]", "", str(r.get("mpn") or "").upper())
            if mpn_clean:
                catalog_lookup[mpn_clean] = float(r["unit_cost"])

        if cat_records and not args.dry_run:
            _, upc_flag = save_normalized_catalog(cat_records)
            has_any_upc = has_any_upc or upc_flag
            if args.skip_pipeline:
                logger.info("--skip-pipeline enabled; exiting after enqueue.")
                return
        elif not cat_records:
            if args.skip_pipeline:
                logger.info("0 SKUs harvested and --skip-pipeline enabled; exiting.")
                return
            logger.info("Ferguson portal skipped/0 SKUs — proceeding directly to Ferguson Keepa MRO Discovery...")

        brands = [b.strip() for b in args.brands.split(",") if b.strip() and not is_blocked(b, blocked_brands)]
        seen_asins = set() if args.include_seen else load_seen_asins()

        candidate_asins: List[str] = []
        for page in range(max(1, args.pages)):
            page_asins = query_keepa_finder(brands, per_page=args.per_page, page=page)
            if not page_asins:
                break
            candidate_asins.extend(page_asins)
            if len(page_asins) < args.per_page:
                break

        candidate_asins = list(dict.fromkeys(candidate_asins))
        new_asins = [a for a in candidate_asins if a not in seen_asins]
        logger.info(f"[FUNNEL] Candidate ASINs: {len(candidate_asins)} | New unreviewed ASINs: {len(new_asins)}")

        verified_to_push: List[Dict[str, Any]] = []
        keepa_normalized_export: List[Dict[str, Any]] = []
        total_batches = (len(new_asins) + 24) // 25

        for idx in range(0, len(new_asins), 25):
            batch = new_asins[idx : idx + 25]
            batch_num = idx // 25 + 1
            raw_products = fetch_keepa_batch(batch, batch_num, total_batches)
            batch_qualified = evaluate_products(
                raw_products,
                blocked_brands=blocked_brands,
                target_roi=args.target_roi,
                inbound_per_unit=args.inbound_per_unit,
                seen_asins=seen_asins,
            )

            if not args.dry_run:
                save_seen_asins(seen_asins)
                if batch_qualified:
                    _, promoted, norm_recs = save_candidates_to_sqlite(batch_qualified, catalog_lookup)
                    verified_to_push.extend(promoted)
                    keepa_normalized_export.extend(norm_recs)

            time.sleep(2.5)

        if keepa_normalized_export and not args.dry_run:
            _, k_upc_flag = save_normalized_catalog(keepa_normalized_export)
            has_any_upc = has_any_upc or k_upc_flag

        if verified_to_push and not args.dry_run:
            push_to_sheets(verified_to_push)
            logger.info(f"Pushed {len(verified_to_push)} Ferguson MRO leads to Google Sheets.")

        if args.run_upc_hunter and args.run_pipeline and not args.dry_run and not args.skip_pipeline and (cat_records or keepa_normalized_export):
            hunter_script = ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"
            if hunter_script.exists():
                subprocess.run([sys.executable, str(hunter_script), "--vendors", "Ferguson"], check=False)

        if args.run_pipeline and not args.dry_run and not args.skip_pipeline and (len(cat_records) > 0 or len(verified_to_push) > 0 or len(keepa_normalized_export) > 0):
            pipeline_cmds: List[List[str]] = []
            if has_any_upc:
                pipeline_cmds.append([
                    sys.executable,
                    str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                    "--vendors", "FERGUSON",
                    "--max-rows", "8500",
                ])
            pipeline_cmds.extend([
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
            ])
            for cmd in pipeline_cmds:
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
