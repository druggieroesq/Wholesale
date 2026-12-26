#!/usr/bin/env python3
"""
tools/scrape_prime_national.py (v3.7 — Safe Upsert + Word-Boundary Blocklist + --run-pipeline Fix)
----------------------------------------------------------------------------------------------------
Upgrades in v3.7:
- Replaces `INSERT OR REPLACE INTO verified_deals` with `upsert_verified_deal_safe()`
  preserving terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on normalized brand only.
- Strictly gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`,
  `push_full_backlog_to_sheet.py`, and `multipack_reverse_upc_hunter.py` behind explicit `--run-pipeline`.
- Checks vendor-specific `PRIME_NATIONAL_USER` / `PRIME_NATIONAL_PASS` first before falling back
  to shared `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`.
- Guards Parquet merge against legacy rows missing `mpn` / `title` columns.
- Preserves v3.5 MPN-first `order_method`, `COGS / Buy Box >= 15%` guard, `clean_title()`,
  13->12 EAN->UPC normalization, and `RESIDENTIAL_PROXY` support.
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

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] PrimeNationalScraper: %(message)s",
)
logger = logging.getLogger("PrimeNationalScraper")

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

OUT_CSV = INCOMING_DIR / "Prime_National_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Prime_National_Catalog.csv"
NORM_CSV = INDEXED_DIR / "prime_national_normalized.csv"
NORM_PQ = INDEXED_DIR / "prime_national_normalized.parquet"
SEEN_ASINS_FILE = DATA_DIR / "prime_national_keepa_seen_asins.json"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
SCRAPER_LOCK = Path("/tmp/scrape_prime_national.lock")

BASE_URL = "https://www.primenationaldistribution.com"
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

PRIME_CATEGORY_URLS = [
    f"{BASE_URL}/janitorial-sanitation",
    f"{BASE_URL}/office-supplies",
    f"{BASE_URL}/breakroom-supplies",
    f"{BASE_URL}/paper-products",
    f"{BASE_URL}/cleaning-chemicals",
    f"{BASE_URL}/packaging-shipping",
    f"{BASE_URL}/safety-supplies",
    f"{BASE_URL}/ink-toner",
]

PRIME_SEARCH_TERMS = [
    "kimberly clark",
    "georgia pacific",
    "tork towel",
    "purell sanitizer",
    "fellowes",
    "swingline",
    "smead folder",
    "pendaflex",
    "sharpie",
    "post-it",
    "scotch tape",
    "avery label",
    "duracell",
    "energizer",
    "clorox wipes",
    "lysol",
    "simple green",
    "gojo",
    "rubbermaid commercial",
    "bounty paper",
    "cascade",
    "dawn dish",
    "glad trash",
    "ziploc",
]

DEFAULT_BRANDS = [
    "Kimberly-Clark Professional",
    "Georgia-Pacific",
    "Tork",
    "Fellowes",
    "Purell",
    "Hammermill",
    "Swingline",
    "Smead",
    "Pendaflex",
    "Sanford",
    "Avery",
    "Scotch",
    "Post-it",
    "Sharpie",
    "GOJO",
    "Rubbermaid Commercial",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific PRIME_NATIONAL_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("PRIME_NATIONAL_USER", "PRIME_NATIONAL_EMAIL")
    pwd = first("PRIME_NATIONAL_PASS", "PRIME_NATIONAL_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")
    return user, pwd


def get_playwright_proxy() -> Optional[Dict[str, str]]:
    """Parses RESIDENTIAL_PROXY (or PLAYWRIGHT_PROXY) into Playwright's dict format."""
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
    if not b or b in ("PRIME NATIONAL", "UNKNOWN", "GENERIC", "NA") or b in blocked:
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
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case|ream)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 144:
            return val
    return 1


def parse_price_val(val: Any) -> float:
    if isinstance(val, (int, float)):
        return float(val) if float(val) > 0 else 0.0
    if isinstance(val, dict):
        for k in ("customerPrice", "yourPrice", "unitPrice", "listPrice", "price", "value", "amount"):
            if val.get(k) is not None:
                v = parse_price_val(val[k])
                if v > 0:
                    return v
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(val or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def extract_json_items(payload: Any, blocked: Set[str], seen_skus: Set[str], inbound_per_unit: float) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []

    def _walk(node: Any, depth: int = 0) -> None:
        if depth > 8:
            return
        if isinstance(node, list):
            for x in node:
                _walk(x, depth + 1)
            return
        if not isinstance(node, dict):
            return

        sku_raw = node.get("sku") or node.get("itemNumber") or node.get("mpn") or node.get("partNumber") or node.get("id")
        title_raw = node.get("title") or node.get("name") or node.get("description")
        price_raw = node.get("customerPrice") or node.get("yourPrice") or node.get("price") or node.get("unitPrice")
        if sku_raw and title_raw and price_raw is not None:
            sku = str(sku_raw).strip().upper()
            title = clean_title(title_raw)
            brand = str(node.get("brand") or node.get("manufacturer") or (title.split()[0] if title else "")).strip()
            raw_price = parse_price_val(price_raw)
            if sku and sku not in seen_skus and title and not is_blocked(brand, blocked) and 0.50 <= raw_price <= 1500.0:
                upc = normalize_upc(node.get("upc") or node.get("gtin") or "")
                pack_qty = extract_pack_count(title)
                unit_cogs = round((raw_price / pack_qty) + inbound_per_unit, 2)
                mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku)
                raw_url = str(node.get("url") or node.get("pdpUrl") or "").strip()
                direct_url = (
                    raw_url if raw_url.startswith("http")
                    else f"{BASE_URL}{raw_url}" if raw_url.startswith("/")
                    else f"{BASE_URL}/search.aspx?q={urllib.parse.quote_plus(sku)}"
                )
                seen_skus.add(sku)
                out.append({
                    "vendor": "PRIME NATIONAL",
                    "brand": norm_brand(brand),
                    "sku": sku,
                    "mpn": sku,
                    "mpn_clean": mpn_alnum,
                    "clean_mpn": mpn_alnum,
                    "upc": upc,
                    "upc_gtin14": upc.zfill(14) if upc else "",
                    "gtin14": upc.zfill(14) if upc else "",
                    "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
                    "title": title[:180],
                    "wholesale_cost": unit_cogs,
                    "unit_cost": unit_cogs,
                    "case_cost": round(raw_price, 2),
                    "uom": "EA",
                    "pack_qty": pack_qty,
                    "case_qty": pack_qty,
                    "in_stock": "YES",
                    "direct_url": direct_url,
                })

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return out


def parse_dom_cards(html: str, fallback_brand: str, blocked: Set[str], seen_skus: Set[str], inbound_per_unit: float) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []
    soup = BeautifulSoup(html, "html.parser")
    for sc in soup.find_all("script"):
        stxt = sc.string or ""
        if "itemNumber" in stxt or "customerPrice" in stxt:
            for m_obj in re.finditer(r"\{[^{}]{40,1400}\}", stxt):
                try:
                    found.extend(extract_json_items(json.loads(m_obj.group(0)), blocked, seen_skus, inbound_per_unit))
                except Exception:
                    pass

    cards = soup.select("[data-sku], .product-item, .product-card, .search-result-item, tr.product-row, [class*='product']")
    for card in cards:
        txt = card.get_text(" ", strip=True)
        if len(txt) < 12 or len(txt) > 750:
            continue
        sku = str(card.get("data-sku") or "").strip().upper()
        if not sku:
            m_sku = re.search(r"(?:Item|SKU|Part|Mfr)\s*#?\s*[:#]?\s*([A-Z0-9-]{4,24})", txt, re.I)
            if m_sku:
                sku = m_sku.group(1).upper()
        if not sku or sku in seen_skus:
            continue

        m_price = re.search(r"\$(\d[\d,]*\.\d{2})", txt)
        title_el = card.select_one("a[href*='product'], a[href*='item'], h2, h3, .product-title, .item-title")
        brand_el = card.select_one(".brand, .manufacturer, [data-brand]")
        if not m_price or not title_el:
            continue

        title = clean_title(title_el.get_text(" ", strip=True))
        brand = brand_el.get_text(strip=True) if brand_el else fallback_brand
        if not title or is_blocked(brand, blocked):
            continue

        raw_price = float(m_price.group(1).replace(",", ""))
        if raw_price < 0.50 or raw_price > 1500.0:
            continue

        m_upc = re.search(r"\b(?:UPC|GTIN)\s*[:#]?\s*(\d{11,14})\b", txt, re.I)
        upc = normalize_upc(m_upc.group(1)) if m_upc else ""
        pack_qty = extract_pack_count(title)
        unit_cogs = round((raw_price / pack_qty) + inbound_per_unit, 2)
        mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku)

        href = title_el.get("href", "") if title_el.name == "a" else ""
        direct_url = (
            href if href.startswith("http")
            else f"{BASE_URL}{href}" if href.startswith("/")
            else f"{BASE_URL}/search.aspx?q={urllib.parse.quote_plus(sku)}"
        )

        seen_skus.add(sku)
        found.append({
            "vendor": "PRIME NATIONAL",
            "brand": norm_brand(brand),
            "sku": sku,
            "mpn": sku,
            "mpn_clean": mpn_alnum,
            "clean_mpn": mpn_alnum,
            "upc": upc,
            "upc_gtin14": upc.zfill(14) if upc else "",
            "gtin14": upc.zfill(14) if upc else "",
            "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
            "title": title[:180],
            "wholesale_cost": unit_cogs,
            "unit_cost": unit_cogs,
            "case_cost": round(raw_price, 2),
            "uom": "EA",
            "pack_qty": pack_qty,
            "case_qty": pack_qty,
            "in_stock": "YES",
            "direct_url": direct_url,
        })
    return found


def harvest_prime_national_playwright(
    blocked: Set[str],
    max_pages_per_term: int = 5,
    inbound_per_unit: float = 0.35,
) -> List[Dict[str, Any]]:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright not installed; skipping Prime National portal scrape.")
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
        proxy_cfg = get_playwright_proxy()
        if proxy_cfg:
            launch_kwargs["proxy"] = proxy_cfg
            logger.info("Routing Prime National Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

        browser = p.chromium.launch(**launch_kwargs)
        ctx = browser.new_context(
            user_agent=HEADERS["User-Agent"],
            viewport={"width": 1366, "height": 900},
            locale="en-US",
            ignore_https_errors=True,
        )
        ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
        page = ctx.new_page()

        def on_response(resp):
            try:
                ct = (resp.headers.get("content-type") or "").lower()
                if "json" not in ct or resp.status >= 400:
                    return
                u = resp.url.lower()
                if not any(k in u for k in ("search", "product", "catalog", "item", "price", "graphql")):
                    return
                extracted = extract_json_items(resp.json(), blocked, seen_skus, inbound_per_unit)
                if extracted:
                    records.extend(extracted)
                    logger.info(f"  [PRIME NATIONAL JSON] +{len(extracted)} SKUs from {resp.url[:70]} (total={len(records):,})")
            except Exception:
                pass

        page.on("response", on_response)

        try:
            logger.info("Initializing Prime National Chromium session (HTTP/1.1 mode)...")
            page.goto(BASE_URL, wait_until="domcontentloaded", timeout=45000)
            page.wait_for_timeout(3000)

            if dist_user and dist_pass:
                for login_path in ("/login.aspx", "/login", "/account/login", "/customer/account/login"):
                    try:
                        resp = page.goto(f"{BASE_URL}{login_path}", wait_until="domcontentloaded", timeout=30000)
                        if not resp or resp.status >= 400:
                            continue
                        page.wait_for_timeout(1500)
                        u_inp = page.locator("input[type='email']:visible, input[name*='user' i]:visible, input[name*='email' i]:visible").first
                        p_inp = page.locator("input[type='password']:visible").first
                        if u_inp.count() > 0 and p_inp.count() > 0:
                            u_inp.fill(dist_user, timeout=10000)
                            p_inp.fill(dist_pass, timeout=10000)
                            btn = page.locator("button[type='submit']:visible, input[type='submit']:visible").first
                            if btn.count() > 0:
                                btn.click(timeout=10000)
                                page.wait_for_timeout(4000)
                                logger.info(f"Prime National B2B login submitted ({dist_user}).")
                                break
                    except Exception:
                        continue

            for cat_url in PRIME_CATEGORY_URLS:
                for pg_num in range(1, min(max_pages_per_term, 4) + 1):
                    target_url = f"{cat_url}?page={pg_num}" if pg_num > 1 else cat_url
                    try:
                        page.goto(target_url, wait_until="domcontentloaded", timeout=30000)
                        page.wait_for_timeout(2200)
                    except Exception:
                        break
                    items = parse_dom_cards(page.content(), cat_url.split("/")[-1], blocked, seen_skus, inbound_per_unit)
                    records.extend(items)
                    if not items and pg_num > 1:
                        break

            for term in PRIME_SEARCH_TERMS:
                term_hits = 0
                for page_num in range(1, max_pages_per_term + 1):
                    search_url = f"{BASE_URL}/search.aspx?q={urllib.parse.quote_plus(term)}&page={page_num}"
                    try:
                        page.goto(search_url, wait_until="domcontentloaded", timeout=35000)
                        page.wait_for_timeout(2500)
                    except Exception:
                        break

                    items = parse_dom_cards(page.content(), term.split()[0], blocked, seen_skus, inbound_per_unit)
                    if not items and page_num == 1:
                        search_box = page.locator(
                            "input[type='search']:visible, input[placeholder*='Search' i]:visible, input[aria-label*='Search' i]:visible"
                        ).first
                        if search_box.count() > 0:
                            try:
                                search_box.click(timeout=6000)
                                search_box.fill(term, timeout=6000)
                                page.keyboard.press("Enter")
                                page.wait_for_timeout(3000)
                                items = parse_dom_cards(page.content(), term.split()[0], blocked, seen_skus, inbound_per_unit)
                            except Exception:
                                pass

                    records.extend(items)
                    term_hits += len(items)
                    if not items and page_num > 1:
                        break
                    time.sleep(0.4)

                if term_hits > 0:
                    logger.info(f"  [PRIME NATIONAL] '{term}' -> +{term_hits} clean SKUs (total={len(records):,})")
        except Exception as exc:
            logger.warning(f"Prime National Playwright crawl notice: {exc}")
        finally:
            browser.close()

    logger.info(f"Prime National portal harvested {len(records):,} IP-clean SKUs.")
    return records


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
        mpn = str(r.get("mpn") or "").strip().upper()
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "PRIME NATIONAL",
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
        fba_fee = round(base_fba + surcharge_35, 2)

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
        prime_search_url = f"{BASE_URL}/search.aspx?q={urllib.parse.quote_plus(lookup_term)}"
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
            "vendor": "PRIME NATIONAL",
            "mpn": mpn,
            "upc": upc,
            "direct_url": prime_search_url,
            "notes": (
                f"{order_tag} TARGET PRIME NATL BUY <= ${max_unit_cost_before_inbound:.2f}/u (x{amz_pack}-pk = ${max_landed_cogs:.2f} Max COGS) | "
                f"UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {prime_search_url}"
            ),
        })

    return qualified


def save_candidates_to_sqlite(
    qualified: List[Dict[str, Any]],
    catalog_lookup: Dict[str, float],
) -> Tuple[int, List[Dict[str, Any]]]:
    if not qualified or not os.path.exists(DB_PATH):
        return 0, []

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cc_cols = {r[1] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}

    now_iso = datetime.now(timezone.utc).isoformat()
    verified_promoted: List[Dict[str, Any]] = []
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
                f"Verified Prime National Catalog COGS ${landed:.2f}"
                if has_real_price
                else f"Est. Wholesale COGS ${landed:.2f} (Verify Prime National Quote)"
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

            upsert_verified_deal_safe(conn, {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "vendor": "PRIME NATIONAL",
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
                "matched_vendor": "PRIME NATIONAL" if qualifies_for_sheet else "",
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
    return saved_cc, verified_promoted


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
    parser = argparse.ArgumentParser(description="Prime National Full B2B Catalog Scraper + Keepa Finder v3.7")
    parser.add_argument("--brands", type=str, default=",".join(DEFAULT_BRANDS))
    parser.add_argument("--max-pages", type=int, default=5, help="Max storefront search pages per keyword")
    parser.add_argument("--per-page", type=int, default=100)
    parser.add_argument("--pages", type=int, default=3)
    parser.add_argument("--target-roi", type=float, default=25.0)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--include-seen", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue to SQLite (skip Keepa/matcher/sheet sync)")
    parser.add_argument("--run-upc-hunter", action="store_true", help="Chain multipack_reverse_upc_hunter.py --vendors 'Prime National'")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another PrimeNationalScraper run is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked_brands = load_blocked_brands()
        cat_records = harvest_prime_national_playwright(
            blocked=blocked_brands,
            max_pages_per_term=args.max_pages,
            inbound_per_unit=args.inbound_per_unit,
        )

        catalog_lookup: Dict[str, float] = {}
        has_any_upc = False
        for r in cat_records:
            if r.get("upc"):
                catalog_lookup[r["upc"]] = float(r["unit_cost"])
                has_any_upc = True
            mpn_clean = re.sub(r"[^A-Z0-9]", "", str(r.get("mpn") or "").upper())
            if mpn_clean:
                catalog_lookup[mpn_clean] = float(r["unit_cost"])

        if cat_records and not args.dry_run:
            df_new = pd.DataFrame(cat_records)
            dfs = [df_new]
            if NORM_PQ.exists():
                try:
                    old_df = pd.read_parquet(NORM_PQ)
                    if "mpn" in old_df.columns and "title" in old_df.columns:
                        dfs.append(old_df)
                except Exception:
                    pass
            df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["mpn", "title"], keep="first")
            df.to_csv(OUT_CSV, index=False)
            shutil.copy2(OUT_CSV, INDEXED_CSV)
            df.to_csv(NORM_CSV, index=False)
            try:
                df.to_parquet(NORM_PQ, index=False)
            except Exception:
                pass
            enq = enqueue_to_sqlite(df.to_dict(orient="records"))
            logger.info(
                f"Exported {len(df):,} Prime National SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} "
                f"(enqueued {enq:,} into queue | has_upcs={has_any_upc})."
            )
            if args.skip_pipeline:
                logger.info("--skip-pipeline enabled; exiting after enqueue.")
                return
        elif not cat_records:
            if args.skip_pipeline:
                logger.info("0 SKUs harvested and --skip-pipeline enabled; exiting.")
                return
            logger.info("Prime National portal blocked/0 SKUs — proceeding directly to Prime National Keepa MRO Discovery...")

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
                    _, promoted = save_candidates_to_sqlite(batch_qualified, catalog_lookup)
                    verified_to_push.extend(promoted)

            time.sleep(2.5)

        if verified_to_push and not args.dry_run:
            push_to_sheets(verified_to_push)
            logger.info(f"Pushed {len(verified_to_push)} Prime National MRO leads to Google Sheets.")

        if args.run_upc_hunter and args.run_pipeline and not args.dry_run and not args.skip_pipeline and cat_records:
            hunter_script = ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"
            if hunter_script.exists():
                subprocess.run([sys.executable, str(hunter_script), "--vendors", "Prime National"], check=False)

        if args.run_pipeline and not args.dry_run and not args.skip_pipeline and (len(cat_records) > 0 or len(verified_to_push) > 0):
            pipeline_cmds: List[List[str]] = []
            if has_any_upc:
                pipeline_cmds.append([
                    sys.executable,
                    str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                    "--vendors", "PRIME NATIONAL",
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
