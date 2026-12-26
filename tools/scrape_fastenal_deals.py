#!/usr/bin/env python3
"""
tools/scrape_fastenal_deals.py (v3.8 — Safe Upsert + Word-Boundary Blocklist + --run-pipeline Fix)
--------------------------------------------------------------------------------------------------
Upgrades in v3.8:
- Replaces `INSERT OR REPLACE INTO verified_deals` with `upsert_verified_deal_safe()`
  preserving terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on normalized brand only.
- Strictly gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`,
  and `push_full_backlog_to_sheet.py` behind explicit `--run-pipeline` flag.
- Checks vendor-specific `FASTENAL_USER` / `FASTENAL_PASS` first before falling back to
  shared `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`.
- Guards Parquet merge in `save_normalized_catalog()` against legacy rows missing key columns.
- Preserves v3.7 `fastenal_normalized.parquet` export, `yield_if_catalog_priority`, MPN-first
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

VENDOR_NAME = "FASTENAL"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] FastenalScraper: %(message)s",
)
logger = logging.getLogger("FastenalScraper")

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

OUT_CSV = INCOMING_DIR / "Fastenal_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Fastenal_Catalog.csv"
NORM_CSV = INDEXED_DIR / "fastenal_normalized.csv"
NORM_PQ = INDEXED_DIR / "fastenal_normalized.parquet"
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
SEEN_ASINS_FILE = DATA_DIR / "fastenal_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_fastenal_deals.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

BASE_URL = "https://www.fastenal.com"
SIGN_IN_URL = f"{BASE_URL}/logon/sign-in"
SEARCH_API_PATH = "/catalog/api/product-search"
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

FASTENAL_SEARCH_TERMS = [
    "loctite adhesive",
    "3m abrasive disc",
    "3m tape",
    "crc lubricant",
    "wd-40",
    "klein tools",
    "brady label",
    "norton grinding",
    "permatex sealant",
    "gorilla glue",
    "irwin drill bit",
    "lenox blade",
    "starrett",
    "mitutoyo",
    "greenlee",
    "ideal wire connector",
    "panduit cable tie",
    "bussmann fuse",
    "littelfuse",
    "ansell gloves",
    "moldex respirator",
    "uvex safety glasses",
    "simple green",
    "gojo soap",
    "kimtech wipes",
    "parker fitting",
    "swagelok",
    "timken bearing",
    "skf seal",
    "rust-oleum",
]

FASTENAL_MRO_BRANDS = [
    "Loctite",
    "3M",
    "CRC",
    "WD-40",
    "Klein Tools",
    "Brady",
    "Norton",
    "Permatex",
    "Gorilla",
    "Irwin",
    "Lenox",
    "Starrett",
    "Mitutoyo",
    "Greenlee",
    "IDEAL",
    "Panduit",
    "Bussmann",
    "Littelfuse",
    "Ansell",
    "Moldex",
    "Uvex",
    "Simple Green",
    "GOJO",
    "Kimberly-Clark",
    "Timken",
    "SKF",
    "Rust-Oleum",
    "Krylon",
    "Devcon",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific FASTENAL_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("FASTENAL_USER", "FASTENAL_EMAIL")
    pwd = first("FASTENAL_PASS", "FASTENAL_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")
    return user, pwd


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html_lib.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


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


def norm_brand(b: Any) -> str:
    s = unicodedata.normalize("NFKD", str(b or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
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
    """v3.8: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in (VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    """v3.8: Safe upsert that never revives rejected, IP-blocked, or finalized rows."""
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


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|pieces|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 48:
            return val
    return 1


def extract_products_recursive(obj: Any, depth: int = 0) -> List[Dict[str, Any]]:
    if depth > 7:
        return []
    found: List[Dict[str, Any]] = []
    if isinstance(obj, list):
        for el in obj:
            if isinstance(el, dict) and any(
                k in el for k in ("sku", "partNumber", "fastenalPartNumber", "itemNumber", "manufacturerPartNumber")
            ):
                found.append(el)
            else:
                found.extend(extract_products_recursive(el, depth + 1))
    elif isinstance(obj, dict):
        for v in obj.values():
            if isinstance(v, (dict, list)):
                found.extend(extract_products_recursive(v, depth + 1))
    return found


def parse_product_item(
    item: Dict[str, Any],
    blocked: Set[str],
    seen_skus: Set[str],
    freight_per_unit: float = 0.75,
) -> Optional[Dict[str, Any]]:
    if not isinstance(item, dict):
        return None
    sku = str(
        item.get("sku")
        or item.get("partNumber")
        or item.get("fastenalPartNumber")
        or item.get("itemNumber")
        or ""
    ).strip().upper()
    if not sku or sku in seen_skus:
        return None

    brand = str(
        item.get("brand")
        or item.get("manufacturer")
        or item.get("manufacturerName")
        or item.get("brandName")
        or ""
    ).strip()
    if not brand or is_blocked(brand, blocked):
        return None

    title = clean_title(
        item.get("title")
        or item.get("description")
        or item.get("shortDescription")
        or item.get("name")
        or ""
    )
    mpn = str(item.get("manufacturerPartNumber") or item.get("mpn") or sku).strip().upper()
    upc = normalize_upc(item.get("upc") or item.get("gtin") or item.get("ean") or "")

    raw_price = 0.0
    for p_key in ("contractPrice", "yourPrice", "unitPrice", "onlinePrice", "wholesalePrice", "price"):
        val = item.get(p_key)
        if isinstance(val, dict):
            val = val.get("amount") or val.get("value") or val.get("price")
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

    pack_qty = 1
    for q_key in ("packageQuantity", "packQty", "sellQty", "orderMultiple"):
        q_val = item.get(q_key)
        if q_val is not None:
            try:
                qi = int(float(str(q_val)))
                if 1 < qi <= 48:
                    pack_qty = qi
                    break
            except ValueError:
                continue
    if pack_qty == 1:
        pack_qty = extract_pack_count(title)

    unit_cogs = round((raw_price / pack_qty) + freight_per_unit, 2)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn)
    prod_url = str(item.get("pdpUrl") or item.get("url") or "").strip()
    direct_url = (
        prod_url if prod_url.startswith("http")
        else f"{BASE_URL}{prod_url}" if prod_url.startswith("/")
        else f"{BASE_URL}/product/details/{urllib.parse.quote(sku)}"
    )

    seen_skus.add(sku)
    return {
        "vendor": VENDOR_NAME,
        "brand": norm_brand(brand),
        "sku": sku,
        "mpn": mpn,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "fastenal_sku": sku,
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


def parse_dom_products(html: str, term: str) -> List[Dict[str, Any]]:
    products: List[Dict[str, Any]] = []
    soup = BeautifulSoup(html, "html.parser")
    for sc in soup.find_all("script"):
        stxt = sc.string or ""
        if "partNumber" in stxt or "fastenalPartNumber" in stxt:
            for m_obj in re.finditer(r"\{[^{}]{40,1200}\}", stxt):
                try:
                    cand = json.loads(m_obj.group(0))
                    if isinstance(cand, dict) and (cand.get("sku") or cand.get("partNumber")):
                        products.append(cand)
                except Exception:
                    pass

    for card in soup.select("[data-sku], .product-card, .product-item, app-product-card, tr"):
        sku_val = card.get("data-sku") or ""
        txt = card.get_text(" ", strip=True)
        m_sku = re.search(r"(?:Part\s*#|SKU)\s*[:#]?\s*([A-Z0-9-]{4,20})", txt, re.I)
        if not sku_val and m_sku:
            sku_val = m_sku.group(1)
        m_price = re.search(r"\$(\d[\d,]*\.\d{2})", txt)
        title_el = card.select_one("a[href*='/product/details'], h2, h3, .product-title")
        brand_el = card.select_one(".brand, .manufacturer, [data-brand]")
        if sku_val and m_price and title_el:
            products.append({
                "sku": sku_val,
                "brand": brand_el.get_text(strip=True) if brand_el else term.split()[0],
                "title": title_el.get_text(" ", strip=True),
                "onlinePrice": m_price.group(1),
            })
    return products


def harvest_via_playwright(
    blocked: Set[str],
    max_pages_per_term: int = 5,
    freight_per_unit: float = 0.75,
) -> List[Dict[str, Any]]:
    proxy_cfg = get_playwright_proxy()
    if not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
        logger.info(
            "Skipping Fastenal Playwright portal crawl: RESIDENTIAL_PROXY is not set "
            "(Akamai blocks Railway IP with HTTP 403). Proceeding straight to Keepa MRO discovery."
        )
        return []

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright not installed; skipping headless browser harvest.")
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
            logger.info("Routing Fastenal Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

        browser = p.chromium.launch(**launch_kwargs)
        ctx = browser.new_context(
            user_agent=HEADERS["User-Agent"],
            viewport={"width": 1366, "height": 900},
            locale="en-US",
            ignore_https_errors=True,
        )
        ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
        page = ctx.new_page()

        captured_products: List[Dict[str, Any]] = []

        def on_response(resp):
            try:
                u = resp.url.lower()
                if resp.status == 200 and any(k in u for k in ("product-search", "catalog/api", "search", "product", "browse", "graphql")):
                    ct = resp.headers.get("content-type", "").lower()
                    if "json" in ct:
                        data = resp.json()
                        items = extract_products_recursive(data)
                        if items:
                            captured_products.extend(items)
            except Exception:
                pass

        page.on("response", on_response)

        try:
            logger.info("Initializing Fastenal Chromium session (HTTP/1.1 mode) & Akamai cookies...")
            page.goto(BASE_URL, wait_until="domcontentloaded", timeout=45000)
            page.wait_for_timeout(3000)

            for sel in ("button:has-text('Accept'):visible", "button:has-text('Close'):visible", "[aria-label='Close']:visible"):
                btn = page.locator(sel).first
                if btn.count() > 0:
                    try:
                        btn.click(timeout=2000)
                    except Exception:
                        pass

            if dist_user and dist_pass:
                logger.info(f"Signing into Fastenal B2B portal as {dist_user}...")
                page.goto(SIGN_IN_URL, wait_until="domcontentloaded", timeout=45000)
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
                if any(tok in html_low for tok in ("sign out", "log out", "my account", "branch")):
                    logger.info(f"Fastenal B2B login verified ({dist_user})—contract pricing active.")
                else:
                    logger.warning("Fastenal login page did not confirm sign-out token; continuing with session cookies.")

            for term in FASTENAL_SEARCH_TERMS:
                term_hits = 0
                for page_num in range(1, max_pages_per_term + 1):
                    api_res = page.evaluate(
                        """async ({ apiPath, term, pageNum }) => {
                            try {
                                const res = await fetch(apiPath, {
                                    method: 'POST',
                                    headers: {
                                        'Content-Type': 'application/json',
                                        'Accept': 'application/json, text/plain, */*'
                                    },
                                    body: JSON.stringify({
                                        keyword: term,
                                        page: pageNum,
                                        pageSize: 48,
                                        sortBy: 'relevance'
                                    })
                                });
                                if (!res.ok) return { ok: false, status: res.status };
                                const data = await res.json();
                                return { ok: true, data };
                            } catch (e) {
                                return { ok: false, err: String(e) };
                            }
                        }""",
                        {"apiPath": SEARCH_API_PATH, "term": term, "pageNum": page_num},
                    )

                    products = []
                    if isinstance(api_res, dict) and api_res.get("ok"):
                        products = extract_products_recursive(api_res.get("data"))

                    if not products:
                        captured_products.clear()
                        search_url = f"{BASE_URL}/product/all?term={urllib.parse.quote_plus(term)}&page={page_num}"
                        try:
                            page.goto(search_url, wait_until="domcontentloaded", timeout=35000)
                            page.wait_for_timeout(3000)
                        except Exception:
                            break
                        if captured_products:
                            products = list(captured_products)
                        else:
                            products = parse_dom_products(page.content(), term)

                    if not products:
                        break

                    for item in products:
                        rec = parse_product_item(item, blocked, seen_skus, freight_per_unit=freight_per_unit)
                        if rec:
                            records.append(rec)
                            term_hits += 1

                    time.sleep(0.4)

                if term_hits > 0:
                    logger.info(f"  [FASTENAL] '{term}' -> +{term_hits} clean SKUs (total={len(records):,})")
        except Exception as exc:
            logger.warning(f"Playwright Fastenal harvest notice: {exc}")
        finally:
            browser.close()

    return records


def save_normalized_catalog(new_records: List[Dict[str, Any]]) -> Tuple[int, bool]:
    """
    Merges new Fastenal records with any existing `fastenal_normalized.parquet` and writes
    canonical `Fastenal_Catalog.csv` and `indexed/fastenal_normalized.csv/.parquet`.
    """
    if not new_records:
        return 0, False
    df_new = pd.DataFrame(new_records)
    dfs = [df_new]
    if NORM_PQ.exists():
        try:
            old_df = pd.read_parquet(NORM_PQ)
            if "fastenal_sku" in old_df.columns or "mpn_clean" in old_df.columns:
                dfs.append(old_df)
        except Exception:
            pass
    df = pd.concat(dfs, ignore_index=True)
    if "fastenal_sku" in df.columns:
        df = df.drop_duplicates(subset=["fastenal_sku"], keep="first")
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
        f"Exported {len(df):,} Fastenal SKUs -> {NORM_PQ} & {INDEXED_CSV} "
        f"(enqueued {enq:,} new | has_upcs={has_upcs})."
    )
    return len(df), has_upcs


def fetch_fastenal_catalog_records(
    blocked: Set[str],
    max_pages_per_term: int = 5,
    freight_per_unit: float = 0.75,
) -> List[Dict[str, Any]]:
    records = harvest_via_playwright(
        blocked=blocked,
        max_pages_per_term=max_pages_per_term,
        freight_per_unit=freight_per_unit,
    )
    logger.info(f"Fastenal storefront harvested {len(records):,} IP-clean SKUs.")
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
    backfilled_upcs = 0
    for r in records:
        mpn = str(r.get("mpn") or r.get("fastenal_sku") or "").strip().upper()
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue

        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            VENDOR_NAME,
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

        if cur.rowcount == 0 and raw_upc:
            upd = cur.execute("""
                UPDATE catalog_ingest_queue
                SET raw_upc = ?, updated_at = ?
                WHERE vendor = ? AND gtin14 = ? AND (raw_upc IS NULL OR LENGTH(TRIM(raw_upc)) < 11)
            """, (raw_upc, now_iso, VENDOR_NAME, gtin14))
            backfilled_upcs += upd.rowcount

    conn.commit()
    conn.close()
    if backfilled_upcs:
        logger.info("Backfilled %d missing raw_upc values into existing Fastenal queue rows.", backfilled_upcs)
    return inserted


def keepa_request_with_retry(
    method: str,
    url: str,
    params: Dict[str, Any],
    json_body: Optional[Dict[str, Any]] = None,
    max_retries: int = 20,
) -> Dict[str, Any]:
    for attempt in range(1, max_retries + 1):
        yield_if_catalog_priority(logger)
        try:
            if method == "POST":
                resp = requests.post(url, params=params, json=json_body, headers={"Content-Type": "application/json"}, timeout=45)
            else:
                resp = requests.get(url, params=params, timeout=35)
        except Exception as exc:
            logger.warning(f"Keepa request error ({exc}); retrying in 6s...")
            time.sleep(6)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                refill_ms = int(resp.json().get("refillIn") or 0)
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
            logger.info(f"[KEEPA-PACE] tokensLeft={tokens_left}; pausing 15s for refill...")
            time.sleep(15)
        return data

    raise RuntimeError("Keepa rate limit persisted.")


def post_leads_safe(leads: List[Dict[str, Any]]) -> None:
    if not WEBHOOK_URL or not leads:
        return
    s_lock = open(WEBHOOK_LOCK, "w")
    try:
        fcntl.flock(s_lock, fcntl.LOCK_EX)
        for i in range(0, len(leads), 40):
            chunk = leads[i : i + 40]
            is_last = (i + 40) >= len(leads)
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
                        break
                except Exception:
                    pass
                time.sleep(6 * attempt)
            time.sleep(2.0)
    finally:
        try:
            fcntl.flock(s_lock, fcntl.LOCK_UN)
            s_lock.close()
        except Exception:
            pass


def run_fastenal_keepa_finder(
    blocked: Set[str],
    catalog_lookup: Dict[str, float],
    per_page: int = 100,
    pages: int = 3,
) -> Tuple[int, List[Dict[str, Any]]]:
    if not KEEPA_API_KEY:
        logger.warning("KEEPA_API_KEY missing; skipping Fastenal Keepa Finder.")
        return 0, []

    clean_brands = [b for b in FASTENAL_MRO_BRANDS if not is_blocked(b, blocked)]
    seen: Set[str] = set()
    if SEEN_ASINS_FILE.exists():
        try:
            seen = {str(x).upper() for x in json.loads(SEEN_ASINS_FILE.read_text(encoding="utf-8"))}
        except Exception:
            pass

    candidate_asins: List[str] = []
    for page in range(pages):
        selection = {
            "productType": [0],
            "brand": clean_brands[:50],
            "current_BUY_BOX_SHIPPING_gte": 1350,
            "offerCountFBA_lte": 7,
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
            batch = [str(a).strip().upper() for a in (data.get("asinList") or []) if a]
            logger.info(f"[FASTENAL-KEEPA-FINDER] Matched {data.get('totalResults', len(batch))} total ASINs (page {page}: {len(batch)})")
            candidate_asins.extend(batch)
            if len(batch) < per_page:
                break
        except Exception as e:
            logger.warning(f"Fastenal Keepa Finder error: {e}")
            break

    new_asins = [a for a in dict.fromkeys(candidate_asins) if a not in seen]
    if not new_asins:
        return 0, []

    qualified: List[Dict[str, Any]] = []
    normalized_export: List[Dict[str, Any]] = []

    for i in range(0, len(new_asins), 25):
        chunk = new_asins[i : i + 25]
        try:
            payload = keepa_request_with_retry(
                "GET",
                "https://api.keepa.com/product",
                params={"key": KEEPA_API_KEY, "domain": 1, "asin": ",".join(chunk), "stats": 90, "history": 0},
            )
        except Exception:
            continue

        for prod in (payload.get("products") or []):
            asin = str(prod.get("asin") or "").strip().upper()
            brand = str(prod.get("brand") or "").strip()
            title = clean_title(prod.get("title") or "")
            if len(asin) != 10 or not title or not brand or is_blocked(brand, blocked):
                continue

            seen.add(asin)
            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            upc = ""
            for fld in ("upcList", "eanList"):
                for c in prod.get(fld) or []:
                    upc = normalize_upc(c)
                    if upc:
                        break
                if upc:
                    break

            pkg_weight_g = prod.get("packageWeight") or prod.get("itemWeight") or 0
            weight_lbs = round(pkg_weight_g / 453.592, 2)
            if weight_lbs > 10.0:
                continue

            stats = prod.get("stats") or {}
            current = stats.get("current") or []
            avg90 = stats.get("avg90") or []
            bb_cents = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            avg90_cents = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_cents)
            bb = min(round(bb_cents / 100.0, 2), round(avg90_cents / 100.0, 2)) if avg90_cents > 0 else round(bb_cents / 100.0, 2)
            if bb < 13.5:
                continue

            mpn_clean = re.sub(r"[^A-Z0-9]", "", mpn.upper())
            real_cost = catalog_lookup.get(upc) or catalog_lookup.get(mpn_clean) or 0.0
            has_verified_cost = real_cost > 0.25

            fba = max(0, int(stats.get("offerCountFBA") or 0))
            fbm = max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(
                fba + fbm,
                int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0),
            )
            if total_sellers < 2:
                continue
            if not ((fba == 0 and fbm >= 2) or (1 <= fba <= 7)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 8.0:
                continue

            pack_count = extract_pack_count(title)
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.48, 2)
            cogs_ratio = landed_cogs / bb if bb > 0 else 0.0

            ref_fee = round(bb * 0.12, 2)
            fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            surcharge_35 = round(base_fba * 0.035, 2)
            sub15_fee = 0.38 if bb < 15.0 else 0.0
            fba_fee = round(base_fba + surcharge_35 + sub15_fee, 2)

            net_profit = round(bb - ref_fee - fba_fee - landed_cogs, 2)
            roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
            if net_profit < float(MIN_VERIFIED_NET_PROFIT) or roi_pct < 25.0:
                continue

            monthly_pool = round(vel * net_profit, 2)
            if (our_share * net_profit) < float(MIN_VERIFIED_PROFIT_POOL):
                continue

            lookup = mpn or upc or title[:45]
            fastenal_url = f"{BASE_URL}/product/all?term={urllib.parse.quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"

            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "QUARANTINED_PACK_CHECK"
                conf_tier = "[QUARANTINED — SUB-15% COGS]"
            else:
                lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
                conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA MRO DISCOVERY]"

            cost_label = (
                f"Verified Fastenal Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify Fastenal Quote)"
            )

            qualified.append({
                "asin": asin,
                "title": title,
                "brand": norm_brand(brand),
                "pack_count": pack_count,
                "monthly_velocity": vel,
                "drops_90": drops_90,
                "competitive_fba": fba,
                "total_sellers": total_sellers,
                "sales_rank": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
                "buy_box_price": bb,
                "avg90_bb": round(avg90_cents / 100.0, 2),
                "wholesale_cost": landed_cogs,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "vendor": VENDOR_NAME,
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": fastenal_url,
                "notes": f"{order_tag} {cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {fastenal_url}",
            })
            normalized_export.append({
                "vendor": VENDOR_NAME,
                "brand": norm_brand(brand),
                "sku": mpn or asin,
                "mpn": mpn or asin,
                "mpn_clean": mpn_clean or asin,
                "clean_mpn": mpn_clean or asin,
                "fastenal_sku": mpn or asin,
                "upc": upc,
                "upc_gtin14": upc.zfill(14) if upc else "",
                "gtin14": upc.zfill(14) if upc else "",
                "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
                "title": title[:180],
                "wholesale_cost": landed_cogs,
                "unit_cost": round(landed_cogs / max(1, pack_count), 4),
                "case_cost": landed_cogs,
                "uom": "EA",
                "pack_qty": pack_count,
                "case_qty": pack_count,
                "in_stock": "YES",
                "direct_url": fastenal_url,
            })
        time.sleep(2.0)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if not qualified:
        return 0, []

    if os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        now_iso = datetime.now(timezone.utc).isoformat()
        for item in qualified:
            upsert_verified_deal_safe(conn, {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "vendor": VENDOR_NAME,
                "confidence_tier": item["confidence_tier"],
                "mpn": item["mpn"],
                "upc": item["upc"],
                "wholesale_cost": item["wholesale_cost"],
                "buy_box_price": item["buy_box_price"],
                "net_profit": item["net_profit"],
                "roi_pct": item["roi_pct"],
                "roi_percent": item["roi_pct"],
                "monthly_velocity": item["monthly_velocity"],
                "monthly_profit_pool": item["monthly_profit_pool"],
                "sales_rank": item["sales_rank"],
                "notes": item["notes"],
                "direct_url": item["direct_url"],
                "status": item["status"],
                "created_at": now_iso,
                "updated_at": now_iso,
            })
        conn.commit()
        conn.close()

    to_push = [item for item in qualified if item["status"] != "QUARANTINED_PACK_CHECK"]
    if to_push:
        post_leads_safe(to_push)
    logger.info(
        "Saved %d Fastenal MRO leads (%d pushed, %d quarantined).",
        len(qualified), len(to_push), len(qualified) - len(to_push),
    )
    return len(qualified), normalized_export


def trigger_downstream_match_and_sync(has_any_upc: bool = False):
    logger.info("Triggering cross-catalog matcher and Google Sheets sync for Fastenal...")
    pipeline_cmds: List[List[str]] = []
    if has_any_upc:
        pipeline_cmds.append([
            sys.executable,
            str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
            "--vendors", VENDOR_NAME,
            "--max-rows", "15000",
        ])
    pipeline_cmds.extend([
        [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
        [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
    ])
    for cmd in pipeline_cmds:
        script_path = Path(cmd[1])
        if script_path.exists():
            logger.info(f"Running {script_path.name}...")
            subprocess.run(cmd, check=False)


def run_fastenal_ingestion(max_pages_per_term: int = 5, pages: int = 3, skip_pipeline: bool = False) -> Tuple[int, bool]:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another FastenalScraper instance is already active; skipping.")
        lock_fp.close()
        return 0, False

    try:
        logger.info("Starting Fastenal B2B Catalog & Keepa Reverse-MRO Sourcing Engine (v3.8)...")
        blocked = load_blocked_brands()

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
                logger.info(f"Loaded {len(old_pq):,} existing Fastenal SKUs from {NORM_PQ.name}.")
            except Exception as exc:
                logger.warning(f"Could not read existing {NORM_PQ}: {exc}")

        cat_records = fetch_fastenal_catalog_records(
            blocked=blocked,
            max_pages_per_term=max_pages_per_term,
        )

        if cat_records:
            _, upc_flag = save_normalized_catalog(cat_records)
            has_any_upc = has_any_upc or upc_flag
            for r in cat_records:
                if r.get("upc"):
                    catalog_lookup[r["upc"]] = float(r["unit_cost"])
                mpn_clean = re.sub(r"[^A-Z0-9]", "", str(r.get("mpn") or "").upper())
                if mpn_clean:
                    catalog_lookup[mpn_clean] = float(r["unit_cost"])
        else:
            logger.info("Fastenal storefront skipped/0 SKUs — proceeding directly to Fastenal Keepa-Finder MRO discovery...")

        keepa_leads = 0
        if not skip_pipeline:
            keepa_leads, keepa_records = run_fastenal_keepa_finder(blocked, catalog_lookup, per_page=100, pages=pages)
            if keepa_records:
                _, k_upc_flag = save_normalized_catalog(keepa_records)
                has_any_upc = has_any_upc or k_upc_flag

        return len(cat_records) + keepa_leads, has_any_upc
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fastenal B2B Catalog + Keepa Reverse-MRO Sourcing Engine v3.8")
    parser.add_argument("--max-pages", type=int, default=5, help="Max storefront search pages per MRO keyword")
    parser.add_argument("--keepa-pages", type=int, default=3, help="Max Keepa Finder pages (100 ASINs/page)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip Keepa/matcher/sheet sync)")
    args = parser.parse_args()
    count, has_upcs = run_fastenal_ingestion(
        max_pages_per_term=args.max_pages,
        pages=args.keepa_pages,
        skip_pipeline=args.skip_pipeline,
    )
    if args.run_pipeline and not args.skip_pipeline and count > 0:
        trigger_downstream_match_and_sync(has_any_upc=has_upcs)
    sys.exit(0)
