cat << 'EOF' > /app/tools/scrape_fastenal_deals.py
#!/usr/bin/env python3
"""
tools/scrape_fastenal_deals.py (v2.3 — HTTP/1.1 Akamai Bypass + SSR/XHR Extraction + Keepa MRO Discovery)
-----------------------------------------------------------------------------------------------------------
- Launches headless Chromium with `--disable-http2` and `--disable-blink-features=AutomationControlled`
  so Fastenal (`fastenal.com`) Akamai sensor tokens stay valid across login, API, and search calls.
- Captures `/catalog/api/` XHR responses, embedded SSR JSON state, and DOM product cards.
- Never aborts early when Fastenal's portal blocks headless browsers: falls back to Keepa MRO brand
  discovery (`FASTENAL_MRO_BRANDS`), marking catalog-priced matches as `ACTIVE` (`[VERIFIED WHOLESALE]`)
  and Keepa-discovered MRO candidates without live portal pricing as `MANUAL_REVIEW` (`[KEEPA MRO DISCOVERY]`).
- Enforces MIN_MONTHLY_VELOCITY (60 u/mo), MIN_UNIT_NET_PROFIT ($3.00/u), and MIN_MONTHLY_PROFIT_POOL
  ($500.00/mo on our share).
"""

import argparse
import fcntl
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
from typing import Any, Dict, List, Optional, Set

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 60
    MIN_MONTHLY_PROFIT_POOL = 500.00
    MIN_UNIT_NET_PROFIT = 3.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] FastenalScraper: %(message)s"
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

FASTENAL_SEARCH_TERMS = [
    "loctite adhesive",
    "3m abrasive disc",
    "3m tape",
    "crc lubricant",
    "wd-40",
    "klein tools",
    "fluke meter",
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
]

FASTENAL_MRO_BRANDS = [
    "Loctite",
    "3M",
    "CRC",
    "WD-40",
    "Klein Tools",
    "Fluke",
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
    b = norm_brand(brand)
    if not b or b in ("FASTENAL", "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def extract_pack_count(text: str) -> int:
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|pieces|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 48:
            return val
    return 1


def extract_products_recursive(obj: Any, depth: int = 0) -> List[Dict[str, Any]]:
    if depth > 6:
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

    title = str(
        item.get("title")
        or item.get("description")
        or item.get("shortDescription")
        or item.get("name")
        or ""
    ).strip()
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

    if not title or raw_price < 1.0 or raw_price > 400.0:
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
    prod_url = str(item.get("pdpUrl") or item.get("url") or "").strip()
    direct_url = (
        prod_url if prod_url.startswith("http")
        else f"{BASE_URL}{prod_url}" if prod_url.startswith("/")
        else f"{BASE_URL}/product/details/{urllib.parse.quote(sku)}"
    )

    seen_skus.add(sku)
    return {
        "vendor": "FASTENAL",
        "brand": norm_brand(brand),
        "sku": sku,
        "mpn": mpn,
        "clean_mpn": re.sub(r"[^A-Z0-9]", "", mpn),
        "fastenal_sku": sku,
        "upc": upc,
        "gtin14": upc.zfill(14) if upc else "",
        "title": title[:180],
        "wholesale_cost": unit_cogs,
        "unit_cost": unit_cogs,
        "case_cost": round(raw_price, 2),
        "uom": str(item.get("uom") or "EA").upper(),
        "pack_qty": pack_qty,
        "case_qty": pack_qty,
        "direct_url": direct_url,
    }


def harvest_via_playwright(
    blocked: Set[str],
    max_pages_per_term: int = 4,
    freight_per_unit: float = 0.75,
) -> List[Dict[str, Any]]:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright not installed; skipping headless browser harvest.")
        return []

    user = (
        os.getenv("FASTENAL_USER")
        or os.getenv("FASTENAL_EMAIL")
        or os.getenv("DISTRIBUTOR_USER")
        or ""
    ).strip().strip('"').strip("'")
    pwd = (
        os.getenv("FASTENAL_PASS")
        or os.getenv("FASTENAL_PASSWORD")
        or os.getenv("DISTRIBUTOR_PASS")
        or ""
    ).strip().strip('"').strip("'")
    records: List[Dict[str, Any]] = []
    seen_skus: Set[str] = set()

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

            # Dismiss cookie/modal banners if present
            for sel in ("button:has-text('Accept'):visible", "button:has-text('Close'):visible", "[aria-label='Close']:visible"):
                btn = page.locator(sel).first
                if btn.count() > 0:
                    try:
                        btn.click(timeout=2000)
                    except Exception:
                        pass

            if user and pwd:
                logger.info(f"Signing into Fastenal B2B portal as {user}...")
                page.goto(SIGN_IN_URL, wait_until="domcontentloaded", timeout=45000)
                page.wait_for_timeout(2000)
                user_input = page.locator(
                    "input[type='email']:visible, input[name*='user' i]:visible, input[name*='email' i]:visible, input[id*='user' i]:visible, input[id*='email' i]:visible"
                ).first
                if user_input.count() > 0:
                    user_input.fill(user, timeout=10000)
                    next_btn = page.locator("button:has-text('Next'):visible, button:has-text('Continue'):visible, button[type='submit']:visible").first
                    if next_btn.count() > 0:
                        next_btn.click()
                        page.wait_for_timeout(1500)

                    pwd_input = page.locator("input[type='password']:visible").first
                    if pwd_input.count() > 0:
                        pwd_input.fill(pwd, timeout=10000)
                        submit_btn = page.locator("button:has-text('Sign In'):visible, button:has-text('Log In'):visible, button[type='submit']:visible").first
                        submit_btn.click()
                        page.wait_for_timeout(4500)

                html_low = page.content().lower()
                if any(tok in html_low for tok in ("sign out", "log out", "my account", "branch")):
                    logger.info(f"Fastenal B2B login verified ({user})—contract pricing active.")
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

                    if not products and page_num == 1:
                        captured_products.clear()
                        search_box = page.locator(
                            "input[type='search']:visible, input[placeholder*='Search' i]:visible, input[aria-label*='Search' i]:visible"
                        ).first
                        if search_box.count() > 0:
                            search_box.click(timeout=6000)
                            search_box.fill(term, timeout=6000)
                            page.keyboard.press("Enter")
                        else:
                            search_url = f"{BASE_URL}/product/all?term={urllib.parse.quote_plus(term)}"
                            page.goto(search_url, wait_until="domcontentloaded", timeout=35000)

                        page.wait_for_timeout(3500)
                        if captured_products:
                            products = list(captured_products)
                        else:
                            soup = BeautifulSoup(page.content(), "html.parser")
                            # Check embedded SSR JSON scripts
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

                            for card in soup.select("[data-sku], .product-card, .product-item, app-product-card"):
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


def fetch_fastenal_catalog_records(
    blocked: Set[str],
    max_pages_per_term: int = 4,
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
            "FASTENAL",
            gtin14,
            raw_upc,
            mpn,
            str(r.get("title") or "").strip()[:180],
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
    max_retries: int = 20,
) -> Dict[str, Any]:
    for attempt in range(1, max_retries + 1):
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
        if isinstance(tokens_left, (int, float)) and tokens_left <= 35:
            refill_ms = int(data.get("refillIn") or 45000)
            wait_sec = max(30, min(90, int(refill_ms / 1000) + 8))
            logger.info(f"[KEEPA-THROTTLE] tokensLeft={tokens_left}; pausing {wait_sec}s for refill...")
            time.sleep(wait_sec)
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
    per_page: int = 500,
    pages: int = 3,
) -> int:
    if not KEEPA_API_KEY:
        logger.warning("KEEPA_API_KEY missing; skipping Fastenal Keepa Finder.")
        return 0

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
            "offerCountFBA_lte": 6,
            "current_COUNT_NEW_gte": 2,
            "buyBoxIsAmazon": False,
            "salesRankDrops30_gte": 20,
            "sort": [["salesRankDrops30", "desc"]],
            "perPage": max(50, min(per_page, 500)),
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
        return 0

    qualified: List[Dict[str, Any]] = []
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
            title = str(prod.get("title") or "").strip()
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
            if not ((fba == 0 and fbm >= 2) or (1 <= fba <= 6)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_MONTHLY_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 15.0:
                continue

            pack_count = extract_pack_count(title)
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.48, 2)

            ref_fee = round(bb * 0.12, 2)
            fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            surcharge_35 = round(base_fba * 0.035, 2)
            sub15_fee = 0.38 if bb < 15.0 else 0.0
            fba_fee = round(base_fba + surcharge_35 + sub15_fee, 2)

            net_profit = round(bb - ref_fee - fba_fee - landed_cogs, 2)
            roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
            if net_profit < float(MIN_UNIT_NET_PROFIT) or roi_pct < 18.0:
                continue

            monthly_pool = round(vel * net_profit, 2)
            if (our_share * net_profit) < float(MIN_MONTHLY_PROFIT_POOL):
                continue

            lookup = mpn or upc or title[:45]
            fastenal_url = f"{BASE_URL}/product/all?term={urllib.parse.quote_plus(lookup)}"
            lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
            conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA MRO DISCOVERY]"
            cost_label = f"Verified Fastenal Catalog COGS ${landed_cogs:.2f}" if has_verified_cost else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify Fastenal Quote)"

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
                "vendor": "FASTENAL",
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": fastenal_url,
                "notes": f"{cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {fastenal_url}",
            })
        time.sleep(2.0)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if not qualified:
        return 0

    if os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()
        cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
        now_iso = datetime.now(timezone.utc).isoformat()
        for item in qualified:
            row_map = {
                "asin": item["asin"],
                "title": item["title"],
                "brand": item["brand"],
                "vendor": "FASTENAL",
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
            }
            use_cols = [c for c in cols if c in row_map]
            cur.execute(
                f"INSERT OR REPLACE INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)})",
                [row_map[c] for c in use_cols],
            )
        conn.commit()
        conn.close()

    post_leads_safe(qualified)
    logger.info(f"Saved & synced {len(qualified)} Fastenal MRO leads.")
    return len(qualified)


def trigger_downstream_match_and_sync():
    logger.info("Triggering cross-catalog matcher, integrity audit, and Google Sheets sync for Fastenal...")
    for cmd in (
        [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
        [sys.executable, str(ROOT_DIR / "tools" / "verify_catalog_match_integrity.py")],
        [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
    ):
        script_path = Path(cmd[1])
        if script_path.exists():
            logger.info(f"Running {script_path.name}...")
            subprocess.run(cmd, check=False)


def run_fastenal_ingestion(max_pages_per_term: int = 4, pages: int = 3) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another FastenalScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        logger.info("Starting Fastenal B2B Catalog & Keepa Reverse-MRO Sourcing Engine (v2.3)...")
        blocked = load_blocked_brands()

        cat_records = fetch_fastenal_catalog_records(
            blocked=blocked,
            max_pages_per_term=max_pages_per_term,
        )

        catalog_lookup: Dict[str, float] = {}
        if cat_records:
            df = pd.DataFrame(cat_records).drop_duplicates(subset=["fastenal_sku"], keep="last")
            df.to_csv(OUT_CSV, index=False)
            shutil.copy2(OUT_CSV, INDEXED_CSV)
            df.to_csv(NORM_CSV, index=False)
            try:
                df.to_parquet(NORM_PQ, index=False)
            except Exception:
                pass
            enq = enqueue_to_sqlite(df.to_dict(orient="records"))
            logger.info(f"Exported {len(df):,} Fastenal SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} (enqueued {enq:,} into queue).")

            norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
            if norm_script.exists():
                subprocess.run(
                    [sys.executable, str(norm_script), str(OUT_CSV), str(INDEXED_DIR), "FASTENAL"],
                    check=False,
                )

            for r in cat_records:
                if r.get("upc"):
                    catalog_lookup[r["upc"]] = float(r["unit_cost"])
                mpn_clean = re.sub(r"[^A-Z0-9]", "", str(r.get("mpn") or "").upper())
                if mpn_clean:
                    catalog_lookup[mpn_clean] = float(r["unit_cost"])
        else:
            logger.info("Fastenal storefront blocked/0 SKUs — proceeding directly to Fastenal Keepa-Finder MRO discovery...")

        keepa_leads = run_fastenal_keepa_finder(blocked, catalog_lookup, per_page=500, pages=pages)
        return len(cat_records) + keepa_leads
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fastenal B2B Catalog + Keepa Reverse-MRO Sourcing Engine v2.3")
    parser.add_argument("--max-pages", type=int, default=4, help="Max storefront search pages per MRO keyword")
    parser.add_argument("--keepa-pages", type=int, default=3, help="Max Keepa Finder pages (500 ASINs/page)")
    parser.add_argument("--run-pipeline", action="store_true", help="Run cross-catalog matcher, integrity check, and Google Sheets sync after scraping")
    args = parser.parse_args()
    count = run_fastenal_ingestion(max_pages_per_term=args.max_pages, pages=args.keepa_pages)
    if args.run_pipeline and count > 0:
        trigger_downstream_match_and_sync()
    sys.exit(0 if count > 0 else 1)
EOF
chmod +x /app/tools/scrape_fastenal_deals.py
