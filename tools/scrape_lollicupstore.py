#!/usr/bin/env python3
"""
tools/scrape_lollicupstore.py (v3.7 — Safe Upsert + Word-Boundary Blocklist + --run-pipeline Gate)
--------------------------------------------------------------------------------------------------
Upgrades in v3.7:
- Replaces `INSERT OR REPLACE INTO verified_deals` with `upsert_verified_deal_safe()`
  preserving terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on normalized brand only.
- Gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`, and
  `push_full_backlog_to_sheet.py` behind explicit `--run-pipeline` flag.
- Checks vendor-specific `LOLLICUP_USER` / `LOLLICUP_PASS` first before falling back to
  shared `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`.
- Guards Parquet merge in `save_catalog()` against legacy rows missing `sku` / `title` columns.
- Preserves v3.6 Shopify `/products.json` discovery, `clean_title()`, 13->12 EAN->UPC normalization,
  MPN-first `order_method`, `COGS / Buy Box >= 15%` guard, and `RESIDENTIAL_PROXY` support.
"""

import argparse
import fcntl
import html
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus, urljoin, urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "LOLLICUPSTORE"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] LollicupStoreScraper: %(message)s",
)
logger = logging.getLogger("LollicupStoreScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = (os.getenv("LOLLICUP_URL") or "https://lollicupstore.com").rstrip("/")
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = DATA_DIR / "lollicupstore_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_lollicupstore.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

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

COLLECTION_HANDLES = [
    "all",
    "karat",
    "tea-zone",
    "cups-lids",
    "take-out-containers",
    "straws",
    "napkins-towels",
    "gloves",
    "syrups-sauces",
    "popping-pearls",
    "boba-toppings",
    "janitorial-supplies",
]

SEARCH_TERMS = [
    "karat cups",
    "tea zone syrup",
    "popping pearls",
    "tapioca pearls",
    "nitrile gloves",
    "paper towels",
    "to go containers",
    "straws",
    "deli containers",
    "napkins",
    "portion cups",
    "coffee sleeves",
]

LOLLICUP_BRANDS = [
    "Karat",
    "Karat Earth",
    "Tea Zone",
    "Total Clean",
    "Dart",
    "Solo",
    "Georgia-Pacific",
    "Kimberly-Clark",
    "Tork",
    "Dixie",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json,text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific LOLLICUP_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("LOLLICUP_USER", "LOLLICUP_EMAIL")
    pwd = first("LOLLICUP_PASS", "LOLLICUP_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")
    return user, pwd


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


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


def get_requests_proxies() -> Optional[Dict[str, str]]:
    """Returns a requests-compatible proxies dict from RESIDENTIAL_PROXY / PLAYWRIGHT_PROXY."""
    raw = (
        os.getenv("RESIDENTIAL_PROXY")
        or os.getenv("PLAYWRIGHT_PROXY")
        or ""
    ).strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"http://{raw}"
    return {"http": raw, "https": raw}


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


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
                    blocked.update(norm_brand(b) for b in raw if b)
                elif isinstance(raw, dict):
                    for k in ("permanent_blocks", "brands"):
                        blocked.update(norm_brand(b) for b in raw.get(k, []) if isinstance(b, str) and b)
            except Exception:
                continue
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    """v3.7: Exact brand or word-boundary regex match on normalized brand only."""
    b_up = norm_brand(brand)
    if not b_up or b_up in ("LOLLICUP", VENDOR_NAME, "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(
        b and len(b) >= 4 and (b == b_up or re.search(rf"\b{re.escape(b)}\b", b_up))
        for b in blocked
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


def normalize_upc(val: Any) -> str:
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def login_lollicup_session(sess: requests.Session) -> requests.Session:
    dist_user, dist_pass = get_distributor_credentials()
    if not dist_user or not dist_pass:
        return sess
    try:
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
            ctx = browser.new_context(user_agent=HEADERS["User-Agent"])
            page = ctx.new_page()
            page.goto(f"{BASE_URL}/account/login", timeout=30000, wait_until="domcontentloaded")
            email_loc = page.locator("input[type='email']:visible, input[name='customer[email]']:visible").first
            pass_loc = page.locator("input[type='password']:visible, input[name='customer[password]']:visible").first
            if email_loc.count() > 0 and pass_loc.count() > 0:
                email_loc.fill(dist_user, timeout=12000)
                pass_loc.fill(dist_pass, timeout=12000)
                page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=12000)
                page.wait_for_timeout(4500)
            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".lollicupstore.com"))
            browser.close()
            logger.info("Authenticated LollicupStore B2B session for %s on %s", dist_user, BASE_URL)
    except Exception as exc:
        logger.warning("LollicupStore Playwright login fallback (using public B2B catalog): %s", exc)
    return sess


def parse_price(text: str) -> float:
    m = re.search(r"\$\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:case\s*of|pack\s*of|pk\s*of|box\s*of|cs\s*of|bag\s*of|jar\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:cs|case|pk|pack|bx|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 5000:
            return val
    return 1


def build_sku_record(
    brand: str,
    sku: str,
    title: str,
    price: float,
    upc: str = "",
    direct_url: str = "",
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    title_clean = clean_title(title)
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= price <= 1500.0):
        return None
    case_qty = parse_pack_qty(title_clean)
    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku_clean)
    upc_norm = normalize_upc(upc)
    return {
        "vendor": VENDOR_NAME,
        "brand": norm_brand(brand),
        "sku": sku_clean,
        "mpn": sku_clean,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc_norm,
        "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
        "gtin14": upc_norm.zfill(14) if upc_norm else "",
        "order_method": "HAS_UPC" if upc_norm else "ORDER_BY_MPN",
        "title": title_clean[:180],
        "unit_cost": unit_cost,
        "wholesale_cost": unit_cost,
        "pack_price": round(price, 4),
        "pack_qty": case_qty,
        "case_qty": case_qty,
        "in_stock": "YES",
        "direct_url": direct_url or BASE_URL,
    }


def scrape_shopify_products_json(sess: requests.Session, max_items: int, blocked: Set[str]) -> List[Dict[str, Any]]:
    found: Dict[str, Dict[str, Any]] = {}
    endpoints = [f"{BASE_URL}/products.json"] + [
        f"{BASE_URL}/collections/{h}/products.json" for h in COLLECTION_HANDLES
    ]

    for ep in endpoints:
        if len(found) >= max_items:
            break
        page = 1
        while len(found) < max_items and page <= 40:
            try:
                r = sess.get(f"{ep}?limit=250&page={page}", timeout=22)
                if r.status_code != 200 or "application/json" not in (r.headers.get("Content-Type") or ""):
                    break
                products = r.json().get("products") or []
                if not products:
                    break
                for prod in products:
                    brand = str(prod.get("vendor") or "Karat").strip()
                    base_title = clean_title(prod.get("title") or "")
                    handle = str(prod.get("handle") or "").strip()
                    if not base_title or is_blocked(brand, base_title, blocked):
                        continue
                    for var in prod.get("variants") or []:
                        v_title = clean_title(var.get("title") or "")
                        title = base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                        try:
                            price = float(var.get("price") or 0)
                        except (TypeError, ValueError):
                            price = 0.0
                        sku = str(var.get("sku") or var.get("id") or handle).strip()
                        rec = build_sku_record(
                            brand=brand,
                            sku=sku,
                            title=title,
                            price=price,
                            upc=str(var.get("barcode") or ""),
                            direct_url=f"{BASE_URL}/products/{handle}" if handle else BASE_URL,
                        )
                        if rec:
                            key = f"{rec['sku']}::{rec['title'][:55]}"
                            if key not in found:
                                found[key] = rec
                        if len(found) >= max_items:
                            break
                logger.info("LollicupStore %s (page %d) -> total unique SKUs: %d", ep.replace(BASE_URL, ""), page, len(found))
                if len(products) < 250:
                    break
                page += 1
                time.sleep(0.35)
            except Exception as exc:
                logger.warning("LollicupStore JSON pagination ended on %s page %d: %s", ep, page, exc)
                break

    return list(found.values())[:max_items]


def scrape_html_fallback(sess: requests.Session, max_items: int, max_pages: int, blocked: Set[str]) -> List[Dict[str, Any]]:
    urls: List[str] = []
    seen: Set[str] = set()
    for term in SEARCH_TERMS:
        for page in range(1, max_pages + 1):
            try:
                r = sess.get(f"{BASE_URL}/search?q={quote_plus(term)}&page={page}", timeout=20)
                if r.status_code != 200:
                    break
                soup = BeautifulSoup(r.text, "html.parser")
                added = 0
                for a in soup.find_all("a", href=True):
                    href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
                    if BASE_URL in href and "/products/" in href.lower() and href not in seen:
                        seen.add(href)
                        urls.append(href)
                        added += 1
                if added == 0:
                    break
                time.sleep(0.35)
            except Exception:
                break

    records: List[Dict[str, Any]] = []
    for url in urls[:max_items]:
        try:
            r = sess.get(url, timeout=18)
            if r.status_code != 200:
                continue
            soup = BeautifulSoup(r.text, "html.parser")
            h1 = soup.find("h1")
            title = clean_title(h1.get_text(" ", strip=True)) if h1 else ""
            if not title:
                continue
            full_text = re.sub(r"\s+", " ", soup.get_text(" ", strip=True))
            brand = "Tea Zone" if "tea zone" in title.lower() else "Karat"
            if is_blocked(brand, title, blocked):
                continue
            price = parse_price(full_text)
            item_code = url.rstrip("/").split("/")[-1].upper()
            upc_m = re.search(r"(?:UPC|GTIN|Barcode)\s*:?\s*(\d{11,14})", full_text, re.I)
            rec = build_sku_record(
                brand=brand,
                sku=item_code,
                title=title,
                price=price,
                upc=upc_m.group(1) if upc_m else "",
                direct_url=url,
            )
            if rec:
                records.append(rec)
        except Exception:
            continue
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
        mpn = str(r.get("mpn") or r.get("sku") or "").strip().upper()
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
            round(float(r["unit_cost"]), 4),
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
        logger.info("Backfilled %d missing raw_upc values into existing LollicupStore queue rows.", backfilled_upcs)
    return inserted


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No LollicupStore rows scraped; skipping file overwrite.")
        return

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    pq_path = INDEXED_DIR / "lollicupstore_normalized.parquet"
    if pq_path.exists():
        try:
            old_df = pd.read_parquet(pq_path)
            if "sku" in old_df.columns and "title" in old_df.columns:
                dfs.append(old_df)
        except Exception:
            pass

    df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["sku", "title"], keep="first")
    for p in (
        INCOMING_DIR / "LollicupStore_Catalog.csv",
        INDEXED_DIR / "LollicupStore_Catalog.csv",
        INDEXED_DIR / "lollicupstore_normalized.csv",
    ):
        df.to_csv(p, index=False)
    try:
        df.to_parquet(pq_path, index=False)
    except Exception:
        pass
    enq = enqueue_to_sqlite(rows)
    logger.info("Saved %d normalized LollicupStore SKUs to incoming/ and indexed/ (enqueued %d into SQLite queue).", len(df), enq)


def keepa_request_with_retry(
    method: str, url: str, params: Dict[str, Any], json_body: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    for attempt in range(1, 16):
        try:
            if method == "POST":
                resp = requests.post(url, params=params, json=json_body, headers={"Content-Type": "application/json"}, timeout=45)
            else:
                resp = requests.get(url, params=params, timeout=35)
        except Exception:
            time.sleep(6)
            continue

        if resp.status_code == 429:
            wait_sec = 65
            try:
                rm = int(resp.json().get("refillIn") or 0)
                if rm > 0:
                    wait_sec = max(20, int(rm / 1000) + 6)
            except Exception:
                pass
            logger.info("[KEEPA-429] Token bucket empty (%d/15). Waiting %ds...", attempt, wait_sec)
            time.sleep(wait_sec)
            continue

        resp.raise_for_status()
        data = resp.json()
        if isinstance(data.get("tokensLeft"), (int, float)) and data["tokensLeft"] <= 5:
            logger.info("[KEEPA-PACE] tokensLeft=%s; sleeping 15s...", data["tokensLeft"])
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
            chunk, is_last = leads[i : i + 40], (i + 40) >= len(leads)
            for attempt in range(1, 5):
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
                time.sleep(5 * attempt)
            time.sleep(1.5)
    finally:
        try:
            fcntl.flock(s_lock, fcntl.LOCK_UN)
            s_lock.close()
        except Exception:
            pass


def run_lollicup_keepa_finder(blocked: Set[str], catalog_lookup: Dict[str, float], pages: int = 3) -> int:
    if not KEEPA_API_KEY:
        return 0
    clean_brands = [b for b in LOLLICUP_BRANDS if not is_blocked(b, b, blocked)]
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
            "perPage": 100,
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
            logger.info("[LOLLICUP-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("LollicupStore Keepa Finder error: %s", e)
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
            title = clean_title(prod.get("title") or "")
            if len(asin) != 10 or not title or is_blocked(brand, title, blocked):
                continue
            seen.add(asin)
            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            upc = next((normalize_upc(c) for fld in ("upcList", "eanList") for c in (prod.get(fld) or []) if normalize_upc(c)), "")
            if round((prod.get("packageWeight") or prod.get("itemWeight") or 0) / 453.592, 2) > 10.0:
                continue

            stats = prod.get("stats") or {}
            current, avg90 = stats.get("current") or [], stats.get("avg90") or []
            bb_c = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            a90_c = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_c)
            bb = min(round(bb_c / 100.0, 2), round(a90_c / 100.0, 2)) if a90_c > 0 else round(bb_c / 100.0, 2)
            if bb < 13.50:
                continue

            real_cost = catalog_lookup.get(upc) or catalog_lookup.get(re.sub(r"[^A-Z0-9]", "", mpn.upper())) or 0.0
            has_verified_cost = real_cost > 0.25
            fba, fbm = max(0, int(stats.get("offerCountFBA") or 0)), max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(fba + fbm, int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0))
            if total_sellers < 2 or not ((fba == 0 and fbm >= 2) or (1 <= fba <= 7)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 8.0:
                continue

            pack_count = parse_pack_qty(title)
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.45, 2)
            cogs_ratio = landed_cogs / bb if bb > 0 else 0.0
            ref_fee = round(bb * 0.15, 2)
            fba_c = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_c / 100.0, 2) if fba_c > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            fba_fee = round(base_fba * 1.035 + (0.38 if bb < 15.0 else 0.0), 2)

            net_profit = round(bb - ref_fee - fba_fee - landed_cogs, 2)
            roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
            if net_profit < float(MIN_VERIFIED_NET_PROFIT) or roi_pct < 25.0:
                continue

            monthly_pool = round(vel * net_profit, 2)
            if (our_share * net_profit) < float(MIN_VERIFIED_PROFIT_POOL):
                continue

            lookup = mpn or upc or title[:45]
            lc_url = f"{BASE_URL}/search?q={quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"

            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "QUARANTINED_PACK_CHECK"
                conf_tier = "[QUARANTINED — SUB-15% COGS]"
            else:
                lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
                conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA FOODSERVICE DISCOVERY]"

            cost_label = (
                f"Verified LollicupStore Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify LollicupStore Quote)"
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
                "avg90_bb": round(a90_c / 100.0, 2),
                "wholesale_cost": landed_cogs,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "vendor": VENDOR_NAME,
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": lc_url,
                "notes": f"{order_tag} {cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {lc_url}",
            })
        time.sleep(1.5)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if not qualified:
        return 0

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
    logger.info("Saved %d LollicupStore leads (%d pushed, %d quarantined).", len(qualified), len(to_push), len(qualified) - len(to_push))
    return len(qualified)


def main() -> None:
    parser = argparse.ArgumentParser(description="LollicupStore Full B2B Catalog Scraper + Keepa Discovery (v3.7)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=6)
    parser.add_argument("--keepa-pages", type=int, default=3)
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip Keepa/matcher/sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another LollicupStoreScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        sess = requests.Session()
        sess.headers.update(HEADERS)
        req_proxies = get_requests_proxies()
        if req_proxies:
            sess.proxies.update(req_proxies)
        sess = login_lollicup_session(sess)

        records = scrape_shopify_products_json(sess, max_items=args.max_items, blocked=blocked)
        if not records:
            records = scrape_html_fallback(sess, max_items=args.max_items, max_pages=args.max_pages, blocked=blocked)

        save_catalog(records)
        has_any_upc = any(bool(r.get("upc")) for r in records)
        catalog_lookup = {r["upc"]: float(r["unit_cost"]) for r in records if r.get("upc")}
        catalog_lookup.update({r["clean_mpn"]: float(r["unit_cost"]) for r in records if r.get("clean_mpn")})

        keepa_leads = 0
        if not args.skip_pipeline:
            keepa_leads = run_lollicup_keepa_finder(blocked, catalog_lookup, pages=args.keepa_pages)
        logger.info("LollicupStore v3.7 complete: portal_skus=%d, has_upcs=%s, keepa_leads=%d", len(records), has_any_upc, keepa_leads)

        if args.run_pipeline and not args.skip_pipeline and (len(records) > 0 or keepa_leads > 0):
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
