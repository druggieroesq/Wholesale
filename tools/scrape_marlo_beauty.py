#!/usr/bin/env python3
"""
tools/scrape_marlo_beauty.py (v3.8 — Live /c... Category Discovery + Safe Upsert + Word-Boundary Blocklist)
-------------------------------------------------------------------------------------------------------------
Upgrades in v3.8:
- Replaces dead category URLs (404) with Marlo Beauty's live `/c<id>` URL format.
- Adds `discover_live_category_urls()` to auto-discover live `/c<id>` category links from
  the authenticated homepage so future URL slug changes don't yield `portal_skus=0`.
- Bumps `USER_AGENT` to match modern Chromium/Edge.
- Preserves v3.7 safe upsert (`upsert_verified_deal_safe`), word-boundary `is_blocked()`,
  `--run-pipeline` gate, vendor-specific `MARLO_USER` / `MARLO_PASS`, Parquet merge guard,
  `COGS / Buy Box >= 15%` guard, `MARLO_COOKIE`, and `RESIDENTIAL_PROXY` support.
"""

import argparse
import fcntl
import html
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

VENDOR_NAME = "MARLO BEAUTY SUPPLY"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MarloBeautyScraper: %(message)s",
)
logger = logging.getLogger("MarloBeautyScraper")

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

OUT_CSV = INCOMING_DIR / "Marlo_Beauty_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Marlo_Beauty_Catalog.csv"
NORM_CSV = INDEXED_DIR / "marlo_beauty_normalized.csv"
NORM_PQ = INDEXED_DIR / "marlo_beauty_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SEEN_ASINS_FILE = DATA_DIR / "marlo_beauty_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_marlo_beauty.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

BASE_URL = "https://www.marlobeauty.com"
MARLO_COOKIE = (os.getenv("MARLO_COOKIE") or "").strip().strip('"').strip("'")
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

# Fallback live `/c...` category URLs (auto-augmented from homepage in v3.8)
CATEGORY_URLS = [
    f"{BASE_URL}/apparel/barber-apparel/c2_185",
    f"{BASE_URL}/apparel/salon-apparel/c2_1021",
    f"{BASE_URL}/apparel/spa-apparel/c2_1057",
    f"{BASE_URL}/appliances/clippers-trimmers/c16_18",
    f"{BASE_URL}/appliances/clippers-trimmers/blades-attachments/c16_18_918",
    f"{BASE_URL}/appliances/clippers-trimmers/clippers/c16_18_916",
    f"{BASE_URL}/appliances/clippers-trimmers/trimmers/c16_18_917",
    f"{BASE_URL}/appliances/clippers-trimmers/shavers/c16_18_1654",
    f"{BASE_URL}/appliances/hair-dryers/c16_129",
    f"{BASE_URL}/barber/c35",
    f"{BASE_URL}/barber/aftershaves-colognes/c35_1615",
    f"{BASE_URL}/barber/barber-basics/c35_221",
    f"{BASE_URL}/barber/beard-body/c35_934",
    f"{BASE_URL}/barber/men-s-haircare-hair-color/c35_935",
]

SEARCH_TERMS = [
    "babylisspro",
    "andis clipper",
    "wahl trimmer",
    "olaplex",
    "redken",
    "matrix biolage",
    "chi silk",
    "biosilk",
    "gi gi wax",
    "satin smooth",
    "cnd shellac",
    "opi gel",
    "barbicide",
    "cricket comb",
    "ibd builder gel",
    "joico",
    "kenra",
    "paul mitchell",
    "schwarzkopf",
    "wella",
    "moroccanoil",
    "american crew",
    "clubman pinaud",
    "oster clipper",
]

MARLO_SALON_BRANDS = [
    "BaBylissPRO",
    "Andis",
    "Wahl",
    "Olaplex",
    "Redken",
    "Matrix",
    "Biolage",
    "CHI",
    "BioSilk",
    "GiGi",
    "Satin Smooth",
    "CND",
    "OPI",
    "Barbicide",
    "Joico",
    "Kenra",
    "Paul Mitchell",
    "Schwarzkopf",
    "Wella",
    "American Crew",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36 Edg/158.0.0.0"
)


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific MARLO_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("MARLO_USER", "MARLO_EMAIL")
    pwd = first("MARLO_PASS", "MARLO_PASSWORD")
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


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    """Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in ("MARLO", "MARLO BEAUTY", VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    """Safe upsert that never revives rejected, IP-blocked, or finalized rows."""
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


def parse_price(val: Any) -> float:
    if isinstance(val, (int, float)):
        return float(val) if float(val) > 0 else 0.0
    if isinstance(val, dict):
        for k in ("without_tax", "with_tax", "value", "price", "amount", "sale_price"):
            if val.get(k) is not None:
                v = parse_price(val[k])
                if v > 0:
                    return v
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(val or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 144:
            return val
    return 1


def is_session_authenticated(sess: requests.Session) -> bool:
    try:
        r = sess.get(f"{BASE_URL}/account.php?action=order_status", timeout=20, allow_redirects=True)
        html_low = r.text.lower()
        if "login.php" not in r.url.lower() and ("sign out" in html_low or "log out" in html_low or "order status" in html_low):
            return True
    except Exception:
        pass
    return False


def create_authenticated_marlo_session() -> requests.Session:
    sess = requests.Session()
    sess.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": f"{BASE_URL}/",
    })
    req_proxies = get_requests_proxies()
    if req_proxies:
        sess.proxies.update(req_proxies)

    if MARLO_COOKIE:
        for part in MARLO_COOKIE.split(";"):
            if "=" in part:
                k, v = part.strip().split("=", 1)
                sess.cookies.set(k.strip(), v.strip(), domain=".marlobeauty.com")
        if is_session_authenticated(sess):
            logger.info("Authenticated Marlo Beauty session via MARLO_COOKIE.")
            return sess
        logger.warning("MARLO_COOKIE expired or invalid — falling back to MARLO_USER / DISTRIBUTOR_USER login...")

    dist_user, dist_pass = get_distributor_credentials()
    if not dist_user or not dist_pass:
        logger.warning("MARLO_USER / DISTRIBUTOR_USER not set; continuing with public session + Keepa discovery.")
        return sess

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("Playwright not installed; continuing with requests session.")
        return sess

    try:
        logger.info(f"Attempting headless Playwright B2B login (HTTP/1.1 mode) as {dist_user} at {BASE_URL}/login.php...")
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
                logger.info("Routing Marlo Beauty Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])
            browser = p.chromium.launch(**launch_kwargs)
            ctx = browser.new_context(
                user_agent=USER_AGENT,
                viewport={"width": 1366, "height": 900},
                ignore_https_errors=True,
            )
            page = ctx.new_page()
            page.goto(f"{BASE_URL}/login.php", wait_until="domcontentloaded", timeout=35000)
            page.wait_for_timeout(2000)

            email_loc = page.locator(
                "#login_email:visible, input[name='login_email']:visible, input[type='email']:visible, input[name*='email' i]:visible"
            ).first
            pass_loc = page.locator(
                "#login_pass:visible, input[name='login_pass']:visible, input[type='password']:visible"
            ).first

            if email_loc.count() > 0 and pass_loc.count() > 0:
                email_loc.fill(dist_user, timeout=12000)
                pass_loc.fill(dist_pass, timeout=12000)
                submit_btn = page.locator(
                    "input[type='submit']:visible, button[type='submit']:visible, button:has-text('Sign in'):visible, button:has-text('Log in'):visible"
                ).first
                if submit_btn.count() > 0:
                    submit_btn.click(timeout=12000)
                else:
                    page.keyboard.press("Enter")
                page.wait_for_timeout(5000)

            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".marlobeauty.com"))

            html_low = page.content().lower()
            curr_url = page.url.lower()
            browser.close()

            if ("login.php" not in curr_url and ("sign out" in html_low or "log out" in html_low or "account.php" in html_low)) or is_session_authenticated(sess):
                logger.info(f"Authenticated Marlo Beauty B2B session for {dist_user}.")
            else:
                logger.warning("Marlo Beauty login did not confirm sign-out token; continuing with collected cookies.")
    except Exception as exc:
        logger.warning(f"Marlo Beauty Playwright login notice: {exc}")

    return sess


def discover_live_category_urls(session: requests.Session) -> List[str]:
    """v3.8: Fetches live `/c<id>` category URLs from Marlo Beauty's homepage."""
    discovered: Set[str] = set()
    try:
        r = session.get(f"{BASE_URL}/", timeout=20)
        if r.status_code == 200 and r.text:
            soup = BeautifulSoup(r.text, "html.parser")
            for a in soup.find_all("a", href=True):
                href = urljoin(BASE_URL, a["href"].strip()).split("?")[0].split("#")[0].rstrip("/")
                if href.startswith(f"{BASE_URL}/") and re.search(r"/c\d+(?:_\d+)?$", href):
                    discovered.add(href)
    except Exception as exc:
        logger.warning(f"Could not auto-discover live Marlo category URLs: {exc}")

    if discovered:
        merged = sorted(discovered)
        logger.info(f"Auto-discovered {len(merged)} live Marlo Beauty /c... category URLs.")
        return merged
    return list(CATEGORY_URLS)


def extract_cards_from_html(html_doc: str, blocked: Set[str], inbound_per_unit: float) -> List[Dict[str, Any]]:
    soup = BeautifulSoup(html_doc, "html.parser")
    rows: List[Dict[str, Any]] = []

    for card in soup.select(".product, .productGrid .product, article.card, [data-product-id], li.product"):
        link_el = card.select_one("h4.card-title a, .card-title a, a[href]")
        if not link_el:
            continue
        href = urljoin(BASE_URL, link_el.get("href", "").split("?")[0].split("#")[0])
        title = clean_title(link_el.get_text(" ", strip=True))
        if len(title) < 4:
            continue

        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        brand_el = card.select_one(".card-text[data-test-info-type='brandName'], .brand, [data-brand]")
        brand = brand_el.get_text(" ", strip=True) if brand_el else title.split()[0]
        if is_blocked(brand, title, blocked):
            continue

        price = 0.0
        for sel in ("[data-product-price-without-tax]", ".price--withoutTax", ".price--main", ".price"):
            p_el = card.select_one(sel)
            if p_el:
                price = parse_price(p_el.get_text(" ", strip=True))
                if price > 0:
                    break
        if price <= 0:
            price = parse_price(card_text)
        if price <= 0.50:
            continue

        sku_raw = str(card.get("data-sku") or card.get("data-product-id") or "").strip().upper()
        if not sku_raw:
            sku_m = re.search(r"(?:SKU|Item\s*#|Part\s*#)\s*:?\s*([A-Z0-9\-]{3,24})", card_text, re.I)
            if sku_m:
                sku_raw = sku_m.group(1).upper()
            else:
                slug = href.rstrip("/").split("/")[-1]
                sku_raw = re.sub(r"[^A-Z0-9\-]", "", slug.upper())[:24]

        mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku_raw)
        upc_m = re.search(r"\b(\d{12,14})\b", card_text)
        upc = normalize_upc(upc_m.group(1)) if upc_m else ""
        pack_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round((price / pack_qty) + inbound_per_unit, 4)

        rows.append({
            "vendor": VENDOR_NAME,
            "brand": norm_brand(brand),
            "sku": sku_raw,
            "mpn": sku_raw,
            "mpn_clean": mpn_alnum,
            "clean_mpn": mpn_alnum,
            "upc": upc,
            "upc_gtin14": upc.zfill(14) if upc else "",
            "gtin14": upc.zfill(14) if upc else "",
            "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
            "title": title[:180],
            "wholesale_cost": unit_cost,
            "unit_cost": unit_cost,
            "pack_price": round(price, 4),
            "pack_qty": pack_qty,
            "case_qty": pack_qty,
            "in_stock": "YES",
            "direct_url": href,
        })
    return rows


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
        logger.info(f"Backfilled {backfilled_upcs} missing raw_upc values into existing Marlo Beauty queue rows.")
    return inserted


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


def run_marlo_keepa_finder(blocked: Set[str], catalog_lookup: Dict[str, float], pages: int = 3) -> int:
    if not KEEPA_API_KEY:
        return 0
    clean_brands = [b for b in MARLO_SALON_BRANDS if not is_blocked(b, b, blocked)]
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
            logger.info("[MARLO-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("Marlo Beauty Keepa Finder error: %s", e)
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
            marlo_url = f"{BASE_URL}/search.php?search_query={quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"

            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "QUARANTINED_PACK_CHECK"
                conf_tier = "[QUARANTINED — SUB-15% COGS]"
            else:
                lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
                conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA SALON DISCOVERY]"

            cost_label = (
                f"Verified Marlo Beauty Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify Marlo Salon Quote)"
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
                "direct_url": marlo_url,
                "notes": f"{order_tag} {cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {marlo_url}",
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
    logger.info("Saved %d Marlo Beauty Supply leads (%d pushed, %d quarantined).", len(qualified), len(to_push), len(qualified) - len(to_push))
    return len(qualified)


def run_marlo_beauty_ingestion(
    max_items: int = 15000,
    max_pages: int = 6,
    keepa_pages: int = 3,
    inbound_per_unit: float = 0.35,
    dry_run: bool = False,
    skip_pipeline: bool = False,
    run_pipeline: bool = False,
) -> int:
    logger.info("Starting authenticated full-catalog Marlo Beauty Supply scrape (v3.8)...")
    blocked = load_blocked_brands()
    session = create_authenticated_marlo_session()

    collected: Dict[str, Dict[str, Any]] = {}
    targets: List[str] = discover_live_category_urls(session)
    for term in SEARCH_TERMS:
        targets.append(f"{BASE_URL}/search.php?search_query={quote_plus(term)}")

    for base_target in targets:
        if len(collected) >= max_items:
            break
        for pg in range(1, max_pages + 1):
            if len(collected) >= max_items:
                break
            sep = "&" if "?" in base_target else "?"
            url = f"{base_target}{sep}page={pg}" if pg > 1 else base_target
            try:
                resp = session.get(url, timeout=25)
                if resp.status_code != 200:
                    break
                batch = extract_cards_from_html(resp.text, blocked, inbound_per_unit)
                added = 0
                for item in batch:
                    if len(collected) >= max_items:
                        break
                    key = f"{item['sku']}::{item['title'][:55]}"
                    if key not in collected:
                        collected[key] = item
                        added += 1
                if added > 0:
                    logger.info(f"Marlo Beauty {base_target} (p.{pg}) -> +{added} SKUs (total={len(collected):,})")
                if added == 0:
                    break
                time.sleep(0.35)
            except Exception as exc:
                logger.warning(f"Marlo Beauty fetch notice on {url}: {exc}")
                break

    rows = list(collected.values())
    has_any_upc = False
    if rows and not dry_run:
        df_new = pd.DataFrame(rows)
        dfs = [df_new]
        if NORM_PQ.exists():
            try:
                old_df = pd.read_parquet(NORM_PQ)
                if "sku" in old_df.columns and "title" in old_df.columns:
                    dfs.append(old_df)
            except Exception:
                pass
        df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["sku", "title"], keep="first")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        try:
            df.to_parquet(NORM_PQ, index=False)
        except Exception:
            pass
        enq = enqueue_to_sqlite(rows)
        has_any_upc = bool((df["upc"].astype(str).str.len() >= 11).any()) if "upc" in df.columns else False
        logger.info(
            f"Saved {len(df):,} Marlo Beauty SKUs -> {INDEXED_CSV} & {NORM_PQ} "
            f"(enqueued {enq:,} into queue | has_upcs={has_any_upc})."
        )

    catalog_lookup: Dict[str, float] = {}
    if NORM_PQ.exists():
        try:
            df_ex = pd.read_parquet(NORM_PQ)
            for _, r in df_ex.iterrows():
                c = float(r.get("unit_cost") or 0.0)
                if c > 0.25:
                    u = normalize_upc(r.get("upc"))
                    m = re.sub(r"[^A-Z0-9]", "", str(r.get("clean_mpn") or r.get("mpn") or "").upper())
                    if u:
                        catalog_lookup[u] = c
                        has_any_upc = True
                    if m:
                        catalog_lookup[m] = c
        except Exception:
            pass
    for r in rows:
        if r.get("upc"):
            catalog_lookup[r["upc"]] = float(r["unit_cost"])
            has_any_upc = True
        if r.get("clean_mpn"):
            catalog_lookup[r["clean_mpn"]] = float(r["unit_cost"])

    keepa_leads = run_marlo_keepa_finder(blocked, catalog_lookup, pages=keepa_pages) if (not dry_run and not skip_pipeline) else 0
    logger.info("Marlo Beauty v3.8 complete: portal_skus=%d, keepa_leads=%d", len(rows), keepa_leads)

    if run_pipeline and not dry_run and not skip_pipeline and (len(rows) > 0 or keepa_leads > 0):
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

    return len(rows) + keepa_leads


def main() -> None:
    parser = argparse.ArgumentParser(description="Authenticated Marlo Beauty Supply Catalog Scraper (v3.8)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=6)
    parser.add_argument("--keepa-pages", type=int, default=3)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip Keepa/matcher/sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another MarloBeautyScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        run_marlo_beauty_ingestion(
            max_items=args.max_items,
            max_pages=args.max_pages,
            keepa_pages=args.keepa_pages,
            inbound_per_unit=args.inbound_per_unit,
            dry_run=args.dry_run,
            skip_pipeline=args.skip_pipeline,
            run_pipeline=args.run_pipeline,
        )
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
