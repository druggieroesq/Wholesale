#!/usr/bin/env python3
"""
tools/scrape_marlo_beauty.py (v3.1 — HTTP/1.1 Playwright Login + Direct Parquet Export + Safe Sync)
---------------------------------------------------------------------------------------------------
- Authenticates into Marlo Beauty Supply (`marlobeauty.com`) via `MARLO_COOKIE` (`ecosid=...`),
  form POST `/login.php?action=process` (`MARLO_USER`/`DISTRIBUTOR_USER` + `MARLO_PASS`/`DISTRIBUTOR_PASS`),
  or automatic headless Playwright Chromium (`--disable-http2`) login fallback.
- Strict fail-closed authentication guard: verifies `logoff.php` / `Log Off` session presence so
  unauthenticated `$0.00` retail pages are never scraped.
- Discovers all live `/p\d+/` product URLs via XML sitemaps + full paginated (`?page=N`)
  `/manufacturers.php` (`/b\d+/`) and recursive category trees (`/c\d+/`).
- Normalizes multi-pack/box pricing to true per-unit COGS (+ inbound freight), enforces the 5-Layer
  Marketplace Restriction Shield + IP blocklist, and flags beauty hazmat items.
- Exports clean CSVs to `incoming/Marlo_Beauty_Catalog.csv`, `indexed/Marlo_Beauty_Catalog.csv`, and
  `indexed/marlo_beauty_normalized.csv/.parquet`, and registers SKUs in SQLite `catalog_ingest_queue`.
"""

import argparse
import fcntl
import json
import logging
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import unicodedata
import xml.etree.ElementTree as ET
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qs, urlencode, urljoin, urlparse, urlunparse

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
    format="%(asctime)s [%(levelname)s] MarloBeautyScraper: %(message)s"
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
REJECT_LOG_CSV = DATA_DIR / "reports" / "marlo_beauty_restricted_skipped.csv"
REJECT_LOG_CSV.parent.mkdir(parents=True, exist_ok=True)
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path("/tmp/scrape_marlo_beauty.lock")

BASE_URL = "https://www.marlobeauty.com"
LOGIN_PAGE_URL = f"{BASE_URL}/login.php"
LOGIN_POST_URL = f"{BASE_URL}/login.php?action=process"
MANUFACTURERS_URL = f"{BASE_URL}/manufacturers.php"
SITEMAP_CANDIDATES = [
    f"{BASE_URL}/sitemap.xml",
    f"{BASE_URL}/sitemap_products.xml",
    f"{BASE_URL}/sitemap_index.xml",
]

HAZMAT_KEYWORDS = (
    "aerosol", "flammable", "acetone", "peroxide", "developer 20", "developer 30",
    "developer 40", "20 volume", "30 volume", "40 volume", "pressurized",
    "monomer", "ethyl methacrylate", "barbicide", "bleach powder", "lightener powder",
    "alcohol 99%", "isopropyl alcohol", "combustible"
)

MARKETPLACE_RESTRICTION_PATTERNS = [
    r"not\s+(?:eligible|allowed|permitted|authorized|approved)\s+(?:for|to\s+sell\s+on|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"no\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"(?:amazon|ebay|3rd\s*party|third\s*party)\s+(?:sales\s+)?(?:are\s+)?(?:not\s+allowed|not\s+permitted|not\s+eligible|prohibited|restricted|forbidden|blocked)",
    r"prohibited\s+(?:from|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"restricted\s+(?:from|on)\s+(?:amazon|ebay|walmart|3rd\s*party|third\s*party|online\s+marketplace)",
    r"(?:for\s+)?(?:licensed\s+)?(?:salon|professional)\s+use\s+only\s*[-–—:]\s*not\s+for\s+(?:retail\s+)?resale",
    r"not\s+for\s+(?:online\s+)?resale",
    r"cannot\s+be\s+(?:sold|listed)\s+on\s+(?:amazon|ebay|3rd\s*party|third\s*party)",
]

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def norm_brand(b: Any) -> str:
    s = unicodedata.normalize("NFKD", str(b or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def load_blocked_brands() -> Tuple[Set[str], List[str]]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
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
    multi_word = [b for b in sorted(blocked) if len(b) >= 4]
    return blocked, multi_word


def is_brand_blocked(brand: str, blocked: Set[str], multi_word: List[str]) -> bool:
    b = norm_brand(brand)
    if not b or len(b) < 2:
        return True
    if b in blocked:
        return True
    for entry in multi_word:
        if b == entry or b.startswith(entry + " ") or (" " + entry) in b:
            return True
    return False


def get_with_backoff(session: requests.Session, url: str, timeout: int = 25) -> Optional[requests.Response]:
    for attempt in range(1, 5):
        try:
            resp = session.get(url, timeout=timeout, allow_redirects=True)
            if resp.status_code == 429:
                wait_s = 12 * attempt
                logger.warning(f"Rate limited (HTTP 429) on {url} — sleeping {wait_s}s before retry {attempt}/4...")
                time.sleep(wait_s)
                continue
            return resp
        except Exception as exc:
            logger.warning(f"Request error ({url}): {exc}")
            time.sleep(2 * attempt)
    return None


def _login_marlo_playwright(session: requests.Session, user: str, pwd: str) -> bool:
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        return False

    logger.info(f"Attempting headless Playwright B2B login (HTTP/1.1 mode) at {LOGIN_PAGE_URL}...")
    try:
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
                ignore_https_errors=True,
            )
            page = ctx.new_page()
            page.goto(LOGIN_PAGE_URL, wait_until="domcontentloaded", timeout=45000)
            page.wait_for_timeout(2000)

            email_loc = page.locator("input[name='email_address']:visible, input[type='email']:visible, input[name*='email' i]:visible").first
            pass_loc = page.locator("input[name='password']:visible, input[type='password']:visible").first
            if email_loc.count() > 0 and pass_loc.count() > 0:
                email_loc.fill(user, timeout=12000)
                pass_loc.fill(pwd, timeout=12000)
                page.locator("button[type='submit']:visible, input[type='submit']:visible, input[type='image']:visible").first.click(timeout=12000)
                page.wait_for_timeout(4500)

            html_low = page.content().lower()
            cookies = ctx.cookies()
            browser.close()

            if "logoff.php" in html_low or "log off" in html_low:
                for c in cookies:
                    session.cookies.set(c["name"], c["value"], domain=c.get("domain", "www.marlobeauty.com"), path=c.get("path", "/"))
                logger.info("Authenticated Marlo Beauty pro wholesale session verified via Playwright.")
                return True
    except Exception as exc:
        logger.warning(f"Playwright Marlo login error: {exc}")
    return False


def create_authenticated_marlo_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(HEADERS)

    raw_cookie = os.getenv("MARLO_COOKIE", "").strip().strip('"').strip("'")
    if raw_cookie:
        for part in raw_cookie.split(";"):
            if "=" in part:
                k, v = part.strip().split("=", 1)
                session.cookies.set(k.strip(), v.strip(), domain="www.marlobeauty.com")
        try:
            check = session.get(BASE_URL, timeout=15).text.lower()
            if "logoff.php" in check or "log off" in check:
                logger.info("Authenticated Marlo Beauty pro session verified via MARLO_COOKIE (FAIL-CLOSED guard passed).")
                return session
        except Exception:
            pass
        logger.warning("MARLO_COOKIE expired or invalid — falling back to MARLO_USER / DISTRIBUTOR_USER login...")

    user = (
        os.getenv("MARLO_USER")
        or os.getenv("MARLO_EMAIL")
        or os.getenv("DISTRIBUTOR_USER")
        or ""
    ).strip().strip('"').strip("'")
    pwd = (
        os.getenv("MARLO_PASS")
        or os.getenv("MARLO_PASSWORD")
        or os.getenv("DISTRIBUTOR_PASS")
        or ""
    ).strip().strip('"').strip("'")

    if not user or not pwd:
        raise RuntimeError(
            "FAIL-CLOSED: Missing valid MARLO_COOKIE or MARLO_USER/DISTRIBUTOR_USER & password in environment variables."
        )

    try:
        session.get(BASE_URL, timeout=15)
        r0 = session.get(LOGIN_PAGE_URL, timeout=20)
        if r0.status_code == 200:
            soup = BeautifulSoup(r0.text, "html.parser")
            login_form = soup.find("form", {"name": "login"}) or soup.find("form", action=re.compile(r"login\.php", re.I))
            payload: Dict[str, str] = {}
            if login_form:
                for inp in login_form.find_all("input"):
                    if inp.get("name"):
                        payload[inp["name"]] = inp.get("value", "")

            payload["email_address"] = user
            payload["password"] = pwd
            payload["remember"] = "1"

            post_resp = session.post(
                LOGIN_POST_URL,
                data=payload,
                headers={"Referer": LOGIN_PAGE_URL, "Origin": BASE_URL},
                timeout=20,
                allow_redirects=True,
            )
            body_lower = post_resp.text.lower()
            is_logged_in = "logoff.php" in body_lower or "log off" in body_lower
            if not is_logged_in:
                check = session.get(BASE_URL, timeout=15).text.lower()
                is_logged_in = "logoff.php" in check or "log off" in check

            if is_logged_in:
                logger.info("Authenticated Marlo Beauty pro wholesale session verified via /login.php (FAIL-CLOSED guard passed).")
                return session
    except Exception as exc:
        logger.warning(f"HTTP Marlo login notice ({exc}); trying Playwright fallback...")

    if _login_marlo_playwright(session, user, pwd):
        return session

    raise RuntimeError(
        "FAIL-CLOSED: Marlo Beauty login did not establish an authenticated session. "
        "Verify MARLO_USER/MARLO_PASS or set MARLO_COOKIE='ecosid=...' in Railway Variables."
    )


def check_marketplace_eligibility(soup: BeautifulSoup, raw_html: str) -> Tuple[bool, str]:
    visible_text = " ".join(soup.get_text(" ", strip=True).split())
    for pat in MARKETPLACE_RESTRICTION_PATTERNS:
        m = re.search(pat, visible_text, re.IGNORECASE)
        if m:
            start = max(0, m.start() - 30)
            end = min(len(visible_text), m.end() + 50)
            return False, f"Page Notice: {visible_text[start:end]}"
    if re.search(r'"(?:amazonRestricted|thirdPartyRestricted|ebayRestricted)"\s*:\s*true', raw_html, re.IGNORECASE):
        return False, "JSON Flag: thirdPartyRestricted=true"
    return True, "ALLOWED_3RD_PARTY"


def set_page_param(base_listing_url: str, page_num: int) -> str:
    if page_num <= 1:
        return base_listing_url
    parsed = urlparse(base_listing_url)
    qs = parse_qs(parsed.query)
    qs["page"] = [str(page_num)]
    return urlunparse(parsed._replace(query=urlencode(qs, doseq=True)))


def discover_product_urls(
    session: requests.Session,
    blocked: Set[str],
    blocked_multi: List[str],
    max_urls: int = 0,
) -> List[str]:
    product_urls: List[str] = []
    seen_products: Set[str] = set()

    def add_product(u: str) -> bool:
        clean_u = u.split("#")[0].split("?")[0].rstrip("/")
        if re.search(r"/p\d+$", clean_u) and clean_u not in seen_products:
            seen_products.add(clean_u)
            product_urls.append(clean_u)
            return True
        return False

    for sm_url in SITEMAP_CANDIDATES:
        rs = get_with_backoff(session, sm_url, timeout=25)
        if not rs or rs.status_code != 200 or "<loc>" not in rs.text:
            continue
        try:
            root = ET.fromstring(rs.text)
            locs = [el.text.strip() for el in root.iter() if el.tag.endswith("loc") and el.text]
            sub_maps = [u for u in locs if u.endswith(".xml")]
            if sub_maps:
                for sub in sub_maps:
                    r_sub = get_with_backoff(session, sub, timeout=25)
                    if r_sub and r_sub.status_code == 200 and "<loc>" in r_sub.text:
                        s_root = ET.fromstring(r_sub.text)
                        for el in s_root.iter():
                            if el.tag.endswith("loc") and el.text:
                                add_product(urljoin(BASE_URL, el.text.strip()))
            else:
                for loc in locs:
                    add_product(urljoin(BASE_URL, loc))
            if product_urls:
                logger.info(f"XML Sitemap ({sm_url}) yielded {len(product_urls):,} Marlo Beauty /p\\d+/ URLs.")
                if max_urls > 0 and len(product_urls) >= max_urls:
                    return product_urls[:max_urls]
                break
        except Exception as exc:
            logger.debug(f"Sitemap parse skipped ({sm_url}): {exc}")

    listing_queue: deque[str] = deque()
    seen_listings: Set[str] = set()

    def enqueue_listing(u: str, label: str = ""):
        clean_u = u.split("#")[0].split("?")[0].rstrip("/")
        if not clean_u.startswith(BASE_URL):
            return
        if not re.search(r"/(?:b\d+|c\d+(?:_\d+)?)(?:/|$)", clean_u):
            return
        if label and is_brand_blocked(label, blocked, blocked_multi):
            return
        if clean_u not in seen_listings:
            seen_listings.add(clean_u)
            listing_queue.append(clean_u)

    rm = get_with_backoff(session, MANUFACTURERS_URL, timeout=25)
    if rm and rm.status_code == 200:
        sm = BeautifulSoup(rm.text, "html.parser")
        for a in sm.select("a[href]"):
            full = urljoin(BASE_URL, a.get("href", "").strip())
            enqueue_listing(full, a.get_text(strip=True))

    r0 = get_with_backoff(session, BASE_URL, timeout=25)
    if r0 and r0.status_code == 200:
        s0 = BeautifulSoup(r0.text, "html.parser")
        for a in s0.select("a[href]"):
            full = urljoin(BASE_URL, a.get("href", "").strip())
            enqueue_listing(full)

    logger.info(f"Seeded {len(listing_queue)} Marlo Beauty brand/category trees; crawling all pages (?page=1..40)...")

    scanned_trees = 0
    while listing_queue:
        if max_urls > 0 and len(product_urls) >= max_urls:
            break

        base_listing = listing_queue.popleft()
        scanned_trees += 1
        added_in_tree = 0

        for page_num in range(1, 41):
            if max_urls > 0 and len(product_urls) >= max_urls:
                break

            paged_url = set_page_param(base_listing, page_num)
            rl = get_with_backoff(session, paged_url, timeout=25)
            if rl is None or rl.status_code != 200:
                break

            sl = BeautifulSoup(rl.text, "html.parser")
            new_on_page = 0

            for a in sl.select("a[href]"):
                href = a.get("href", "").strip()
                if not href:
                    continue
                full = urljoin(BASE_URL, href)
                if add_product(full):
                    new_on_page += 1
                    added_in_tree += 1
                elif page_num == 1:
                    enqueue_listing(full)

            has_next = bool(
                sl.select_one(f'a[href*="page={page_num + 1}"]')
                or re.search(r"\bNext\b", sl.get_text(" ", strip=True), re.I)
            )
            if new_on_page == 0 or not has_next:
                break

            time.sleep(0.25)

        if scanned_trees % 20 == 0 or added_in_tree >= 50:
            logger.info(
                f"  Crawled {scanned_trees} trees (queue remaining={len(listing_queue)}) | "
                f"Total unique /p\\d+/ URLs={len(product_urls):,}"
            )
        time.sleep(0.2)

    return product_urls[:max_urls] if max_urls > 0 else product_urls


def parse_product_page(
    url: str,
    session: requests.Session,
    blocked: Set[str],
    blocked_multi: List[str],
    freight_per_unit: float = 0.65,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, str]]]:
    resp = get_with_backoff(session, url, timeout=20)
    if resp is None or resp.status_code != 200:
        return None, None

    html = resp.text
    if "logoff.php" not in html.lower() and "log off" not in html.lower():
        logger.warning(f"Session logged out on {url} — skipping.")
        return None, None

    soup = BeautifulSoup(html, "html.parser")
    page_text = soup.get_text("\n", strip=True)
    lower_text = page_text.lower()

    if "out of stock" in lower_text and "add to cart" not in lower_text:
        return None, None

    m_pid = re.search(r"/p(\d+)/?$", url)
    slug_mpn = f"MBS-{m_pid.group(1)}" if m_pid else url.strip("/").split("/")[-1][:32].upper()

    allowed, reason = check_marketplace_eligibility(soup, html)
    if not allowed:
        return None, {"sku": slug_mpn, "url": url, "reason": reason}

    title, brand, mpn, upc, price = "", "", "", "", 0.0

    for script in soup.find_all("script", type="application/ld+json"):
        if not script.string:
            continue
        try:
            data = json.loads(script.string)
            items = data if isinstance(data, list) else [data]
            for it in items:
                if isinstance(it, dict) and it.get("@type") == "Product":
                    title = str(it.get("name", "")).strip()
                    b_val = it.get("brand", "")
                    brand = str(b_val.get("name") if isinstance(b_val, dict) else b_val or "").strip()
                    mpn = str(it.get("sku") or it.get("mpn") or "").strip()
                    raw_upc = str(it.get("gtin12") or it.get("gtin13") or it.get("gtin14") or it.get("gtin") or it.get("upc") or "")
                    upc = re.sub(r"\D", "", raw_upc)
                    offers = it.get("offers", {})
                    if isinstance(offers, dict):
                        if "OUTOFSTOCK" in str(offers.get("availability", "")).upper():
                            return None, None
                        price = float(offers.get("price", 0.0) or 0.0)
                    elif isinstance(offers, list) and offers:
                        price = float(offers[0].get("price", 0.0) or 0.0)
                    break
        except Exception:
            continue

    if not title:
        h1 = soup.find("h1")
        title = h1.get_text(strip=True) if h1 else ""

    if not brand:
        m_br = re.search(r"Brand Name\s*:?\s*\n?\s*([A-Za-z0-9 &'.-]+)", page_text)
        if m_br:
            brand = m_br.group(1).strip()

    if not brand or is_brand_blocked(brand, blocked, blocked_multi):
        return None, None

    is_hazmat = any(k in title.lower() for k in HAZMAT_KEYWORDS)
    hazmat_flag = "HAZMAT_APPROVAL_REQ" if is_hazmat else "STANDARD_NON_HAZMAT"

    if price <= 0:
        for m_p in re.finditer(r"\$([0-9,]+\.[0-9]{2})", page_text):
            val = float(m_p.group(1).replace(",", ""))
            if val > 0:
                price = val
                break

    if not mpn:
        m_item = re.search(r"Item\s*#\s*:?\s*\n?\s*([A-Za-z0-9_-]{3,24})", page_text, re.IGNORECASE)
        mpn = m_item.group(1).strip() if m_item else slug_mpn

    if not upc:
        m_upc = re.search(r"\b(?:UPC|GTIN|Barcode)\s*:?\s*\n?\s*([0-9]{11,14})\b", page_text, re.IGNORECASE)
        if not m_upc:
            m_upc = re.search(r"\b(?:UPC|GTIN|barcode)[^0-9]{0,25}([0-9]{11,14})\b", html, re.IGNORECASE | re.DOTALL)
        if m_upc:
            upc = m_upc.group(1)

    if not title or price <= 0:
        return None, None

    pack_qty = 1
    m_pk = re.search(
        r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pack|pk|ct|count)\b",
        title,
        re.IGNORECASE,
    )
    if m_pk:
        val = int(m_pk.group(1) or m_pk.group(2))
        if 1 < val <= 48:
            pack_qty = val

    unit_cogs = round((price / pack_qty) + freight_per_unit, 2)
    final_mpn = (mpn or slug_mpn).upper()
    clean_upc = normalize_upc(upc)
    gtin14 = clean_upc.zfill(14) if clean_upc else ""

    return {
        "vendor": "MARLO BEAUTY SUPPLY",
        "brand": norm_brand(brand),
        "sku": final_mpn,
        "mpn": final_mpn,
        "clean_mpn": re.sub(r"[^A-Z0-9]", "", final_mpn),
        "upc": clean_upc,
        "gtin14": gtin14,
        "title": title[:180],
        "wholesale_cost": unit_cogs,
        "unit_cost": unit_cogs,
        "case_cost": round(price, 2),
        "uom": "EA",
        "pack_qty": pack_qty,
        "case_qty": pack_qty,
        "hazmat_flag": hazmat_flag,
        "marketplace_status": "ALLOWED_3RD_PARTY",
        "direct_url": url,
    }, None


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    if not records or not os.path.exists(DB_PATH):
        return 0
    try:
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
                "MARLO BEAUTY SUPPLY",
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
    except Exception as exc:
        logger.warning(f"SQLite catalog_ingest_queue registration skipped: {exc}")
        return 0


def flush_outputs(approved_records: List[Dict[str, Any]], rejected_records: List[Dict[str, str]]) -> int:
    if rejected_records:
        pd.DataFrame(rejected_records).drop_duplicates(subset=["url"]).to_csv(REJECT_LOG_CSV, index=False)

    if approved_records:
        df = pd.DataFrame(approved_records).drop_duplicates(subset=["mpn"], keep="last")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        try:
            df.to_parquet(NORM_PQ, index=False)
        except Exception:
            pass
        return len(df)
    return 0


def run_marlo_beauty_ingestion(
    max_items: int = 0,
    freight_per_unit: float = 0.65,
    delay_sec: float = 0.35,
) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another MarloBeautyScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        logger.info("Starting authenticated full-catalog Marlo Beauty Supply scrape (v3.1)...")
        session = create_authenticated_marlo_session()
        blocked, blocked_multi = load_blocked_brands()

        urls = discover_product_urls(
            session, blocked, blocked_multi, max_urls=(max_items * 2 if max_items > 0 else 0)
        )
        target_urls = urls[:max_items] if max_items > 0 else urls
        logger.info(f"Discovered {len(urls):,} Marlo Beauty /p\\d+/ product URLs. Harvesting {len(target_urls):,}...")

        approved_records: List[Dict[str, Any]] = []
        rejected_records: List[Dict[str, str]] = []

        try:
            for idx, url in enumerate(target_urls, 1):
                rec, rej = parse_product_page(
                    url, session, blocked, blocked_multi, freight_per_unit=freight_per_unit
                )
                if rec:
                    approved_records.append(rec)
                    if len(approved_records) % 25 == 0:
                        saved_cnt = flush_outputs(approved_records, rejected_records)
                        upc_cnt = sum(1 for r in approved_records if r.get("upc"))
                        logger.info(
                            f"[{idx:,}/{len(target_urls):,}] Verified {saved_cnt:,} IP-clean Marlo Beauty SKUs (with UPC: {upc_cnt:,})..."
                        )
                elif rej:
                    rejected_records.append(rej)
                    logger.info(f"[EXCLUDED - MARKETPLACE RESTRICTED] {rej['sku']} -> {rej['reason']}")
                time.sleep(delay_sec + random.uniform(0.05, 0.15))
        finally:
            final_cnt = flush_outputs(approved_records, rejected_records)
            if rejected_records:
                logger.info(f"Saved {len(rejected_records):,} excluded Marlo Beauty restricted SKUs -> {REJECT_LOG_CSV}")
            if final_cnt > 0:
                enq = enqueue_to_sqlite(approved_records)
                logger.info(
                    f"Saved {final_cnt:,} IP-clean Marlo Beauty SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} (enqueued {enq:,} into SQLite queue)"
                )

                norm_script = ROOT_DIR / "tools" / "catalog_normalizer.py"
                if norm_script.exists():
                    subprocess.run(
                        [sys.executable, str(norm_script), str(OUT_CSV), str(INDEXED_DIR), "MARLO_BEAUTY"],
                        check=False,
                    )

        return len(approved_records)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


def trigger_downstream_match_and_sync():
    logger.info("Triggering Keepa UPC/Multipack matching and Google Sheets backlog sync for Marlo Beauty...")
    for cmd in (
        [sys.executable, str(ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"), "--vendors", "Marlo Beauty Supply"],
        [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "40", "--max-modeled", "10500"],
    ):
        script_path = Path(cmd[1])
        if script_path.exists():
            logger.info(f"Running {script_path.name}...")
            subprocess.run(cmd, check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Authenticated Marlo Beauty Full-Catalog Scraper v3.1")
    parser.add_argument("--max-items", type=int, default=0, help="Max product pages to crawl (0 = full catalog)")
    parser.add_argument("--freight-per-unit", type=float, default=0.65, help="Estimated inbound freight per unit")
    parser.add_argument("--delay", type=float, default=0.35, help="Delay in seconds between requests")
    parser.add_argument("--run-pipeline", action="store_true", help="Run Keepa UPC matcher and Google Sheets sync after scraping")
    args = parser.parse_args()

    count = run_marlo_beauty_ingestion(
        max_items=args.max_items,
        freight_per_unit=args.freight_per_unit,
        delay_sec=args.delay,
    )
    if args.run_pipeline and count > 0:
        trigger_downstream_match_and_sync()
    sys.exit(0 if count > 0 else 1)
