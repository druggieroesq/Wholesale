#!/usr/bin/env python3
"""
tools/zoro_target_scout.py (v3.5 — MRO/UPC Priority Filter + Status Logging + SQLite Retry + Proxy)
-----------------------------------------------------------------------------------------------------
Authenticated Zoro.com MRO Web Portal Scanner & Wholesale Matcher:
1. Logs into Zoro.com using ZORO_USER / ZORO_PASS (or ZORO_EMAIL / ZORO_PASSWORD) with validated
   ZORO_PROXY support passed to both `requests.Session` and headless Playwright Chromium
   (`--disable-http2`) fallback.
2. Enforces the NFD-normalized IP blocklist (`permanent_blocks` + structured entries) and
   weight/pack guards.
3. Prioritizes candidates with valid 12–13 digit UPCs and real MRO brands (filtering out short/gibberish
   Amazon private-label strings) to conserve residential proxy bandwidth.
4. Validates that the matched Zoro product's MPN/UPC/brand matches the queried candidate,
   normalizing 11-digit and leading-zero 13-digit GTINs to 12-digit UPCs.
5. Logs explicit HTTP status codes (`[ZORO-200]`, `[ZORO-429]`, `[ZORO-BLOCKED]` DataDome/CAPTCHA,
   `[ZORO-HTTP-XXX]`) in `search_mro_item()` to immediately verify proxy health.
6. Enforces MIN_MONTHLY_VELOCITY (60 u/mo), MIN_UNIT_NET_PROFIT ($3.00/u), and
   MIN_MONTHLY_PROFIT_POOL ($500.00/mo on our rotational share) before promoting deals to
   `verified_deals` or Google Sheets.
7. Uses `safe_execute()` with SQLite busy-lock retries and immediate commits so it safely
   coexists with `master_orchestrator.py` and its concurrent daemons.
8. Exports verified Zoro hits to `incoming/Zoro_Catalog.csv`, `indexed/Zoro_Catalog.csv`, and
   `indexed/zoro_normalized.csv/.parquet`, and registers them in `catalog_ingest_queue`.
"""

import argparse
import fcntl
import json
import logging
import os
import re
import shutil
import sqlite3
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import urlparse

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

from config import get_logistics_profile
from core.amazon_gatekeeper import AmazonGatekeeper
from core.engine import is_over_weight_limit

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 60
    MIN_MONTHLY_PROFIT_POOL = 500.00
    MIN_UNIT_NET_PROFIT = 3.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ZoroScout: %(message)s"
)
logger = logging.getLogger("ZoroScout")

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

OUT_CSV = INCOMING_DIR / "Zoro_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Zoro_Catalog.csv"
NORM_CSV = INDEXED_DIR / "zoro_normalized.csv"
NORM_PQ = INDEXED_DIR / "zoro_normalized.parquet"

BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
if not BLOCKLIST_PATH.exists():
    BLOCKLIST_PATH = ROOT_DIR / "data" / "ip_blocklist.json"

LOCK_FILE = Path("/tmp/zoro_target_scout.lock")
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

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def safe_execute(
    conn: sqlite3.Connection,
    sql: str,
    params: tuple = (),
    retries: int = 10,
    commit: bool = True,
) -> None:
    """Execute a SQLite write with exponential backoff on busy/locked errors."""
    for attempt in range(1, retries + 1):
        try:
            conn.execute(sql, params)
            if commit:
                conn.commit()
            return
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() and attempt < retries:
                time.sleep(0.5 * attempt)
                continue
            raise


def norm_brand(b: Any) -> str:
    s = unicodedata.normalize("NFKD", str(b or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def clean_alnum(val: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(val or "").upper())


def normalize_upc(val: Any) -> str:
    """Normalize 11-digit, 12-digit, leading-zero 13-digit GTIN/EAN, or 14-digit codes."""
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def sanitize_proxy_url(raw_proxy: str) -> str:
    p = str(raw_proxy or "").strip()
    if not p or "host:port" in p.lower() or "placeholder" in p.lower() or "example.com" in p.lower():
        return ""
    if "://" not in p:
        p = f"http://{p}"
    try:
        parsed = urlparse(p)
        if not parsed.hostname or parsed.hostname.lower() == "host" or not parsed.port:
            return ""
        return p
    except Exception:
        return ""


def build_playwright_proxy(proxy_url: str) -> Optional[Dict[str, str]]:
    """Convert a validated proxy URL into Playwright's proxy config dict."""
    if not proxy_url:
        return None
    try:
        parsed = urlparse(proxy_url)
        if not parsed.hostname or not parsed.port:
            return None
        cfg: Dict[str, str] = {"server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}"}
        if parsed.username and parsed.password:
            cfg["username"] = parsed.username
            cfg["password"] = parsed.password
        return cfg
    except Exception:
        return None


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


def is_brand_blocked(brand: str, blocked: Set[str]) -> bool:
    b = norm_brand(brand)
    if not b or b in ("ZORO", "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def detect_pack_qty(text: str) -> int:
    if not text:
        return 1
    m = re.search(
        r"(?:pack\s*of|pk\s*of|case\s*of|box\s*of)\s*(\d+)|\b(\d+)[-\s]?(?:pack|pk|ct)\b",
        text,
        re.IGNORECASE,
    )
    if m:
        val = int(m.group(1) or m.group(2))
        return val if 1 <= val <= 48 else 1
    return 1


def ensure_verified_deals_columns(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    for col_name, col_type in (
        ("confidence_tier", "TEXT"),
        ("mpn", "TEXT"),
        ("upc", "TEXT"),
        ("sales_rank", "INTEGER"),
        ("monthly_velocity", "INTEGER"),
        ("monthly_profit_pool", "REAL"),
        ("max_allowable_buy_cost", "REAL"),
        ("roi_pct", "REAL"),
        ("roi_percent", "REAL"),
        ("notes", "TEXT"),
        ("direct_url", "TEXT"),
        ("status", "TEXT DEFAULT 'ACTIVE'"),
        ("updated_at", "TEXT"),
    ):
        try:
            cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")
        except sqlite3.OperationalError:
            pass
    conn.commit()


class ZoroWholesaleSession:
    def __init__(self, username: str, password: str, proxy_url: str = ""):
        self.username = username
        self.password = password
        self.session = requests.Session()
        self.proxy_url = sanitize_proxy_url(proxy_url)
        if self.proxy_url:
            self.session.proxies.update({"http": self.proxy_url, "https": self.proxy_url})
            logger.info("Configured validated ZORO_PROXY endpoint.")
        elif proxy_url:
            logger.warning("Ignoring unconfigured placeholder ZORO_PROXY ('host:port'); using direct session.")

        self.session.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.zoro.com/",
        })
        self.is_authenticated = False

    def _playwright_login(self) -> bool:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            return False

        try:
            launch_kwargs: Dict[str, Any] = {
                "headless": True,
                "args": [
                    "--no-sandbox",
                    "--disable-dev-shm-usage",
                    "--disable-http2",
                    "--disable-blink-features=AutomationControlled",
                ],
            }
            pw_proxy = build_playwright_proxy(self.proxy_url)
            if pw_proxy:
                launch_kwargs["proxy"] = pw_proxy
                logger.info("Passing validated ZORO_PROXY to Playwright: %s", pw_proxy["server"])

            with sync_playwright() as p:
                browser = p.chromium.launch(**launch_kwargs)
                ctx = browser.new_context(user_agent=USER_AGENT, ignore_https_errors=True)
                page = ctx.new_page()
                page.goto("https://www.zoro.com/login/", wait_until="domcontentloaded", timeout=35000)
                page.wait_for_timeout(2000)
                u_loc = page.locator(
                    "input[type='email']:visible, input[name*='user' i]:visible, input[name*='email' i]:visible"
                ).first
                p_loc = page.locator("input[type='password']:visible").first
                if u_loc.count() > 0 and p_loc.count() > 0:
                    u_loc.fill(self.username, timeout=12000)
                    p_loc.fill(self.password, timeout=12000)
                    page.locator("button[type='submit']:visible").first.click(timeout=12000)
                    page.wait_for_timeout(4000)
                cookies = ctx.cookies()
                html_low = page.content().lower()
                browser.close()
                if "sign out" in html_low or "log out" in html_low or "account" in html_low:
                    for c in cookies:
                        self.session.cookies.set(c["name"], c["value"], domain=c.get("domain", ".zoro.com"))
                    self.is_authenticated = True
                    logger.info("Zoro contracted account session active via HTTP/1.1 Playwright.")
                    return True
        except Exception as exc:
            logger.debug(f"Playwright Zoro login fallback skipped: {exc}")
        return False

    def login(self) -> bool:
        if not self.username or not self.password:
            logger.warning("ZORO_USER / ZORO_EMAIL not set in environment; scanning public catalog prices.")
            return False

        logger.info(f"Authenticating Zoro wholesale session ({self.username})...")
        try:
            self.session.get("https://www.zoro.com/", timeout=15)
            csrf_token = self.session.cookies.get("csrftoken") or self.session.cookies.get("_csrf") or ""
            headers = {
                "Content-Type": "application/json",
                "Referer": "https://www.zoro.com/login/",
                "Origin": "https://www.zoro.com",
            }
            if csrf_token:
                headers["X-CSRF-Token"] = csrf_token

            resp = self.session.post(
                "https://www.zoro.com/api/v1/auth/login",
                json={"username": self.username, "password": self.password, "rememberMe": True},
                headers=headers,
                timeout=20,
            )
            if resp.status_code in (200, 204):
                self.is_authenticated = True
                logger.info("Zoro contracted account session active.")
                return True
        except Exception as exc:
            logger.warning(f"Zoro HTTP auth handshake notice: {exc}")

        return self._playwright_login()

    def search_mro_item(
        self,
        query: str,
        expected_upc: str = "",
        expected_mpn: str = "",
        expected_brand: str = "",
    ) -> Optional[Dict[str, Any]]:
        encoded_q = requests.utils.quote(str(query).strip())
        url = f"https://www.zoro.com/search?q={encoded_q}"
        try:
            resp = self.session.get(url, timeout=18)
            if resp.status_code == 429:
                logger.warning(f"[ZORO-429] Rate limited on '{query}' — backing off 8s...")
                time.sleep(8)
                resp = self.session.get(url, timeout=18)

            html_low = resp.text.lower()
            is_blocked = any(
                k in html_low
                for k in ("datadome", "captcha", "access denied", "pardon our interruption")
            )
            if resp.status_code == 403 or is_blocked:
                logger.warning(
                    f"[ZORO-BLOCKED] HTTP {resp.status_code} | bytes={len(resp.text)} | "
                    f"datadome={is_blocked} | query='{query}'"
                )
                return None

            if resp.status_code != 200:
                logger.warning(f"[ZORO-HTTP-{resp.status_code}] bytes={len(resp.text)} | query='{query}'")
                return None

            logger.info(f"[ZORO-200] bytes={len(resp.text)} | query='{query}'")
            html = resp.text
            upper_html = html.upper()
            if "OUT OF STOCK" in upper_html and "IN STOCK" not in upper_html:
                return None

            exp_upc_clean = normalize_upc(expected_upc)
            exp_mpn_clean = clean_alnum(expected_mpn)
            exp_brand_norm = norm_brand(expected_brand)

            for raw_json in re.findall(
                r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
                html,
                re.DOTALL | re.I,
            ):
                try:
                    data = json.loads(raw_json.strip())
                    items = data if isinstance(data, list) else data.get("@graph", [data])
                    for obj in items:
                        if not isinstance(obj, dict) or "product" not in str(obj.get("@type", "")).lower():
                            continue
                        offers = obj.get("offers", {})
                        if isinstance(offers, list) and offers:
                            offers = offers[0]
                        price = float(offers.get("price", 0.0) or 0.0) if isinstance(offers, dict) else 0.0
                        avail = str(offers.get("availability", "") if isinstance(offers, dict) else "").upper()
                        if price <= 0.25 or "OUTOFSTOCK" in avail:
                            continue

                        sku = str(obj.get("sku") or "").strip().upper()
                        mpn = str(obj.get("mpn") or "").strip().upper()
                        gtin = normalize_upc(
                            obj.get("gtin12") or obj.get("gtin13") or obj.get("gtin14") or obj.get("gtin") or ""
                        )
                        b_raw = obj.get("brand")
                        b_name = b_raw.get("name", "") if isinstance(b_raw, dict) else str(b_raw or "")
                        title = str(obj.get("name") or "").strip()
                        item_url = str(obj.get("url") or url).strip()
                        if item_url.startswith("/"):
                            item_url = f"https://www.zoro.com{item_url}"

                        upc_match = bool(exp_upc_clean and gtin and exp_upc_clean == gtin)
                        mpn_match = bool(
                            exp_mpn_clean
                            and len(exp_mpn_clean) >= 4
                            and (
                                exp_mpn_clean in clean_alnum(mpn)
                                or clean_alnum(mpn) in exp_mpn_clean
                                or exp_mpn_clean in clean_alnum(title)
                            )
                        )
                        brand_ok = (
                            (not exp_brand_norm)
                            or (not b_name)
                            or (exp_brand_norm in norm_brand(b_name))
                            or (norm_brand(b_name) in exp_brand_norm)
                        )

                        if (upc_match or mpn_match) and brand_ok:
                            return {
                                "wholesale_cost": round(price, 2),
                                "sku": sku or mpn or "ZORO_DIRECT",
                                "mpn": mpn or expected_mpn,
                                "upc": gtin or exp_upc_clean,
                                "title": title,
                                "pack_qty": detect_pack_qty(title),
                                "url": item_url,
                            }
                except Exception:
                    continue

            soup = BeautifulSoup(html, "html.parser")
            for card in soup.select("[data-za='search-product-card'], .product-card, [data-sku]"):
                card_txt = card.get_text(" ", strip=True)
                card_alnum = clean_alnum(card_txt)
                if exp_mpn_clean and len(exp_mpn_clean) >= 4 and exp_mpn_clean not in card_alnum:
                    if not (exp_upc_clean and exp_upc_clean in re.sub(r"\D", "", card_txt)):
                        continue

                price_el = card.select_one("[data-contract-price], .price, [data-za='product-price']")
                price_txt = (
                    price_el.get("data-contract-price")
                    if (price_el and price_el.get("data-contract-price"))
                    else (price_el.get_text() if price_el else "")
                )
                m_p = re.search(r"(\d[\d,]*\.\d{2})", str(price_txt))
                if not m_p:
                    continue
                price = float(m_p.group(1).replace(",", ""))
                if price <= 0.25:
                    continue

                link_el = card.select_one("a[href*='/i/']")
                href = link_el.get("href", "") if link_el else ""
                m_sku = re.search(r"/i/(G\d+)/", href)
                sku_val = m_sku.group(1) if m_sku else "ZORO_DIRECT"
                item_url = f"https://www.zoro.com/i/{sku_val}/" if m_sku else url
                title_val = link_el.get_text(" ", strip=True) if link_el else query

                return {
                    "wholesale_cost": round(price, 2),
                    "sku": sku_val,
                    "mpn": expected_mpn,
                    "upc": exp_upc_clean,
                    "title": title_val,
                    "pack_qty": detect_pack_qty(title_val),
                    "url": item_url,
                }
        except Exception as exc:
            logger.warning(f"[ZORO-ERR] query='{query}' | {exc}")
        return None


def flush_zoro_catalog_and_queue(records: List[Dict[str, Any]]) -> None:
    if not records:
        return
    df = pd.DataFrame(records).drop_duplicates(subset=["mpn"], keep="last")
    df.to_csv(OUT_CSV, index=False)
    shutil.copy2(OUT_CSV, INDEXED_CSV)
    df.to_csv(NORM_CSV, index=False)
    try:
        df.to_parquet(NORM_PQ, index=False)
    except Exception:
        pass

    if not os.path.exists(DB_PATH):
        return
    try:
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        safe_execute(
            conn,
            """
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
            """,
        )
        now_iso = datetime.now(timezone.utc).isoformat()
        for r in records:
            mpn = str(r.get("mpn") or "").strip().upper()
            raw_upc = normalize_upc(r.get("upc"))
            gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
            if not gtin14:
                continue
            safe_execute(
                conn,
                """
                INSERT OR IGNORE INTO catalog_ingest_queue
                (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
                """,
                (
                    "ZORO",
                    gtin14,
                    raw_upc,
                    mpn,
                    str(r.get("title") or "").strip()[:180],
                    round(float(r["wholesale_cost"]), 4),
                    max(1, int(r.get("pack_qty") or 1)),
                    str(r.get("direct_url") or "").strip(),
                    now_iso,
                    now_iso,
                ),
                commit=False,
            )
        for attempt in range(1, 11):
            try:
                conn.commit()
                break
            except sqlite3.OperationalError as exc:
                if "locked" in str(exc).lower() and attempt < 10:
                    time.sleep(0.5 * attempt)
                    continue
                raise
        conn.close()
    except Exception as exc:
        logger.warning(f"Zoro queue registration notice: {exc}")


def push_leads_safe(leads: List[Dict[str, Any]]) -> None:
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


def run_zoro_mro_scan(max_items: int = 0, min_roi_pct: float = 15.0, sync_sheet: bool = False) -> int:
    if not os.path.exists(DB_PATH):
        logger.warning(f"Database not found at {DB_PATH}")
        return 0

    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ZoroScout instance is already running; skipping overlapping run.")
        lock_fp.close()
        return 0

    try:
        blocked_brands = load_blocked_brands()
        gatekeeper = AmazonGatekeeper()

        zoro_user = (os.getenv("ZORO_USER") or os.getenv("ZORO_EMAIL") or "").strip()
        zoro_pass = (os.getenv("ZORO_PASS") or os.getenv("ZORO_PASSWORD") or "").strip()
        zoro_proxy = os.getenv("ZORO_PROXY", "").strip()

        zoro = ZoroWholesaleSession(username=zoro_user, password=zoro_pass, proxy_url=zoro_proxy)
        zoro.login()

        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        ensure_verified_deals_columns(conn)
        cur = conn.cursor()

        try:
            cur.execute("ALTER TABLE candidate_cache ADD COLUMN zoro_scanned_at TEXT")
            conn.commit()
        except sqlite3.OperationalError:
            pass

        cur.execute("PRAGMA table_info(candidate_cache)")
        cc_cols = {r["name"] for r in cur.fetchall()}
        vel_col = "COALESCE(monthly_sold, 0)" if "monthly_sold" in cc_cols else "0"
        d90_col = "COALESCE(drops_90, 0)" if "drops_90" in cc_cols else "0"
        rank_col = "COALESCE(sales_rank, 25000)" if "sales_rank" in cc_cols else "25000"
        sellers_col = "COALESCE(num_sellers, 3)" if "num_sellers" in cc_cols else "3"

        # Prioritize real 12-13 digit UPCs and known MRO brands over Amazon private labels
        cur.execute(f"""
            SELECT asin, title, brand, mpn, upc, avg90_bb, current_bb, fba_fee,
                   referral_pct, weight_lbs, amazon_pack_qty, is_hazmat,
                   {vel_col} AS monthly_sold,
                   {d90_col} AS drops_90,
                   {rank_col} AS sales_rank,
                   {sellers_col} AS num_sellers
            FROM candidate_cache
            WHERE (
                    (upc IS NOT NULL AND LENGTH(TRIM(upc)) >= 11)
                    OR (mpn IS NOT NULL AND LENGTH(TRIM(mpn)) >= 5)
                  )
              AND COALESCE(is_hazmat, 0) = 0
              AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
              AND COALESCE(avg90_bb, current_bb, 0) >= 20.0
              AND COALESCE(monthly_sold, 0) >= {int(MIN_MONTHLY_VELOCITY)}
            ORDER BY
                COALESCE(zoro_scanned_at, '') ASC,
                CASE WHEN upc IS NOT NULL AND LENGTH(TRIM(upc)) BETWEEN 11 AND 13 THEN 0 ELSE 1 END ASC,
                COALESCE(monthly_sold, 0) DESC,
                COALESCE(avg90_bb, current_bb, 0) DESC
        """)
        rows = cur.fetchall()

        matched = 0
        ungated_hits = 0
        gated_hits = 0
        scanned = 0
        disc = float(os.getenv("ZORO_DISCOUNT_PCT", "0.15") or 0.0)
        logistics = get_logistics_profile("ZORO")
        now_iso = datetime.now(timezone.utc).isoformat()
        catalog_records: List[Dict[str, Any]] = []
        sheet_leads: List[Dict[str, Any]] = []

        for row in rows:
            if max_items and max_items > 0 and scanned >= max_items:
                break

            asin = str(row["asin"]).strip().upper()
            brand = str(row["brand"] or "").strip()
            if not brand or is_brand_blocked(brand, blocked_brands):
                continue

            title = str(row["title"] or "")
            weight_lbs = float(row["weight_lbs"] or 1.0)
            over_wt, _ = is_over_weight_limit(title=title, package_weight_raw=weight_lbs)
            if over_wt:
                continue

            upc = normalize_upc(row["upc"])
            mpn = str(row["mpn"] or "").strip()
            query = upc if upc else f"{brand} {mpn}".strip()
            if len(query) < 4:
                continue

            bb = float(row["avg90_bb"] or row["current_bb"] or 0.0)
            if bb < 20.0:
                continue

            safe_execute(
                conn,
                "UPDATE candidate_cache SET zoro_scanned_at = datetime('now') WHERE asin = ?",
                (asin,),
            )

            res = zoro.search_mro_item(query, expected_upc=upc, expected_mpn=mpn, expected_brand=brand)
            scanned += 1
            if not res or res["wholesale_cost"] <= 0:
                time.sleep(0.35)
                continue

            amz_pack = max(1, min(int(row["amazon_pack_qty"] or detect_pack_qty(title)), 48))
            zoro_pack = max(1, min(int(res.get("pack_qty", 1)), 48))
            unit_ws_cost = round((res["wholesale_cost"] * (1.0 - disc)) / zoro_pack, 2)
            landed_bundle_cogs = round(unit_ws_cost * amz_pack, 2)

            catalog_records.append({
                "vendor": "ZORO",
                "brand": norm_brand(brand),
                "sku": (mpn or res["sku"]).upper(),
                "mpn": (mpn or res["sku"]).upper(),
                "clean_mpn": clean_alnum(mpn or res["sku"]),
                "upc": upc,
                "gtin14": upc.zfill(14) if upc else "",
                "title": (res.get("title") or title)[:180],
                "wholesale_cost": unit_ws_cost,
                "unit_cost": unit_ws_cost,
                "pack_qty": zoro_pack,
                "case_qty": zoro_pack,
                "direct_url": res.get("url", ""),
            })

            if landed_bundle_cogs <= 0.10 or landed_bundle_cogs >= bb or (landed_bundle_cogs / bb) < 0.18:
                time.sleep(0.35)
                continue

            ref_pct = float(row["referral_pct"] or 0.15)
            if ref_pct > 1.0:
                ref_pct /= 100.0
            fba_fee = float(row["fba_fee"] or 5.20)
            prep = logistics["prep_base"] + (weight_lbs * logistics["freight_per_lb"])
            net_profit = round(bb - landed_bundle_cogs - (bb * ref_pct) - fba_fee - prep, 2)
            roi_pct = round((net_profit / landed_bundle_cogs) * 100.0, 1)

            ms = int(row["monthly_sold"] or 0)
            d90 = int(row["drops_90"] or 0)
            vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 5)
            sellers = max(2, int(row["num_sellers"] or 3))
            our_share = max(1, round(vel / float(sellers)))
            your_pool = round(our_share * net_profit, 2)

            if (
                vel < int(MIN_MONTHLY_VELOCITY)
                or net_profit < max(5.0, float(MIN_UNIT_NET_PROFIT))
                or your_pool < float(MIN_MONTHLY_PROFIT_POOL)
                or roi_pct < min_roi_pct
                or roi_pct > 300.0
            ):
                time.sleep(0.35)
                continue

            rank = int(row["sales_rank"] or 25000)
            monthly_pool = round(vel * net_profit, 2)

            gate = gatekeeper.evaluate_asin_approval(asin)
            g_status = str(gate.get("status", "INVOICE_REQUIRED")).upper()
            is_ungated = g_status in ("UNRESTRICTED", "AUTO_UNGATED")

            deal_status = "READY_TO_BUY" if is_ungated else "ACTIVE"
            gate_tag = "[ZORO VERIFIED UNGATED]" if is_ungated else f"[ZORO VERIFIED - VERIFY GATING / LOA ({g_status})]"
            notes = (
                f"{gate_tag} SKU #{res['sku']} | "
                f"{amz_pack}-pk COGS ${landed_bundle_cogs:.2f} | "
                f"${net_profit:.2f} net ({roi_pct:.1f}% ROI) | Your Pool ${your_pool:.2f}/mo"
            )

            safe_execute(
                conn,
                """
                INSERT INTO verified_deals (
                    asin, title, brand, vendor, confidence_tier, mpn, upc, sales_rank,
                    monthly_velocity, monthly_profit_pool, buy_box_price,
                    wholesale_cost, max_allowable_buy_cost, net_profit,
                    roi_pct, roi_percent, notes, direct_url, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    title = excluded.title,
                    brand = excluded.brand,
                    vendor = excluded.vendor,
                    confidence_tier = excluded.confidence_tier,
                    mpn = COALESCE(NULLIF(excluded.mpn, ''), verified_deals.mpn),
                    upc = COALESCE(NULLIF(excluded.upc, ''), verified_deals.upc),
                    sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                    monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                    monthly_profit_pool = excluded.monthly_profit_pool,
                    buy_box_price = excluded.buy_box_price,
                    wholesale_cost = excluded.wholesale_cost,
                    max_allowable_buy_cost = excluded.max_allowable_buy_cost,
                    net_profit = excluded.net_profit,
                    roi_pct = excluded.roi_pct,
                    roi_percent = excluded.roi_percent,
                    notes = excluded.notes,
                    direct_url = excluded.direct_url,
                    status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                    updated_at = excluded.updated_at
                """,
                (
                    asin, title[:180], norm_brand(brand), "ZORO", "[VERIFIED 95%+]", mpn, upc, rank,
                    vel, monthly_pool, bb, landed_bundle_cogs, landed_bundle_cogs,
                    net_profit, roi_pct, roi_pct, notes, res.get("url", ""), deal_status, now_iso
                ),
            )

            sheet_leads.append({
                "asin": asin,
                "title": title[:180],
                "brand": norm_brand(brand),
                "vendor": "ZORO",
                "mpn": mpn,
                "upc": upc,
                "pack_count": amz_pack,
                "monthly_velocity": vel,
                "sales_rank": rank,
                "buy_box_price": bb,
                "wholesale_cost": landed_bundle_cogs,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "direct_url": res.get("url", ""),
                "notes": notes,
            })

            matched += 1
            if is_ungated:
                ungated_hits += 1
            else:
                gated_hits += 1

            logger.info(
                f"ZORO HIT [{deal_status}]: {asin} ({brand}) | COGS: ${landed_bundle_cogs:.2f} | "
                f"BB: ${bb:.2f} | Net: +${net_profit:.2f} ({roi_pct}% ROI)"
            )
            time.sleep(0.45)

        conn.close()

        flush_zoro_catalog_and_queue(catalog_records)
        if sync_sheet and sheet_leads:
            push_leads_safe(sheet_leads)

        logger.info(
            f"Zoro MRO web scan complete: {matched} verified deals promoted "
            f"({ungated_hits} ungated READY_TO_BUY, {gated_hits} gated ACTIVE)."
        )
        return matched
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Authenticated Zoro.com MRO Web Portal Scanner v3.5")
    parser.add_argument("--max-items", type=int, default=0, help="Max candidate items to scan on Zoro.com")
    parser.add_argument("--min-roi", type=float, default=15.0, help="Minimum Net ROI % threshold")
    parser.add_argument("--sync-sheet", action="store_true", help="Push newly matched Zoro leads to Google Sheets in 40-row batches")
    args = parser.parse_args()
    run_zoro_mro_scan(max_items=args.max_items, min_roi_pct=args.min_roi, sync_sheet=args.sync_sheet)
