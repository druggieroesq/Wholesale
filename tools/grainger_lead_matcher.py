#!/usr/bin/env python3
"""
tools/grainger_lead_matcher.py (v2.7 — Word-Boundary is_blocked + Safe Upsert + --run-pipeline Gate)
-----------------------------------------------------------------------------------------------------
Upgrades in v2.7:
- Fixes false-positive substring matching inside `is_blocked()` (matches exact brand or
  word-boundary against `brand` only, never raw substring against `title`).
- Replaces `INSERT OR IGNORE` / narrow conflict guards with safe `upsert_verified_deal_safe()`
  preserving all terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Gates downstream `auto_cross_catalog_matcher_daemon.py` and `push_full_backlog_to_sheet.py`
  behind explicit `--run-pipeline` flag (prevents Keepa token contention).
- Checks `GRAINGER_USER` / `GRAINGER_PASS` first before falling back to `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`.
- Adds `clean_title()` ingest hygiene and skips blocked Playwright crawl cleanly when `RESIDENTIAL_PROXY` is unset.
"""

import argparse
import csv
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

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] GraingerMatcher: %(message)s",
)
logger = logging.getLogger("GraingerMatcher")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
GRAINGER_DB_PATH = DATA_DIR / "grainger_parsed_cache.db"
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

GRAINGER_INCOMING_CSV = INCOMING_DIR / "Grainger_Catalog.csv"
GRAINGER_CSV_PATH = INDEXED_DIR / "Grainger_Catalog.csv"
GRAINGER_NORM_CSV = INDEXED_DIR / "grainger_normalized.csv"
GRAINGER_NORM_PQ = INDEXED_DIR / "grainger_normalized.parquet"
BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
SEEN_ASINS_FILE = DATA_DIR / "grainger_keepa_seen_asins.json"
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")
MATCHER_LOCK = Path("/tmp/grainger_lead_matcher.lock")

BASE_URL = "https://www.grainger.com"
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()

WEBHOOK_URL = os.getenv(
    "SHEET_WEBHOOK_URL",
    os.getenv(
        "BUY_LIST_WEBHOOK_URL",
        os.getenv("WEBHOOK_URL", ""),
    ),
).strip()

PRESERVED_STATUSES = (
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

OUT_CSV = REPORTS_DIR / "grainger_verified_opportunities.csv"
OUT_JSON = REPORTS_DIR / "grainger_verified_opportunities.json"

GRAINGER_SEARCH_TERMS = [
    "dayton motor",
    "westward tool",
    "tough guy janitorial",
    "speedaire pneumatic",
    "condor safety",
    "3m abrasive",
    "loctite adhesive",
    "crc lubricant",
    "brady label",
    "bussmann fuse",
    "klein tools",
    "honeywell thermostat",
    "rubbermaid commercial",
    "square d relay",
    "parker fitting",
    "timken bearing",
    "wd-40",
    "gojo soap",
]

GRAINGER_MRO_BRANDS = [
    "Dayton",
    "Westward",
    "Tough Guy",
    "Speedaire",
    "Condor",
    "3M",
    "Loctite",
    "CRC",
    "Brady",
    "Bussmann",
    "Klein Tools",
    "Honeywell",
    "Rubbermaid Commercial",
    "Parker",
    "Timken",
    "WD-40",
    "GOJO",
    "Kimberly-Clark",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

NOISE_TOKENS: Set[str] = {
    "ABOUT", "MOTORS", "SAFETY", "TOOLS", "LIGHTING", "PLUMBING", "HVAC",
    "ELECTRICAL", "FASTENERS", "HARDWARE", "PUMPS", "VALVES", "INDEX",
    "CONTENTS", "REFERENCE", "GUIDE", "PAGE", "ITEM", "MODEL", "BRAND",
    "3POLE", "2POLE", "1POLE", "HEAVY", "DUTY", "STEEL", "BLACK", "WHITE",
    "UNIVERSAL", "STANDARD", "REPLACEMENT", "PREMIUM", "INDUSTRIAL",
    "SERIES", "PACK", "CASE", "SIZE", "TYPE", "GRADE", "CLASS",
    "16OZ", "32OZ", "12OZ", "24OZ", "10PK", "12PK", "24PK", "100PK",
}


def get_distributor_credentials():
    """Vendor-specific GRAINGER_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("GRAINGER_USER", "GRAINGER_EMAIL")
    pwd = first("GRAINGER_PASS", "GRAINGER_PASSWORD")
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
    """Build a Playwright proxy config dict from RESIDENTIAL_PROXY / PLAYWRIGHT_PROXY."""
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


def clean_alnum(val: Any) -> str:
    if val is None:
        return ""
    return re.sub(r"[^A-Z0-9]", "", str(val).upper())


def normalize_upc(val: Any) -> str:
    """Normalize 11-digit, 12-digit, 13-digit (leading zero GTIN/EAN), or 14-digit codes."""
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def is_valid_grainger_item_num(item_num: str) -> bool:
    s = clean_alnum(item_num)
    if len(s) < 4 or len(s) > 8 or s in NOISE_TOKENS:
        return False
    return any(ch.isdigit() for ch in s) and any(ch.isalpha() for ch in s)


def is_valid_mpn(mpn: str) -> bool:
    s = clean_alnum(mpn)
    if len(s) < 3 or len(s) > 26 or s in NOISE_TOKENS:
        return False
    if not any(ch.isdigit() for ch in s):
        return False
    if not any(ch.isalpha() for ch in s) and len(s) < 5:
        return False
    return len(set(s)) > 2


def safe_float(val: Any) -> float:
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace("$", "").replace(",", "")
    m = re.search(r"[-+]?\d*\.\d+|\d+", s)
    return float(m.group(0)) if m else 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:pkg\s*qty|pack\s*of|box\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
            return val
    return 1


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked.update(str(b).upper().strip() for b in raw if isinstance(b, str) and b)
            elif isinstance(raw, dict):
                blocked.update(str(b).upper().strip() for b in raw.get("permanent_blocks", []) if b)
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry:
                        blocked.add(entry.upper().strip())
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        blocked.add(str(entry.get("brand", "")).upper().strip())
        except Exception:
            continue
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    """v2.7: Exact brand or word-boundary match on brand only (no false-positive title substrings)."""
    b_up = (brand or "").strip().upper()
    if not b_up or b_up in ("GRAINGER", "UNKNOWN", "GENERIC", "NA") or b_up in blocked:
        return True
    return any(
        b and len(b) >= 4 and (b == b_up or re.search(rf"\b{re.escape(b)}\b", b_up))
        for b in blocked
    )


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
    """v2.7: Safe upsert that never revives rejected, IP-blocked, or finalized rows."""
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


def extract_grainger_json_items(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []

    def _walk(node: Any, depth: int = 0) -> None:
        if depth > 8:
            return
        if isinstance(node, list):
            for item in node:
                _walk(item, depth + 1)
            return
        if not isinstance(node, dict):
            return

        item_num_raw = (
            node.get("itemNumber")
            or node.get("graingerItemNumber")
            or node.get("sku")
            or node.get("productId")
        )
        mpn_raw = (
            node.get("manufacturerPartNumber")
            or node.get("mfrPartNumber")
            or node.get("mpn")
            or item_num_raw
        )
        title_raw = (
            node.get("description")
            or node.get("shortDescription")
            or node.get("title")
            or node.get("name")
        )
        price_raw = (
            node.get("customerPrice")
            or node.get("contractPrice")
            or node.get("yourPrice")
            or node.get("webPrice")
            or node.get("price")
            or node.get("listPrice")
        )
        if item_num_raw and title_raw and price_raw is not None:
            item_num = clean_alnum(item_num_raw)
            mpn = str(mpn_raw or item_num).strip().upper()
            mpn_alnum = clean_alnum(mpn)
            title = clean_title(title_raw)
            brand = str(
                node.get("brand")
                or node.get("brandName")
                or node.get("manufacturer")
                or (title.split()[0] if title else "")
            ).strip()
            price = safe_float(price_raw)
            if (
                is_valid_mpn(mpn_alnum)
                and len(title) >= 5
                and 0.50 <= price <= 1500.0
                and not is_blocked(brand, title, blocked)
            ):
                qty = parse_pack_qty(title)
                unit_cost = round(price / qty, 4) if qty > 1 else round(price, 4)
                upc = normalize_upc(node.get("upc") or node.get("gtin") or "")
                found.append({
                    "vendor": "GRAINGER",
                    "brand": brand.upper(),
                    "item_number": item_num,
                    "sku": item_num or mpn,
                    "mpn": mpn,
                    "mpn_clean": mpn_alnum,
                    "clean_mpn": mpn_alnum,
                    "upc": upc,
                    "upc_gtin14": upc.zfill(14) if upc else "",
                    "gtin14": upc.zfill(14) if upc else "",
                    "description": title[:180],
                    "title": title[:180],
                    "unit_cost": unit_cost,
                    "wholesale_cost": unit_cost,
                    "pack_qty": qty,
                    "case_qty": qty,
                    "in_stock": "YES",
                    "direct_url": (
                        f"{BASE_URL}/product/{item_num}"
                        if item_num
                        else f"{BASE_URL}/search?searchQuery={quote_plus(mpn)}"
                    ),
                })

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return found


def harvest_grainger_portal_and_persist(blocked: Set[str], max_pages: int = 4) -> List[Dict[str, Any]]:
    records_by_key: Dict[str, Dict[str, Any]] = {}
    proxy_cfg = get_playwright_proxy()
    if not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
        logger.info(
            "Skipping Grainger Playwright portal crawl: RESIDENTIAL_PROXY is not set. "
            "Proceeding to catalog matching & Keepa MRO discovery."
        )
        return []

    dist_user, dist_pass = get_distributor_credentials()
    if proxy_cfg:
        logger.info("Using Playwright proxy: %s", proxy_cfg["server"])

    try:
        from playwright.sync_api import sync_playwright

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

        with sync_playwright() as p:
            browser = p.chromium.launch(**launch_kwargs)
            ctx = browser.new_context(
                user_agent=USER_AGENT,
                viewport={"width": 1366, "height": 900},
                locale="en-US",
                ignore_https_errors=True,
            )
            ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
            page = ctx.new_page()

            def _on_response(resp) -> None:
                try:
                    ct = (resp.headers.get("content-type") or "").lower()
                    if "json" not in ct or resp.status >= 400:
                        return
                    if any(
                        k in resp.url.lower()
                        for k in ("search", "product", "catalog", "plp", "sku", "price", "graphql")
                    ):
                        for rec in extract_grainger_json_items(resp.json(), blocked):
                            k = f"{rec['mpn_clean']}::{rec['title'][:55]}"
                            if k not in records_by_key:
                                records_by_key[k] = rec
                except Exception:
                    pass

            page.on("response", _on_response)
            try:
                page.goto(BASE_URL, timeout=30000, wait_until="domcontentloaded")
                page.wait_for_timeout(2000)
            except Exception:
                pass

            if dist_user and dist_pass:
                try:
                    logger.info("Authenticating to Grainger B2B portal as %s...", dist_user)
                    page.goto(f"{BASE_URL}/login", timeout=30000, wait_until="domcontentloaded")
                    page.wait_for_timeout(1500)
                    user_el = page.locator(
                        "input[type='text'], input[type='email'], input[name*='user' i], input[name*='email' i]"
                    ).first
                    pass_el = page.locator("input[type='password']").first
                    if user_el.count() > 0 and pass_el.count() > 0:
                        user_el.fill(dist_user)
                        pass_el.fill(dist_pass)
                        pass_el.press("Enter")
                        page.wait_for_timeout(3500)
                        logger.info("Grainger login submitted; current URL: %s", page.url)
                except Exception as login_err:
                    logger.warning("Grainger login notice: %s", login_err)

            for term in GRAINGER_SEARCH_TERMS:
                for pg in range(1, max_pages + 1):
                    try:
                        resp = page.goto(
                            f"{BASE_URL}/search?searchQuery={quote_plus(term)}&page={pg}",
                            timeout=25000,
                            wait_until="domcontentloaded",
                        )
                        if not resp or resp.status >= 400:
                            break
                        page.wait_for_timeout(1800)
                        soup = BeautifulSoup(page.content(), "html.parser")
                        before = len(records_by_key)
                        for card in soup.select(
                            "[data-item-number], [data-sku], .product-card, .search-result-item, article"
                        ):
                            txt = card.get_text(" ", strip=True)
                            m_item = re.search(r"(?:Item\s*#)\s*:?\s*([A-Z0-9]{4,8})", txt, re.I)
                            item_num = clean_alnum(
                                card.get("data-item-number") or (m_item.group(1) if m_item else "")
                            )
                            m_mpn = re.search(
                                r"(?:Mfr\.?\s*Model\s*#|Model\s*#|MPN)\s*:?\s*([A-Z0-9\-]{3,25})",
                                txt,
                                re.I,
                            )
                            mpn = (m_mpn.group(1) if m_mpn else item_num).strip().upper()
                            mpn_alnum = clean_alnum(mpn)
                            m_price = re.search(r"\$(\d[\d,]*\.\d{2})", txt)
                            t_el = card.select_one("a[href*='/product/'], h2, h3, .product-title")
                            if mpn_alnum and m_price and t_el:
                                title = clean_title(t_el.get_text(" ", strip=True))
                                brand = title.split()[0] if title else ""
                                price = safe_float(m_price.group(1))
                                if (
                                    is_valid_mpn(mpn_alnum)
                                    and 0.50 <= price <= 1500.0
                                    and not is_blocked(brand, title, blocked)
                                ):
                                    qty = parse_pack_qty(title)
                                    unit_cost = round(price / qty, 4) if qty > 1 else round(price, 4)
                                    k = f"{mpn_alnum}::{title[:55]}"
                                    if k not in records_by_key:
                                        records_by_key[k] = {
                                            "vendor": "GRAINGER",
                                            "brand": brand.upper(),
                                            "item_number": item_num,
                                            "sku": item_num or mpn,
                                            "mpn": mpn,
                                            "mpn_clean": mpn_alnum,
                                            "clean_mpn": mpn_alnum,
                                            "upc": "",
                                            "upc_gtin14": "",
                                            "gtin14": "",
                                            "description": title[:180],
                                            "title": title[:180],
                                            "unit_cost": unit_cost,
                                            "wholesale_cost": unit_cost,
                                            "pack_qty": qty,
                                            "case_qty": qty,
                                            "in_stock": "YES",
                                            "direct_url": (
                                                f"{BASE_URL}/product/{item_num}"
                                                if item_num
                                                else f"{BASE_URL}/search?searchQuery={quote_plus(mpn)}"
                                            ),
                                        }
                        if len(records_by_key) == before and pg > 1:
                            break
                    except Exception:
                        break
            browser.close()
    except Exception as exc:
        logger.warning("Grainger Playwright notice: %s", exc)

    rows = list(records_by_key.values())
    if rows:
        df_new = pd.DataFrame(rows)
        dfs = [df_new]
        if GRAINGER_NORM_PQ.exists():
            try:
                old_df = pd.read_parquet(GRAINGER_NORM_PQ)
                if "mpn_clean" in old_df.columns:
                    dfs.append(old_df)
            except Exception:
                pass
        df = pd.concat(dfs, ignore_index=True).drop_duplicates(
            subset=["mpn_clean", "title"], keep="first"
        )
        for p in (GRAINGER_INCOMING_CSV, GRAINGER_CSV_PATH, GRAINGER_NORM_CSV):
            df.to_csv(p, index=False)
        try:
            df.to_parquet(GRAINGER_NORM_PQ, index=False)
        except Exception:
            pass

        gconn = sqlite3.connect(str(GRAINGER_DB_PATH))
        gconn.execute("""
            CREATE TABLE IF NOT EXISTS grainger_items (
                item_number TEXT,
                mpn TEXT,
                brand TEXT,
                description TEXT,
                wholesale_cost REAL,
                PRIMARY KEY (item_number, mpn)
            )
        """)
        for r in rows:
            gconn.execute(
                "INSERT OR REPLACE INTO grainger_items "
                "(item_number, mpn, brand, description, wholesale_cost) VALUES (?, ?, ?, ?, ?)",
                (r["item_number"], r["mpn_clean"], r["brand"], r["title"], float(r["unit_cost"])),
            )
        gconn.commit()
        gconn.close()
        logger.info("Harvested & persisted %d Grainger portal SKUs.", len(df))

    return rows


def get_main_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    return conn


def normalize_existing_grainger_vendors(conn: sqlite3.Connection) -> int:
    cur = conn.cursor()
    rows = cur.execute("""
        SELECT asin, vendor, notes, direct_url
        FROM verified_deals
        WHERE UPPER(vendor) LIKE 'GRAINGER (%'
    """).fetchall()

    updated = 0
    for r in rows:
        asin = r["asin"]
        v_str = str(r["vendor"] or "")
        m = re.search(r"GRAINGER\s*\(([^)]+)\)", v_str, re.I)
        sku = m.group(1).strip().upper() if m else ""
        old_notes = str(r["notes"] or "").strip()
        new_notes = old_notes if old_notes else (f"[GRAINGER #{sku}]" if sku else "[GRAINGER CATALOG]")
        if sku and sku not in new_notes:
            new_notes = f"[GRAINGER #{sku}] {new_notes}"
        new_url = str(r["direct_url"] or "").strip()
        if not new_url and sku:
            new_url = f"https://www.grainger.com/product/{sku}"

        cur.execute("""
            UPDATE verified_deals
            SET vendor = 'GRAINGER',
                notes = ?,
                direct_url = ?
            WHERE asin = ?
        """, (new_notes, new_url, asin))
        updated += 1

    cur.execute("""
        UPDATE verified_deals
        SET vendor = 'GRAINGER',
            status = 'MANUAL_REVIEW',
            confidence_tier = COALESCE(NULLIF(confidence_tier, ''), '[GRAINGER CART VERIFY]'),
            updated_at = ?
        WHERE UPPER(COALESCE(vendor, '')) LIKE '%GRAINGER%'
          AND status = 'VERIFY_GRAINGER_CART'
    """, (datetime.now(timezone.utc).isoformat(),))
    promoted_cart = cur.rowcount
    if promoted_cart > 0:
        logger.info("Promoted %d Grainger VERIFY_GRAINGER_CART rows to MANUAL_REVIEW.", promoted_cart)

    conn.commit()
    return updated + promoted_cart


def load_clean_grainger_index() -> Dict[str, List[dict]]:
    raw_records: List[dict] = []

    if GRAINGER_DB_PATH.exists():
        try:
            gconn = sqlite3.connect(str(GRAINGER_DB_PATH))
            gconn.row_factory = sqlite3.Row
            for r in gconn.execute(
                "SELECT item_number, mpn, brand, description, wholesale_cost FROM grainger_items"
            ):
                raw_records.append(dict(r))
            gconn.close()
        except Exception as e:
            logger.warning("Error reading grainger_parsed_cache.db: %s", e)

    if not raw_records and GRAINGER_CSV_PATH.exists():
        try:
            with open(GRAINGER_CSV_PATH, encoding="utf-8", errors="ignore") as f:
                for r in csv.DictReader(f):
                    raw_records.append(r)
        except Exception as e:
            logger.warning("Error reading Grainger_Catalog.csv: %s", e)

    by_mpn: Dict[str, List[dict]] = {}
    seen_pairs: Set[tuple] = set()

    for rec in raw_records:
        item_num = clean_alnum(rec.get("item_number"))
        mpn_clean = clean_alnum(rec.get("mpn"))
        brand_raw = str(rec.get("brand") or "").strip().upper()
        desc = clean_title(rec.get("description") or "")
        cost = safe_float(rec.get("wholesale_cost") or rec.get("unit_cost"))

        if not is_valid_mpn(mpn_clean) or cost <= 0.25:
            continue
        if item_num and not is_valid_grainger_item_num(item_num):
            continue

        pair_key = (item_num or mpn_clean, mpn_clean)
        if pair_key in seen_pairs:
            continue
        seen_pairs.add(pair_key)

        by_mpn.setdefault(mpn_clean, []).append({
            "item_number": item_num,
            "mpn": mpn_clean,
            "brand": brand_raw,
            "description": desc,
            "wholesale_cost": round(cost, 2),
        })

    logger.info("Loaded %d priced Grainger catalog SKUs across %d unique MPNs.", len(seen_pairs), len(by_mpn))
    return by_mpn


def brands_compatible(amz_brand: str, gr_brand: str, title: str) -> bool:
    ab = clean_alnum(amz_brand)
    gb = clean_alnum(gr_brand)
    if not ab:
        return False
    if not gb or gb in ("GRAINGER", "APPROVEDVENDOR", "UNKNOWN", "NA"):
        return True
    if ab == gb or ab in gb or gb in ab:
        return True
    return gb in clean_alnum(title)


def keepa_request_with_retry(
    method: str, url: str, params: Dict[str, Any], json_body: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    for attempt in range(1, 16):
        try:
            if method == "POST":
                resp = requests.post(
                    url,
                    params=params,
                    json=json_body,
                    headers={"Content-Type": "application/json"},
                    timeout=45,
                )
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
        if isinstance(data.get("tokensLeft"), (int, float)) and data["tokensLeft"] <= 35:
            time.sleep(35)
        return data
    raise RuntimeError("Keepa rate limit persisted.")


def run_grainger_keepa_finder(blocked: Set[str], pages: int = 2) -> int:
    if not KEEPA_API_KEY:
        return 0
    clean_brands = [b for b in GRAINGER_MRO_BRANDS if not is_blocked(b, b, blocked)]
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
            "perPage": 400,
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
            logger.info(
                "[GRAINGER-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)",
                data.get("totalResults", len(batch)),
                page,
                len(batch),
            )
            candidate_asins.extend(batch)
            if len(batch) < 400:
                break
        except Exception as e:
            logger.warning("Grainger Keepa Finder error: %s", e)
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
                params={
                    "key": KEEPA_API_KEY,
                    "domain": 1,
                    "asin": ",".join(chunk),
                    "stats": 90,
                    "history": 0,
                },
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
            upc = next(
                (normalize_upc(c) for fld in ("upcList", "eanList") for c in (prod.get(fld) or []) if normalize_upc(c)),
                "",
            )
            if round((prod.get("packageWeight") or prod.get("itemWeight") or 0) / 453.592, 2) > 10.0:
                continue

            stats = prod.get("stats") or {}
            current, avg90 = stats.get("current") or [], stats.get("avg90") or []
            bb_c = next(
                (current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0),
                0,
            )
            a90_c = next(
                (avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0),
                bb_c,
            )
            bb = (
                min(round(bb_c / 100.0, 2), round(a90_c / 100.0, 2))
                if a90_c > 0
                else round(bb_c / 100.0, 2)
            )
            if bb < 13.50:
                continue

            fba = max(0, int(stats.get("offerCountFBA") or 0))
            fbm = max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(
                fba + fbm,
                int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0),
            )
            if total_sellers < 2 or not ((fba == 0 and fbm >= 2) or (1 <= fba <= 7)):
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 8.0:
                continue

            landed_cogs = round(bb * 0.48, 2)
            ref_fee = round(bb * 0.12, 2)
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
            gr_url = f"{BASE_URL}/search?searchQuery={quote_plus(lookup)}"
            qualified.append({
                "asin": asin,
                "title": title[:180],
                "brand": brand.upper(),
                "monthly_velocity": vel,
                "sales_rank": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
                "buy_box_price": bb,
                "wholesale_cost": landed_cogs,
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "monthly_profit_pool": monthly_pool,
                "vendor": "GRAINGER",
                "confidence_tier": "[KEEPA MRO DISCOVERY]",
                "status": "MANUAL_REVIEW",
                "mpn": mpn,
                "upc": upc,
                "direct_url": gr_url,
                "notes": (
                    f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify Grainger Quote) "
                    f"({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {gr_url}"
                ),
            })
        time.sleep(1.5)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if qualified and os.path.exists(DB_PATH):
        conn = get_main_db()
        now_iso = datetime.now(timezone.utc).isoformat()
        for item in qualified:
            row_map = {**item, "roi_percent": item["roi_pct"], "created_at": now_iso, "updated_at": now_iso}
            upsert_verified_deal_safe(conn, row_map)
        conn.commit()
        conn.close()

    return len(qualified)


def post_grainger_leads(leads: List[Dict[str, Any]]) -> None:
    if not WEBHOOK_URL or not leads:
        if not WEBHOOK_URL:
            logger.info("SHEET_WEBHOOK_URL not set; skipping Google Sheets webhook push.")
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


def run_grainger_matcher(skip_sheet: bool = False, run_pipeline: bool = False) -> int:
    lock_fp = open(MATCHER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another GraingerMatcher instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        blocked_brands = load_blocked_brands()
        portal_rows = harvest_grainger_portal_and_persist(blocked_brands, max_pages=4)

        conn = get_main_db()
        normalize_existing_grainger_vendors(conn)

        grainger_by_mpn = load_clean_grainger_index()
        cur = conn.cursor()

        if grainger_by_mpn:
            cur.execute("SELECT asin FROM rejected_asins")
            rejected_set = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

            cur.execute("SELECT asin, vendor, status FROM verified_deals")
            existing_deals = {}
            for r in cur.fetchall():
                a = str(r["asin"] or "").strip().upper()
                if str(r["status"] or "").upper() in ("REJECTED", "BLOCKED_IP_BRAND"):
                    rejected_set.add(a)
                else:
                    existing_deals[a] = str(r["vendor"] or "").upper()

            cc_cols = {r["name"] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}
            sellers_expr = "COALESCE(num_sellers, 3)" if "num_sellers" in cc_cols else "3"

            cur.execute(f"""
                SELECT
                    asin, title, brand, mpn,
                    COALESCE(amazon_pack_qty, 1) AS amz_pack,
                    COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS buy_box,
                    COALESCE(monthly_sold, 0) AS monthly_sold,
                    COALESCE(drops_90, 0) AS drops_90,
                    COALESCE(sales_rank, 0) AS sales_rank,
                    COALESCE(referral_pct, 0.15) AS referral_pct,
                    COALESCE(fba_fee, 0) AS fba_fee,
                    COALESCE(gating_status, '') AS gating_status,
                    {sellers_expr} AS num_sellers
                FROM candidate_cache
                WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 13.5
                  AND COALESCE(is_hazmat, 0) = 0
                  AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
                  AND COALESCE(monthly_sold, 0) >= {int(MIN_VERIFIED_VELOCITY)}
            """)

            now_iso = datetime.now(timezone.utc).isoformat()
            exported_rows: List[dict] = []

            for row in cur.fetchall():
                asin = str(row["asin"] or "").strip().upper()
                if len(asin) != 10 or asin in rejected_set:
                    continue

                prev_vendor = existing_deals.get(asin, "")
                if prev_vendor in (
                    "CONTARMARKET", "PRIME NATIONAL", "MSC DIRECT", "MIDLAND METAL",
                    "BCI", "FRONTIER", "CONTOUR", "AFFIRMA", "MARLO BEAUTY SUPPLY", "ZORO",
                ):
                    continue

                brand = str(row["brand"] or "").strip()
                brand_up = brand.upper()
                if not brand_up or is_blocked(brand_up, "", blocked_brands):
                    continue

                title = clean_title(row["title"] or "")
                bb = float(row["buy_box"] or 0.0)
                amz_pack = max(1, int(float(row["amz_pack"] or 1)))
                ref_pct = float(row["referral_pct"] or 0.15)
                if ref_pct > 1.0:
                    ref_pct /= 100.0
                fba_fee = float(row["fba_fee"] or 0.0) or max(3.75, bb * 0.18)

                ms = int(row["monthly_sold"] or 0)
                d90 = int(row["drops_90"] or 0)
                vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)
                if vel < int(MIN_VERIFIED_VELOCITY):
                    continue

                candidate_keys: List[str] = []
                raw_mpn = clean_alnum(row["mpn"])
                if is_valid_mpn(raw_mpn):
                    candidate_keys.append(raw_mpn)

                for tok in re.findall(r"\b[A-Za-z0-9-]{3,22}\b", title):
                    ck = clean_alnum(tok)
                    if is_valid_mpn(ck) and ck not in candidate_keys:
                        candidate_keys.append(ck)

                chosen = None
                matched_mpn = ""
                for ck in candidate_keys:
                    cands = grainger_by_mpn.get(ck)
                    if not cands:
                        continue
                    for c in cands:
                        if brands_compatible(brand_up, c["brand"], title) and c["wholesale_cost"] > 0.25:
                            chosen = c
                            matched_mpn = ck
                            break
                    if chosen:
                        break

                if not chosen:
                    continue

                item_num = chosen["item_number"]
                raw_cost = chosen["wholesale_cost"]
                cogs = round(
                    raw_cost * amz_pack if (amz_pack > 1 and raw_cost * amz_pack < bb * 0.72) else raw_cost,
                    2,
                )
                if cogs <= 0.50 or cogs >= bb:
                    continue

                net_profit = round(bb - (bb * ref_pct) - fba_fee - cogs, 2)
                if net_profit < float(MIN_VERIFIED_NET_PROFIT):
                    continue

                roi_pct = round((net_profit / cogs) * 100.0, 2)
                if roi_pct < 25.0 or roi_pct > 300.0:
                    continue

                sellers = max(2, int(row["num_sellers"] or 3))
                our_share = max(1, round(vel / float(sellers)))
                your_pool = round(our_share * net_profit, 2)
                if your_pool < float(MIN_VERIFIED_PROFIT_POOL):
                    continue

                monthly_pool = round(vel * net_profit, 2)
                rank = int(row["sales_rank"] or 25000)
                g_stat = str(row["gating_status"] or "").upper()
                gate_suffix = "[UNGATED]" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "[VERIFY GATING / LOA]"
                deal_status = "READY_TO_BUY" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "ACTIVE"

                search_key = matched_mpn or raw_mpn or title[:35]
                direct_url = (
                    f"https://www.grainger.com/product/{item_num}"
                    if item_num
                    else f"https://www.grainger.com/search?searchQuery={search_key}"
                )
                notes = (
                    f"[GRAINGER #{item_num}] MPN {search_key} | Catalog COGS ${cogs:.2f} | "
                    f"Your Pool ${your_pool:.2f}/mo | {gate_suffix}"
                )

                upsert_verified_deal_safe(conn, {
                    "asin": asin,
                    "title": title[:180],
                    "brand": brand,
                    "vendor": "GRAINGER",
                    "confidence_tier": "[VERIFIED 95%+]",
                    "sales_rank": rank,
                    "monthly_velocity": vel,
                    "monthly_profit_pool": monthly_pool,
                    "buy_box_price": bb,
                    "wholesale_cost": cogs,
                    "max_allowable_buy_cost": cogs,
                    "net_profit": net_profit,
                    "roi_pct": roi_pct,
                    "roi_percent": roi_pct,
                    "notes": notes,
                    "direct_url": direct_url,
                    "status": deal_status,
                    "updated_at": now_iso,
                })
                exported_rows.append({
                    "asin": asin,
                    "brand": brand,
                    "title": title[:160],
                    "grainger_item": item_num,
                    "mpn": search_key,
                    "wholesale_cost": cogs,
                    "buy_box_price": bb,
                    "net_profit": net_profit,
                    "roi_pct": roi_pct,
                    "monthly_velocity": vel,
                    "monthly_profit_pool": monthly_pool,
                    "direct_url": direct_url,
                })

            conn.commit()
            if exported_rows:
                exported_rows.sort(key=lambda x: x["monthly_profit_pool"], reverse=True)
                with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=list(exported_rows[0].keys()))
                    writer.writeheader()
                    writer.writerows(exported_rows)
                OUT_JSON.write_text(json.dumps(exported_rows, indent=2), encoding="utf-8")

        conn.close()
        keepa_leads = run_grainger_keepa_finder(blocked_brands, pages=2)

        conn2 = get_main_db()
        gr_rows = conn2.cursor().execute("""
            SELECT asin, title, brand, vendor, confidence_tier, sales_rank,
                   monthly_velocity, monthly_profit_pool, buy_box_price,
                   wholesale_cost, net_profit, roi_pct, notes, direct_url, status
            FROM verified_deals
            WHERE UPPER(COALESCE(vendor, '')) = 'GRAINGER'
              AND status IN ('ACTIVE', 'QUALIFIED', 'READY_TO_BUY', 'MANUAL_REVIEW')
        """).fetchall()
        conn2.close()

        leads_to_push = [dict(r) for r in gr_rows]
        if not skip_sheet and leads_to_push:
            post_grainger_leads(leads_to_push)
            logger.info(
                "Synced %d unified GRAINGER leads directly to Google Sheets (portal_skus=%d, keepa_leads=%d).",
                len(leads_to_push),
                len(portal_rows),
                keepa_leads,
            )
        elif skip_sheet:
            logger.info(
                "--skip-sheet active: skipped Google Sheets push (gr_leads=%d, portal_skus=%d, keepa_leads=%d).",
                len(leads_to_push),
                len(portal_rows),
                keepa_leads,
            )

        if run_pipeline and (portal_rows or keepa_leads > 0):
            cmds = [
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
            ]
            if not skip_sheet:
                cmds.append([
                    sys.executable,
                    str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"),
                    "--batch-size",
                    "75",
                    "--max-modeled",
                    "10500",
                ])
            for cmd in cmds:
                if Path(cmd[1]).exists():
                    subprocess.run(cmd, check=False)

        return len(leads_to_push)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Unified Grainger Industrial & MRO Catalog Matcher + Scraper v2.7"
    )
    parser.add_argument(
        "--once",
        "--run-once",
        action="store_true",
        dest="once",
        help="Run single Grainger match pass and exit",
    )
    parser.add_argument(
        "--skip-sheet",
        action="store_true",
        help="Skip pushing leads to Google Sheets webhook and backlog sync",
    )
    parser.add_argument(
        "--run-pipeline",
        action="store_true",
        help="Explicitly trigger downstream auto_cross_catalog_matcher_daemon.py and sheet backlog push",
    )
    args = parser.parse_args()

    run_grainger_matcher(skip_sheet=args.skip_sheet, run_pipeline=args.run_pipeline)
    if not args.once:
        while True:
            time.sleep(86400)
            run_grainger_matcher(skip_sheet=args.skip_sheet, run_pipeline=args.run_pipeline)


if __name__ == "__main__":
    main()
