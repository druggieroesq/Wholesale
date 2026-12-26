#!/usr/bin/env python3
"""
tools/scrape_jb_tools.py (v3.8 — Safe Upsert + Word-Boundary Blocklist + --run-pipeline Gate)
---------------------------------------------------------------------------------------------
Upgrades in v3.8:
- Replaces `INSERT OR REPLACE INTO verified_deals` with `upsert_verified_deal_safe()`
  preserving terminal/audit statuses (`BLOCKED_IP_BRAND`, `REJECTED_*`, `FINALIZED`, etc.).
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on normalized brand only.
- Gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`,
  `push_full_backlog_to_sheet.py`, and `multipack_reverse_upc_hunter.py` behind explicit `--run-pipeline`.
- Checks vendor-specific `JB_USER` / `JB_PASS` first before falling back to shared
  `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`.
- Guards Parquet merge against legacy rows missing `brand` / `mpn_clean` columns.
- Preserves v3.7 real MPN extraction (`JB[A-Z]{3}` stripping + title `(MPN)`), existing Parquet
  sanitizer, `clean_title()`, 13->12 EAN->UPC normalization, and `RESIDENTIAL_PROXY` support.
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
import urllib.parse
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "JB TOOLS"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

# Legacy internal distributor prefixes JB Tools prepends to MPNs (stripped only if len > prefix + 3)
STRIP_MPN_PREFIXES: Tuple[str, ...] = ("AH", "ALC", "JBT")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] JBToolsScraper: %(message)s",
)
logger = logging.getLogger("JBToolsScraper")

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

OUT_CSV = INCOMING_DIR / "Jb_Tools_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Jb_Tools_Catalog.csv"
NORM_CSV = INDEXED_DIR / "jb_tools_normalized.csv"
NORM_PQ = INDEXED_DIR / "jb_tools_normalized.parquet"
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
SEEN_ASINS_FILE = DATA_DIR / "jb_tools_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_jb_tools.lock")
WEBHOOK_LOCK = Path("/tmp/sheet_webhook.lock")

BASE_URL = "https://www.jbtools.com"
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

JB_TOOLS_BRANDS = [
    "Lisle",
    "Astro Pneumatic Tool",
    "Astro Pneumatic",
    "GearWrench",
    "OTC",
    "Autel",
    "CTA Tools",
    "Mityvac",
    "Lang Tools",
    "Sunex Tools",
    "Grey Pneumatic",
    "TEKTON",
    "Mayhew",
    "VIM Tools",
    "Titan Tools",
    "Cal-Van Tools",
    "Performance Tool",
    "Schumacher",
    "NOCO",
    "Kastar",
    "Milton",
    "Lincoln Industrial",
    "Plews & Edelmann",
    "Bussmann",
    "Dorman",
]

FALLBACK_SEARCHSPRING_SITE_IDS = ("y2a01u", "8f3w1b", "jbtools")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": f"{BASE_URL}/",
}


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific JB_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("JB_USER", "JB_EMAIL")
    pwd = first("JB_PASS", "JB_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")
    return user, pwd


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


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def clean_mpn(mpn: Any, title: str = "") -> str:
    """
    Extract the real manufacturer MPN so JB Tools rows match Amazon listings:
    1. Prefer an explicit trailing `(MPN)` in the product title (e.g., `(JNC660)`, `(75375)`).
    2. Strip JB Tools' internal `JB` + 3-letter brand code prefix (`JBCLOJNC660` -> `JNC660`).
    3. Strip legacy internal prefixes (`AH`, `ALC`, `JBT`).
    """
    if title:
        m_title = re.search(r"\(([A-Za-z0-9\-]{3,20})\)\s*$", str(title).strip())
        if m_title:
            extracted = re.sub(r"[^A-Za-z0-9]", "", m_title.group(1)).upper()
            if extracted:
                return extracted

    m = str(mpn or "").strip().upper()
    if re.match(r"^JB[A-Z]{3}[A-Z0-9]{3,}$", m):
        return m[5:]
    for pfx in STRIP_MPN_PREFIXES:
        if m.startswith(pfx) and len(m) > len(pfx) + 3:
            m = m[len(pfx):]
            break
    return m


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
    m = re.search(r"(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|set|bundle|box|case)\b", text or "", re.I)
    if m:
        val = int(m.group(1))
        if 1 <= val <= 48:
            return val
    return 1


def create_jb_session(proxies: Optional[Dict[str, str]] = None) -> Tuple[requests.Session, str]:
    """
    Authenticates into JB Tools (`JB_USER` / `JB_PASS`, then `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`)
    if configured and auto-discovers the live SearchSpring `siteId` from `jbtools.com` HTML.
    """
    session = requests.Session()
    session.headers.update(HEADERS)
    if proxies:
        session.proxies.update(proxies)

    dist_user, dist_pass = get_distributor_credentials()
    if dist_user and dist_pass:
        login_url = f"{BASE_URL}/login.php"
        post_url = f"{BASE_URL}/login.php?action=check_login"
        try:
            r0 = session.get(login_url, timeout=20)
            if r0.status_code == 200:
                soup = BeautifulSoup(r0.text, "html.parser")
                payload: Dict[str, str] = {"login_email": dist_user, "login_pass": dist_pass}
                for inp in soup.select("form input[type='hidden']"):
                    if inp.get("name"):
                        payload[inp["name"]] = inp.get("value", "")
                resp = session.post(post_url, data=payload, headers={"Referer": login_url}, timeout=20, allow_redirects=True)
                if "sign out" in resp.text.lower() or "account.php" in resp.url.lower():
                    logger.info(f"JB Tools wholesale/dealer session verified ({dist_user}).")
        except Exception as exc:
            logger.warning(f"JB Tools HTTP login notice ({exc}); continuing...")

    discovered_site_id = ""
    try:
        home = session.get(BASE_URL, timeout=20)
        if home.status_code == 200:
            m = re.search(r"searchspring\.net/[^\"']*[?&]siteId=([a-z0-9]{4,12})", home.text, re.I)
            if not m:
                m = re.search(r'siteId["\']?\s*[:=]\s*["\']([a-z0-9]{4,12})["\']', home.text, re.I)
            if m:
                discovered_site_id = m.group(1)
                logger.info(f"Auto-discovered live JB Tools SearchSpring siteId: {discovered_site_id}")
    except Exception:
        pass

    return session, discovered_site_id


def fetch_jb_searchspring_catalog(
    session: requests.Session,
    discovered_site_id: str,
    blocked: Set[str],
    max_items: int = 0,
    inbound_per_unit: float = 0.45,
) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    seen_keys: Set[Tuple[str, str]] = set()
    api_headers = {
        "User-Agent": HEADERS["User-Agent"],
        "Accept": "application/json",
        "Origin": BASE_URL,
        "Referer": f"{BASE_URL}/",
    }

    candidate_ids = []
    if discovered_site_id:
        candidate_ids.append(discovered_site_id)
    for sid in FALLBACK_SEARCHSPRING_SITE_IDS:
        if sid not in candidate_ids:
            candidate_ids.append(sid)

    active_site_id = None
    for sid in candidate_ids:
        try:
            r = session.get(
                "https://api.searchspring.net/api/search/search.json",
                params={"siteId": sid, "resultsFormat": "native", "q": "", "resultsPerPage": 100, "page": 1},
                headers=api_headers,
                timeout=15,
            )
            if r.status_code == 200 and (r.json().get("results") or []):
                active_site_id = sid
                break
        except Exception:
            continue

    if not active_site_id:
        logger.warning("SearchSpring endpoint unavailable; trying JB Tools XML sitemap fallback...")
        return fetch_jb_sitemap_fallback(session, blocked, max_items=max_items, inbound_per_unit=inbound_per_unit)

    max_pages = 500 if max_items <= 0 else max(1, (max_items // 100) + 1)
    for page in range(1, max_pages + 1):
        if max_items > 0 and len(records) >= max_items:
            break
        try:
            r = session.get(
                "https://api.searchspring.net/api/search/search.json",
                params={"siteId": active_site_id, "resultsFormat": "native", "q": "", "resultsPerPage": 100, "page": page},
                headers=api_headers,
                timeout=20,
            )
            if r.status_code != 200:
                break
            results = r.json().get("results") or []
            if not results:
                break

            for it in results:
                if max_items > 0 and len(records) >= max_items:
                    break
                brand = str(it.get("brand") or it.get("manufacturer") or "").strip()
                if not brand or is_blocked(brand, blocked):
                    continue
                title = clean_title(it.get("name") or it.get("title") or "")
                mpn = clean_mpn(it.get("mpn") or it.get("sku") or "", title=title)
                upc = normalize_upc(it.get("upc") or it.get("gtin") or "")
                try:
                    raw_price = float(str(it.get("price") or 0).replace("$", "").replace(",", ""))
                except ValueError:
                    raw_price = 0.0
                if not title or raw_price < 2.0 or raw_price > 1500.0 or (not upc and not mpn):
                    continue

                pack_qty = extract_pack_count(title)
                unit_cogs = round((raw_price / pack_qty) + inbound_per_unit, 2)
                mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn)
                raw_url = str(it.get("url") or "").strip()
                direct_url = (
                    raw_url if raw_url.startswith("http")
                    else f"{BASE_URL}/{raw_url.lstrip('/')}" if raw_url
                    else f"{BASE_URL}/search?search_query={urllib.parse.quote_plus(mpn or upc)}"
                )
                key = (norm_brand(brand), upc or mpn)
                if key in seen_keys:
                    continue
                seen_keys.add(key)
                records.append({
                    "vendor": VENDOR_NAME,
                    "brand": norm_brand(brand),
                    "sku": mpn,
                    "mpn": mpn,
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

            if page % 25 == 0:
                logger.info(f"  SearchSpring page {page} | Harvested {len(records):,} unique JB Tools SKUs so far...")
        except Exception:
            break
        time.sleep(0.35)

    logger.info(f"SearchSpring harvested {len(records):,} clean JB Tools SKUs.")
    return records


def fetch_jb_sitemap_fallback(
    session: requests.Session,
    blocked: Set[str],
    max_items: int = 0,
    inbound_per_unit: float = 0.45,
) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    limit = max_items if max_items > 0 else 2500
    try:
        sm = session.get(f"{BASE_URL}/xmlsitemap.php", timeout=25)
        if sm.status_code != 200 or "<loc>" not in sm.text:
            return []
        root = ET.fromstring(sm.text)
        sub_maps = [el.text.strip() for el in root.iter() if el.tag.endswith("loc") and el.text and "products" in el.text.lower()]
        prod_urls: List[str] = []
        for sub in sub_maps[:5]:
            r_sub = session.get(sub, timeout=25)
            if r_sub.status_code == 200 and "<loc>" in r_sub.text:
                s_root = ET.fromstring(r_sub.text)
                for el in s_root.iter():
                    if el.tag.endswith("loc") and el.text:
                        prod_urls.append(el.text.strip())
                        if len(prod_urls) >= limit:
                            break
            if len(prod_urls) >= limit:
                break

        for u in prod_urls[:limit]:
            try:
                rp = session.get(u, timeout=20)
                if rp.status_code != 200:
                    continue
                soup = BeautifulSoup(rp.text, "html.parser")
                for sc in soup.find_all("script", type="application/ld+json"):
                    ld = json.loads(sc.string or "")
                    nodes = ld if isinstance(ld, list) else ld.get("@graph", [ld])
                    for n in nodes:
                        if isinstance(n, dict) and "product" in str(n.get("@type", "")).lower():
                            b_obj = n.get("brand")
                            brand = b_obj.get("name", "") if isinstance(b_obj, dict) else str(b_obj or "")
                            if not brand or is_blocked(brand, blocked):
                                continue
                            title = clean_title(n.get("name") or "")
                            mpn = clean_mpn(n.get("mpn") or n.get("sku") or "", title=title)
                            upc = normalize_upc(n.get("gtin12") or n.get("gtin13") or n.get("gtin") or "")
                            offers = n.get("offers") or {}
                            if isinstance(offers, list) and offers:
                                offers = offers[0]
                            price = float(offers.get("price") or 0) if isinstance(offers, dict) else 0.0
                            if title and price >= 2.0 and (mpn or upc):
                                pack_qty = extract_pack_count(title)
                                unit_cogs = round((price / pack_qty) + inbound_per_unit, 2)
                                mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn)
                                records.append({
                                    "vendor": VENDOR_NAME,
                                    "brand": norm_brand(brand),
                                    "sku": mpn,
                                    "mpn": mpn,
                                    "mpn_clean": mpn_alnum,
                                    "clean_mpn": mpn_alnum,
                                    "upc": upc,
                                    "upc_gtin14": upc.zfill(14) if upc else "",
                                    "gtin14": upc.zfill(14) if upc else "",
                                    "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
                                    "title": title[:180],
                                    "wholesale_cost": unit_cogs,
                                    "unit_cost": unit_cogs,
                                    "case_cost": round(price, 2),
                                    "uom": "EA",
                                    "pack_qty": pack_qty,
                                    "case_qty": pack_qty,
                                    "in_stock": "YES",
                                    "direct_url": u,
                                })
            except Exception:
                continue
            time.sleep(0.35)
    except Exception as exc:
        logger.warning(f"JB Tools sitemap fallback notice: {exc}")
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
        mpn = clean_mpn(r.get("mpn") or "", title=str(r.get("title") or ""))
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
        logger.info("Backfilled %d missing raw_upc values into existing JB Tools queue rows.", backfilled_upcs)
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
            logger.info(f"[KEEPA-PACE] tokensLeft={tokens_left}; sleeping 15s...")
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


def run_jb_keepa_finder(
    blocked: Set[str],
    catalog_lookup: Dict[str, float],
    per_page: int = 100,
    pages: int = 3,
) -> int:
    if not KEEPA_API_KEY:
        logger.warning("KEEPA_API_KEY not set; skipping JB Tools Keepa Finder.")
        return 0

    clean_brands = [b for b in JB_TOOLS_BRANDS if not is_blocked(b, blocked)]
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
            batch = [str(a).strip().upper() for a in (data.get("asinList") or []) if a]
            logger.info(f"[JB-KEEPA-FINDER] Matched {data.get('totalResults', len(batch))} total ASINs (page {page}: {len(batch)})")
            candidate_asins.extend(batch)
            if len(batch) < per_page:
                break
        except Exception as e:
            logger.warning(f"JB Keepa Finder error: {e}")
            break

    new_asins = [a for a in dict.fromkeys(candidate_asins) if a not in seen]
    if not new_asins:
        return 0

    promoted_leads: List[Dict[str, Any]] = []
    unmapped_candidates: List[Dict[str, Any]] = []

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

            pkg_weight_g = prod.get("packageWeight") or prod.get("itemWeight") or 0
            if pkg_weight_g and (pkg_weight_g / 453.592) > 10.0:
                continue

            stats = prod.get("stats") or {}
            current = stats.get("current") or []
            avg90 = stats.get("avg90") or []
            bb_cents = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            avg90_cents = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_cents)
            bb = min(round(bb_cents / 100.0, 2), round(avg90_cents / 100.0, 2)) if avg90_cents > 0 else round(bb_cents / 100.0, 2)
            if bb < 13.5:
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
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 8.0:
                continue

            ref_fee = round(bb * 0.12, 2)
            fba_fee_cents = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_fee_cents / 100.0, 2) if fba_fee_cents > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            surcharge_35 = round(base_fba * 0.035, 2)
            sub15_fee = 0.38 if bb < 15.0 else 0.0
            fba_fee = round(base_fba + surcharge_35 + sub15_fee, 2)

            net_payout = round(bb - ref_fee - fba_fee, 2)
            max_cogs = round(net_payout / 1.25, 2)
            if max_cogs <= 2.0:
                continue

            mpn = clean_mpn(prod.get("partNumber") or prod.get("model") or "", title=title)
            upc = ""
            for fld in ("upcList", "eanList"):
                for c in prod.get(fld) or []:
                    upc = normalize_upc(c)
                    if upc:
                        break
                if upc:
                    break

            pack_cnt = extract_pack_count(title)
            mpn_clean = re.sub(r"[^A-Z0-9]", "", mpn)
            real_unit_cost = catalog_lookup.get(upc) or catalog_lookup.get(mpn_clean) or 0.0
            has_verified_cost = real_unit_cost > 0.25
            lookup = mpn or upc or title[:45]
            jb_url = f"{BASE_URL}/search?search_query={urllib.parse.quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"
            seen.add(asin)

            landed = round(real_unit_cost * pack_cnt, 2) if has_verified_cost else round(bb * 0.48, 2)
            cogs_ratio = landed / bb if bb > 0 else 0.0
            net_profit = round(net_payout - landed, 2)
            roi_pct = round((net_profit / max(0.01, landed)) * 100.0, 1)
            your_pool = round(our_share * net_profit, 2)

            base_item = {
                "asin": asin,
                "title": title,
                "brand": norm_brand(brand),
                "pack_count": pack_cnt,
                "monthly_velocity": vel,
                "drops_90": drops_90,
                "competitive_fba": fba,
                "total_sellers": total_sellers,
                "sales_rank": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
                "buy_box_price": bb,
                "avg90_bb": round(avg90_cents / 100.0, 2),
                "fba_fee": fba_fee,
                "mpn": mpn,
                "upc": upc,
                "direct_url": jb_url,
            }

            if (
                vel >= int(MIN_VERIFIED_VELOCITY)
                and net_profit >= float(MIN_VERIFIED_NET_PROFIT)
                and your_pool >= float(MIN_VERIFIED_PROFIT_POOL)
                and roi_pct >= 25.0
            ):
                if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                    lead_status = "QUARANTINED_PACK_CHECK"
                    conf_tier = "[QUARANTINED — SUB-15% COGS]"
                else:
                    lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
                    conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA TOOL DISCOVERY]"

                cost_note = (
                    f"Verified JB Tools Catalog COGS ${landed:.2f}"
                    if has_verified_cost
                    else f"Est. Wholesale COGS ${landed:.2f} (Verify JB Tools Quote)"
                )
                promoted_leads.append({
                    **base_item,
                    "vendor": VENDOR_NAME,
                    "confidence_tier": conf_tier,
                    "status": lead_status,
                    "wholesale_cost": landed,
                    "net_profit": net_profit,
                    "roi_pct": roi_pct,
                    "monthly_profit_pool": round(vel * net_profit, 2),
                    "notes": f"{order_tag} {cost_note} | ROI {roi_pct:.1f}% | Your Pool ${your_pool:.2f}/mo | {jb_url}",
                })
            else:
                unmapped_candidates.append({
                    **base_item,
                    "wholesale_cost": max_cogs,
                })
        time.sleep(2.0)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")

    if os.path.exists(DB_PATH):
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        cur = conn.cursor()
        cc_cols = {r[1] for r in cur.execute("PRAGMA table_info(candidate_cache)").fetchall()}
        now_iso = datetime.now(timezone.utc).isoformat()

        for item in promoted_leads:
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

        if cc_cols:
            for item in unmapped_candidates:
                cc_map = {
                    "asin": item["asin"],
                    "title": item["title"],
                    "brand": item["brand"],
                    "upc": item["upc"],
                    "mpn": item["mpn"],
                    "sales_rank": item["sales_rank"],
                    "drops_90": item["drops_90"],
                    "monthly_sold": item["monthly_velocity"],
                    "avg90_bb": item["avg90_bb"],
                    "current_bb": item["buy_box_price"],
                    "referral_pct": 0.12,
                    "fba_fee": item["fba_fee"],
                    "status": "UNMAPPED_CANDIDATE",
                    "num_sellers": item["total_sellers"],
                    "amazon_pack_qty": item["pack_count"],
                    "wholesale_cost": item["wholesale_cost"],
                    "matched_vendor": "",
                    "last_evaluated": now_iso,
                }
                use_cc = [c for c in cc_cols if c in cc_map]
                cur.execute(
                    f"INSERT OR REPLACE INTO candidate_cache ({','.join(use_cc)}) VALUES ({','.join('?' for _ in use_cc)})",
                    [cc_map[c] for c in use_cc],
                )

        conn.commit()
        conn.close()

    to_push = [item for item in promoted_leads if item["status"] != "QUARANTINED_PACK_CHECK"]
    if to_push:
        post_leads_safe(to_push)
    logger.info(
        "Saved %d JB Tools leads (%d pushed, %d quarantined).",
        len(promoted_leads), len(to_push), len(promoted_leads) - len(to_push),
    )
    return len(promoted_leads)


def run_jb_tools_ingestion(
    max_items: int = 0,
    skip_pipeline: bool = False,
    run_pipeline: bool = False,
) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another JBToolsScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        logger.info("Starting full-catalog hybrid JB Tools & Keepa sourcing ingestion (v3.8)...")
        blocked = load_blocked_brands()

        proxies = get_requests_proxies()
        ss_records: List[Dict[str, Any]] = []
        if not proxies and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
            logger.info(
                "Skipping JB Tools HTTP/SearchSpring storefront crawl: RESIDENTIAL_PROXY is not set "
                "(Cloudflare blocks Railway IP with HTTP 403). Proceeding straight to Keepa discovery."
            )
        else:
            session, discovered_site_id = create_jb_session(proxies=proxies)
            ss_records = fetch_jb_searchspring_catalog(
                session=session,
                discovered_site_id=discovered_site_id,
                blocked=blocked,
                max_items=max_items,
            )

        has_any_upc = False
        catalog_lookup: Dict[str, float] = {}
        sanitized_existing = 0
        if NORM_PQ.exists():
            try:
                old_pq = pd.read_parquet(NORM_PQ)
                new_mpns: List[str] = []
                for _, row in old_pq.iterrows():
                    raw_m = str(row.get("clean_mpn") or row.get("mpn_clean") or row.get("mpn") or "")
                    title_str = str(row.get("title") or "")
                    cleaned_m = re.sub(r"[^A-Z0-9]", "", clean_mpn(raw_m, title=title_str))
                    if cleaned_m != raw_m.strip().upper():
                        sanitized_existing += 1
                    new_mpns.append(cleaned_m)

                    u = normalize_upc(row.get("upc") or row.get("upc_gtin14"))
                    c = float(row.get("unit_cost") or row.get("wholesale_cost") or 0)
                    if c > 0.25:
                        if u:
                            catalog_lookup[u] = c
                            has_any_upc = True
                        if cleaned_m:
                            catalog_lookup[cleaned_m] = c

                if sanitized_existing > 0:
                    old_pq["mpn_clean"] = new_mpns
                    old_pq["clean_mpn"] = new_mpns
                    old_pq.to_parquet(NORM_PQ, index=False)
                    old_pq.to_csv(NORM_CSV, index=False)
                    logger.info(
                        "Sanitized %d JB Tools MPNs in existing Parquet/CSV (stripped JB[A-Z]{3} / extracted title MPN).",
                        sanitized_existing,
                    )
            except Exception as exc:
                logger.warning(f"Could not sanitize existing JB Tools Parquet: {exc}")

        for r in ss_records:
            if r.get("upc"):
                catalog_lookup[r["upc"]] = float(r["unit_cost"])
                has_any_upc = True
            m_clean = re.sub(r"[^A-Z0-9]", "", clean_mpn(r.get("mpn") or "", title=str(r.get("title") or "")))
            if m_clean:
                catalog_lookup[m_clean] = float(r["unit_cost"])

        if ss_records:
            df_new = pd.DataFrame(ss_records)
            dfs = [df_new]
            if NORM_PQ.exists():
                try:
                    old_df = pd.read_parquet(NORM_PQ)
                    if "brand" in old_df.columns and "mpn_clean" in old_df.columns:
                        dfs.append(old_df)
                except Exception:
                    pass
            df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["brand", "mpn_clean"], keep="first")
            df.to_csv(OUT_CSV, index=False)
            shutil.copy2(OUT_CSV, INDEXED_CSV)
            df.to_csv(NORM_CSV, index=False)
            try:
                df.to_parquet(NORM_PQ, index=False)
            except Exception:
                pass
            enq = enqueue_to_sqlite(df.to_dict(orient="records"))
            logger.info(
                f"Exported {len(df):,} JB Tools SKUs -> {OUT_CSV}, {INDEXED_CSV}, & {NORM_PQ} "
                f"(enqueued {enq:,} into queue | has_upcs={has_any_upc})."
            )

        keepa_leads = 0
        if not skip_pipeline:
            keepa_leads = run_jb_keepa_finder(blocked, catalog_lookup=catalog_lookup, per_page=100, pages=3)

        if run_pipeline and not skip_pipeline and (len(ss_records) > 0 or sanitized_existing > 0 or keepa_leads > 0):
            pipeline_cmds: List[List[str]] = []
            if has_any_upc:
                pipeline_cmds.append([
                    sys.executable,
                    str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                    "--vendors", VENDOR_NAME,
                    "--max-rows", "9500",
                ])
            pipeline_cmds.extend([
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
            ])
            for cmd in pipeline_cmds:
                if Path(cmd[1]).exists():
                    subprocess.run(cmd, check=False)

        return len(ss_records) + sanitized_existing + keepa_leads
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="JB Tools Full-Catalog Storefront + Keepa Sourcing Engine v3.8")
    parser.add_argument("--max-items", "--max-urls", dest="max_items", type=int, default=0, help="Max catalog items to fetch (0 = all)")
    parser.add_argument("--workers", type=int, default=8, help="Compatibility flag")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip Keepa/matcher/sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    parser.add_argument("--run-upc-hunter", action="store_true", help="Chain multipack_reverse_upc_hunter.py --vendors 'JB Tools'")
    args = parser.parse_args()
    count = run_jb_tools_ingestion(
        max_items=args.max_items,
        skip_pipeline=args.skip_pipeline,
        run_pipeline=args.run_pipeline,
    )
    if args.run_upc_hunter and args.run_pipeline and count > 0 and not args.skip_pipeline:
        hunter_script = ROOT_DIR / "tools" / "multipack_reverse_upc_hunter.py"
        if hunter_script.exists():
            subprocess.run([sys.executable, str(hunter_script), "--vendors", "JB Tools"], check=False)
    sys.exit(0)
