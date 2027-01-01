#!/usr/bin/env python3
"""
tools/scrape_motion_industries.py (v3.9 — Real MFR # Extraction + Full Brand Name + Existing Parquet Repair)
-------------------------------------------------------------------------------------------------------------
Upgrades in v3.9:
- Extracts real manufacturer part numbers (`MFR # ...` / `Mfr Part # ...`) into `mpn`, `mpn_clean`,
  and `clean_mpn` instead of falling back to Motion's internal `Mi Item #`.
- Preserves full brand names (fixes truncation like `"NATIONAL SAFETY APPAREL"` -> `"NATIONAL"`).
- Adds a retroactive repair pass inside `save_catalog()` (and a `--repair-existing` mode) so existing
  rows in `motion_industries_normalized.parquet` get upgraded immediately even without `RESIDENTIAL_PROXY`.
- Checks additional UPC/GTIN keys (`upcCode`, `gtin14`, `ean`, `manufacturerUpc`) in JSON payloads.
- Preserves v3.8 safe upsert, word-boundary blocklist, `--run-pipeline` gating, and proxy handling.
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

VENDOR_NAME = "MOTION INDUSTRIES"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MotionScraper: %(message)s",
)
logger = logging.getLogger("MotionScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.motion.com"
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = DATA_DIR / "motion_industries_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_motion_industries.lock")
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

SEARCH_TERMS = [
    "timken bearing",
    "skf bearing",
    "nsk bearing",
    "ntn bearing",
    "fag bearing",
    "gates v-belt",
    "gates hose",
    "parker hydraulic fitting",
    "parker o-ring",
    "baldor motor",
    "dodge bearing",
    "lovejoy coupling",
    "martin sprocket",
    "loctite adhesive",
    "loctite threadlocker",
    "crc cleaner",
    "wd-40",
    "3m abrasive",
    "3m tape",
    "bussmann fuse",
    "square d relay",
    "smc pneumatic",
    "festo valve",
    "rexnord chain",
]

MOTION_MRO_BRANDS = [
    "Timken",
    "SKF",
    "NSK",
    "NTN",
    "FAG",
    "INA",
    "Gates",
    "Baldor",
    "Dodge",
    "Martin Sprocket",
    "Lovejoy",
    "Browning",
    "Rexnord",
    "SMC",
    "Festo",
    "Parker",
    "3M",
    "Loctite",
    "CRC",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific MOTION_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("MOTION_USER", "MOTION_EMAIL")
    pwd = first("MOTION_PASS", "MOTION_PASSWORD")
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


def extract_mfr_from_text(text: str) -> str:
    """Extracts real manufacturer part number from strings like 'MFR # DF2-762SNG-RG'."""
    m = re.search(r"(?:MFR\s*#|Mfr\s*Part\s*#|Part\s*#|MPN)\s*:?\s*([A-Za-z0-9][A-Za-z0-9\-/\.]{2,30})", str(text or ""), re.I)
    if not m:
        return ""
    val = m.group(1).strip().rstrip(".,;:").upper()
    if val in ("IN", "STOCK", "FACTORY", "ORDER", "NA", "NONE"):
        return ""
    return val


def extract_full_brand(title: str, mfr: str = "") -> str:
    """Extracts the full brand name before the MFR # in Motion titles instead of truncating to 1 word."""
    t = clean_title(title)
    if not t:
        return ""
    if mfr:
        idx = t.upper().find(mfr.upper())
        if idx > 2:
            prefix = t[:idx].strip(" -:,")
            if 2 <= len(prefix) <= 45:
                return prefix.upper()
    # Fallback: take leading ALL-CAPS words if present
    m = re.match(r"^([A-Z0-9&\-]+(?:\s+[A-Z0-9&\-]+){0,3})\b", t)
    if m:
        return m.group(1).strip().upper()
    return t.split()[0].upper()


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


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for base in (DATA_DIR, ROOT_DIR / "data"):
        for fname in ("ip_blocklist.json", "ip_blacklist.json"):
            p = base / fname
            if not p.exists():
                continue
            try:
                raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
                if isinstance(raw, list):
                    blocked.update(str(b).strip().upper() for b in raw if isinstance(b, str) and b.strip())
                elif isinstance(raw, dict):
                    for k in ("permanent_blocks", "brands"):
                        blocked.update(
                            str(b).strip().upper()
                            for b in raw.get(k, [])
                            if isinstance(b, str) and b.strip()
                        )
            except Exception:
                continue
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    """v3.8: Exact brand or word-boundary regex match on normalized brand only."""
    b_up = (brand or "").strip().upper()
    if not b_up or b_up in ("MOTION", VENDOR_NAME, "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(
        b and len(b) >= 4 and (b == b_up or re.search(rf"\b{re.escape(b)}\b", b_up))
        for b in blocked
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
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        return float(text) if float(text) > 0 else 0.0
    if isinstance(text, dict):
        for k in ("customerPrice", "netPrice", "unitPrice", "listPrice", "price", "value", "amount"):
            if text.get(k) is not None:
                v = parse_price(text[k])
                if v > 0:
                    return v
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
    if not m:
        return 0.0
    try:
        return float(m.group(1).replace(",", ""))
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:pkg\s*qty|pack\s*of|box\s*of|case\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 1000:
            return val
    return 1


def extract_records_from_json_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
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

        sku_raw = (
            node.get("itemNumber")
            or node.get("miItemNumber")
            or node.get("sku")
            or node.get("productId")
        )
        title_raw = (
            node.get("description")
            or node.get("shortDescription")
            or node.get("productDescription")
            or node.get("title")
            or node.get("name")
        )
        mpn_raw = (
            node.get("mfrPartNumber")
            or node.get("manufacturerPartNumber")
            or node.get("partNumber")
            or node.get("mpn")
            or extract_mfr_from_text(str(title_raw or ""))
            or sku_raw
        )
        price_raw = (
            node.get("customerPrice")
            or node.get("netPrice")
            or node.get("unitPrice")
            or node.get("listPrice")
            or node.get("pricing")
            or node.get("price")
        )

        if sku_raw and title_raw and price_raw is not None:
            sku = str(sku_raw).strip().upper()
            mpn = str(mpn_raw or sku).strip().upper()
            title = clean_title(title_raw)
            brand = str(
                node.get("manufacturerName")
                or node.get("brandName")
                or node.get("manufacturer")
                or node.get("brand")
                or extract_full_brand(title, mpn)
            ).strip().upper()
            price = parse_price(price_raw)

            if len(sku) >= 3 and len(title) >= 5 and 0.50 <= price <= 1500.0 and not is_blocked(brand, title, blocked):
                upc = normalize_upc(
                    node.get("upc")
                    or node.get("upcCode")
                    or node.get("gtin")
                    or node.get("gtin14")
                    or node.get("ean")
                    or node.get("manufacturerUpc")
                    or ""
                )
                pkg_raw = node.get("packageQuantity") or node.get("pkgQty") or node.get("uomQty")
                try:
                    case_qty = int(float(pkg_raw)) if pkg_raw else parse_pack_qty(title)
                except (TypeError, ValueError):
                    case_qty = parse_pack_qty(title)
                case_qty = max(1, case_qty)
                unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
                mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn)

                pdp_slug = str(node.get("seoUrl") or node.get("url") or f"/products/sku/{sku}").strip()
                direct_url = pdp_slug if pdp_slug.startswith("http") else urljoin(BASE_URL, pdp_slug)

                found.append({
                    "vendor": VENDOR_NAME,
                    "brand": brand,
                    "sku": sku,
                    "mpn": mpn,
                    "mpn_clean": mpn_alnum,
                    "clean_mpn": mpn_alnum,
                    "upc": upc,
                    "upc_gtin14": upc.zfill(14) if upc else "",
                    "gtin14": upc.zfill(14) if upc else "",
                    "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
                    "title": title[:180],
                    "unit_cost": unit_cost,
                    "wholesale_cost": unit_cost,
                    "pack_price": round(price, 4),
                    "pack_qty": case_qty,
                    "case_qty": case_qty,
                    "in_stock": "YES",
                    "direct_url": direct_url,
                })

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return found


def harvest_rendered_cards(html_doc: str, blocked: Set[str]) -> Tuple[List[Dict[str, Any]], List[str]]:
    soup = BeautifulSoup(html_doc, "html.parser")
    cards_found: List[Dict[str, Any]] = []
    pdp_urls: List[str] = []

    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if "motion.com/products/" in href.lower() and "/search" not in href.lower() and href not in pdp_urls:
            pdp_urls.append(href)

    for card in soup.select("[class*='product'], [class*='search'], [data-testid*='product'], article, li"):
        link = card.find("a", href=True)
        if not link:
            continue
        href = urljoin(BASE_URL, link["href"].split("?")[0].split("#")[0])
        if "motion.com/products/" not in href.lower() or "/search" in href.lower():
            continue
        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        price = parse_price(card_text)
        if price <= 0 or len(card_text) < 12 or len(card_text) > 700:
            continue

        title_el = card.find(["h2", "h3", "h4"]) or link
        title = clean_title(title_el.get_text(" ", strip=True))
        if len(title) < 5:
            continue

        sku = href.rstrip("/").split("/")[-1].upper()
        mpn = extract_mfr_from_text(card_text) or extract_mfr_from_text(title) or sku
        mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn)

        brand_m = re.search(r"(?:Manufacturer|Brand)\s*:?\s*([A-Za-z0-9&\-\s]{2,40})", card_text, re.I)
        brand = brand_m.group(1).strip().upper() if brand_m else extract_full_brand(title, mpn)
        if is_blocked(brand, title, blocked):
            continue

        case_qty = parse_pack_qty(title + " " + card_text)
        unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)

        cards_found.append({
            "vendor": VENDOR_NAME,
            "brand": brand,
            "sku": sku,
            "mpn": mpn,
            "mpn_clean": mpn_alnum,
            "clean_mpn": mpn_alnum,
            "upc": "",
            "upc_gtin14": "",
            "gtin14": "",
            "order_method": "ORDER_BY_MPN",
            "title": title[:180],
            "unit_cost": unit_cost,
            "wholesale_cost": unit_cost,
            "pack_price": round(price, 4),
            "pack_qty": case_qty,
            "case_qty": case_qty,
            "in_stock": "YES",
            "direct_url": href,
        })

    return cards_found, pdp_urls


def repair_existing_dataframe(df: pd.DataFrame) -> Tuple[pd.DataFrame, int, int]:
    """Upgrades existing Motion rows by pulling real MFR # and full brand name out of title."""
    if df is None or df.empty or "title" not in df.columns:
        return df, 0, 0
    df = df.copy()
    mpns_fixed = 0
    brands_fixed = 0
    for idx, row in df.iterrows():
        title = str(row.get("title") or "")
        cur_mpn = str(row.get("mpn") or "").strip().upper()
        cur_sku = str(row.get("sku") or "").strip().upper()
        real_mfr = extract_mfr_from_text(title)
        if real_mfr and (cur_mpn == cur_sku or not cur_mpn or cur_mpn.isdigit()):
            df.at[idx, "mpn"] = real_mfr
            alnum = re.sub(r"[^A-Z0-9]", "", real_mfr)
            df.at[idx, "mpn_clean"] = alnum
            df.at[idx, "clean_mpn"] = alnum
            mpns_fixed += 1
            cur_mpn = real_mfr
        full_brand = extract_full_brand(title, cur_mpn)
        cur_brand = str(row.get("brand") or "").strip().upper()
        if full_brand and len(full_brand) > len(cur_brand) and full_brand.startswith(cur_brand):
            df.at[idx, "brand"] = full_brand
            brands_fixed += 1
    return df, mpns_fixed, brands_fixed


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
        logger.info("Backfilled %d missing raw_upc values into existing Motion Industries queue rows.", backfilled_upcs)
    return inserted


def save_catalog(rows: List[Dict[str, Any]], repair_existing: bool = True) -> int:
    pq_path = INDEXED_DIR / "motion_industries_normalized.parquet"
    existing_dfs: List[pd.DataFrame] = []
    if rows:
        existing_dfs.append(pd.DataFrame(rows))
    if pq_path.exists():
        try:
            old_df = pd.read_parquet(pq_path)
            if "mpn_clean" in old_df.columns and "title" in old_df.columns:
                existing_dfs.append(old_df)
        except Exception:
            pass

    if not existing_dfs:
        logger.warning("No Motion Industries rows available to save.")
        return 0

    df = pd.concat(existing_dfs, ignore_index=True)
    if repair_existing:
        df, mpns_fixed, brands_fixed = repair_existing_dataframe(df)
        if mpns_fixed or brands_fixed:
            logger.info("Repaired existing Motion Industries rows: %d real MFR # extracted, %d full brands restored.", mpns_fixed, brands_fixed)

    df = df.drop_duplicates(subset=["mpn_clean", "title"], keep="first")
    for p in (
        INCOMING_DIR / "Motion_Industries_Catalog.csv",
        INDEXED_DIR / "Motion_Industries_Catalog.csv",
        INDEXED_DIR / "motion_industries_normalized.csv",
    ):
        df.to_csv(p, index=False)
    try:
        df.to_parquet(pq_path, index=False)
    except Exception:
        pass
    enq = enqueue_to_sqlite(df.to_dict("records"))
    logger.info("Saved %d normalized Motion Industries SKUs to incoming/ and indexed/ (enqueued %d new into SQLite queue).", len(df), enq)
    return len(df)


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


def run_motion_keepa_finder(blocked: Set[str], catalog_lookup: Dict[str, float], pages: int = 3) -> int:
    if not KEEPA_API_KEY:
        return 0
    clean_brands = [b for b in MOTION_MRO_BRANDS if not is_blocked(b, b, blocked)]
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
            logger.info("[MOTION-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("Motion Industries Keepa Finder error: %s", e)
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
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.48, 2)
            cogs_ratio = landed_cogs / bb if bb > 0 else 0.0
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
            mi_url = f"{BASE_URL}/products/search;q={quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"

            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "QUARANTINED_PACK_CHECK"
                conf_tier = "[QUARANTINED — SUB-15% COGS]"
            else:
                lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
                conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA MRO DISCOVERY]"

            cost_label = (
                f"Verified Motion Industries Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify Motion Quote)"
            )
            qualified.append({
                "asin": asin,
                "title": title,
                "brand": brand.upper(),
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
                "direct_url": mi_url,
                "notes": f"{order_tag} {cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {mi_url}",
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
    logger.info("Saved %d Motion Industries MRO leads (%d pushed, %d quarantined).", len(qualified), len(to_push), len(qualified) - len(to_push))
    return len(qualified)


def main() -> None:
    parser = argparse.ArgumentParser(description="Motion Industries Full B2B Scraper + Keepa MRO Discovery (v3.9)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=6)
    parser.add_argument("--keepa-pages", type=int, default=3)
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and Google Sheets sync")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/repair/enqueue (skip Keepa/matcher/sheet sync)")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another MotionScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        dist_user, dist_pass = get_distributor_credentials()
        records_by_key: Dict[str, Dict[str, Any]] = {}

        def _add_records(items: List[Dict[str, Any]]) -> int:
            added = 0
            for rec in items:
                if len(records_by_key) >= args.max_items:
                    break
                k = f"{rec['sku']}::{rec['title'][:60]}"
                if k not in records_by_key:
                    records_by_key[k] = rec
                    added += 1
            return added

        proxy_cfg = get_playwright_proxy()
        if not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
            logger.info(
                "Skipping Motion Industries Playwright portal crawl: RESIDENTIAL_PROXY is not set "
                "(Cloudflare blocks Railway IP with HTTP 403). Repairing existing parquet + proceeding to Keepa MRO discovery."
            )
        else:
            try:
                from playwright.sync_api import sync_playwright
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
                        logger.info("Routing Motion Industries Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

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
                            if any(k in resp.url.lower() for k in ("trpc", "product", "search", "catalog", "sku", "price", "graphql", "query")):
                                added = _add_records(extract_records_from_json_payload(resp.json(), blocked))
                                if added > 0:
                                    logger.info("Intercepted +%d SKUs from Motion JSON | total=%d", added, len(records_by_key))
                        except Exception:
                            pass

                    page.on("response", _on_response)

                    if dist_user and dist_pass:
                        try:
                            logger.info("Authenticating to Motion Industries portal as %s...", dist_user)
                            page.goto(f"{BASE_URL}/login", timeout=30000, wait_until="domcontentloaded")
                            page.wait_for_timeout(1500)
                            user_el = page.locator("input[type='text'], input[type='email'], input[name*='user' i], input[name*='email' i]").first
                            pass_el = page.locator("input[type='password']").first
                            if user_el.count() > 0 and pass_el.count() > 0:
                                user_el.fill(dist_user)
                                pass_el.fill(dist_pass)
                                pass_el.press("Enter")
                                page.wait_for_timeout(3000)
                                logger.info("Motion Industries login submitted; current URL: %s", page.url)
                        except Exception as login_err:
                            logger.warning("Motion Industries login notice: %s", login_err)

                    for term in SEARCH_TERMS:
                        if len(records_by_key) >= args.max_items:
                            break
                        for pg in range(1, args.max_pages + 1):
                            if len(records_by_key) >= args.max_items:
                                break
                            search_url = f"{BASE_URL}/products/search;q={quote_plus(term)};page={pg}"
                            try:
                                resp = page.goto(search_url, timeout=25000, wait_until="domcontentloaded")
                                page.wait_for_timeout(2200)
                                cards, _ = harvest_rendered_cards(page.content(), blocked)
                                added = _add_records(cards)

                                if added == 0 and pg == 1:
                                    search_box = page.locator(
                                        "input[type='search']:visible, input[placeholder*='Search' i]:visible, input[aria-label*='Search' i]:visible"
                                    ).first
                                    if search_box.count() > 0:
                                        search_box.click(timeout=5000)
                                        search_box.fill(term, timeout=5000)
                                        page.keyboard.press("Enter")
                                        page.wait_for_timeout(2500)
                                        cards, _ = harvest_rendered_cards(page.content(), blocked)
                                        added = _add_records(cards)

                                if (not resp or resp.status >= 400) or (added == 0 and pg > 1):
                                    break
                            except Exception as nav_err:
                                logger.warning("Navigation error on %s page %d: %s", search_url, pg, nav_err)
                                break

                    browser.close()
            except Exception as exc:
                logger.warning("Playwright notice: %s", exc)

        rows = list(records_by_key.values())[: args.max_items]
        save_catalog(rows, repair_existing=True)
        has_any_upc = any(bool(r.get("upc")) for r in rows)

        catalog_lookup: Dict[str, float] = {}
        pq_path = INDEXED_DIR / "motion_industries_normalized.parquet"
        if pq_path.exists():
            try:
                df_ex = pd.read_parquet(pq_path)
                for _, r in df_ex.iterrows():
                    c = float(r.get("unit_cost") or 0.0)
                    if c > 0.25:
                        u = normalize_upc(r.get("upc"))
                        mpn_c = re.sub(r"[^A-Z0-9]", "", str(r.get("clean_mpn") or r.get("mpn") or "").upper())
                        if u:
                            catalog_lookup[u] = c
                            has_any_upc = True
                        if mpn_c:
                            catalog_lookup[mpn_c] = c
            except Exception:
                pass
        for r in rows:
            if r.get("upc"):
                catalog_lookup[r["upc"]] = float(r["unit_cost"])
                has_any_upc = True
            if r.get("clean_mpn"):
                catalog_lookup[r["clean_mpn"]] = float(r["unit_cost"])

        keepa_leads = 0
        if not args.skip_pipeline:
            keepa_leads = run_motion_keepa_finder(blocked, catalog_lookup, pages=args.keepa_pages)
        logger.info("Motion Industries v3.9 complete: portal_skus=%d, has_upcs=%s, keepa_leads=%d", len(rows), has_any_upc, keepa_leads)

        if args.run_pipeline and not args.skip_pipeline and (len(rows) > 0 or keepa_leads > 0):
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
