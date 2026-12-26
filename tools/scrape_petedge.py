#!/usr/bin/env python3
"""
tools/scrape_petedge.py (v4.1 — Harmonized REJECTED_PACK_AMBIGUOUS + Auto-Exports petedge_normalized.parquet)
----------------------------------------------------------------------------------------------------------
- Uses universal `DISTRIBUTOR_USER` and `DISTRIBUTOR_PASS` environment variables (with optional
  `PETEDGE_USER` / `PETEDGE_PASS` fallback) for authenticated B2B portal login.
- Routes `requests.Session` and Playwright through `RESIDENTIAL_PROXY` if set (runs directly
  from Railway when unset).
- Always merges & exports Keepa Pet Discovery leads into `indexed/petedge_normalized.parquet/.csv`
  (and `PetEdge_Catalog.csv`) so PetEdge grows beyond its 5-row seed file even if the storefront is blocked.
- Loads existing `petedge_normalized.parquet` into `catalog_lookup` on startup.
- Integrates `yield_if_catalog_priority` before Keepa API calls.
- Harmonized with v3.9 matcher & v20.86 sheet pusher:
  - UPC is a BONUS (`[HAS UPC]`), NOT a requirement for PetEdge — rows pass via MPN/SKU (`[ORDER BY MPN]`).
  - Hard `COGS / Buy Box >= 15%` guard routes sub-15% anomalies to `REJECTED_PACK_AMBIGUOUS`.
- Ingest Hygiene: `clean_title()` (`html.unescape()` + shipping-warning strip) and 13->12 EAN->UPC normalization.
- Enqueues all harvested PetEdge SKUs directly into SQLite `catalog_ingest_queue` (with `raw_upc` backfill).
- Automatically chains `spapi_upc_matcher.py` ONLY when UPCs exist, then
  `auto_cross_catalog_matcher_daemon.py` and `push_full_backlog_to_sheet.py`.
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

try:
    from tools.keepa_priority import yield_if_catalog_priority
except Exception:
    def yield_if_catalog_priority(_logger=None):
        return None

VENDOR_NAME = "PETEDGE"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] PetEdgeScraper: %(message)s",
)
logger = logging.getLogger("PetEdgeScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

NORM_PQ = INDEXED_DIR / "petedge_normalized.parquet"
BASE_URL = "https://www.petedge.com"
DISTRIBUTOR_USER = (os.getenv("DISTRIBUTOR_USER") or os.getenv("PETEDGE_USER") or "").strip()
DISTRIBUTOR_PASS = (os.getenv("DISTRIBUTOR_PASS") or os.getenv("PETEDGE_PASS") or "").strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = DATA_DIR / "petedge_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_petedge.lock")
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

COLLECTION_HANDLES = [
    "all",
    "grooming",
    "shampoos-conditioners",
    "clippers-blades-shears",
    "brushes-combs-deshedding",
    "ear-eye-dental-care",
    "boarding-kennel",
    "crates-cages-kennels",
    "supplies",
    "collars-leashes-harnesses",
    "bowls-feeders-waterers",
    "waste-cleanup-odor-control",
    "toys",
    "treats-chews",
    "health-wellness",
    "apparel",
]

CATEGORY_URLS = [
    f"{BASE_URL}/collections/all",
    f"{BASE_URL}/collections/shampoos-conditioners",
    f"{BASE_URL}/collections/clippers-blades-shears",
    f"{BASE_URL}/collections/brushes-combs-deshedding",
    f"{BASE_URL}/collections/ear-eye-dental-care",
    f"{BASE_URL}/collections/crates-cages-kennels",
    f"{BASE_URL}/collections/collars-leashes-harnesses",
    f"{BASE_URL}/collections/bowls-feeders-waterers",
    f"{BASE_URL}/collections/waste-cleanup-odor-control",
    f"{BASE_URL}/grooming/shampoos-conditioners",
    f"{BASE_URL}/grooming/clippers-blades-shears",
    f"{BASE_URL}/grooming/brushes-combs-deshedding",
]

SEARCH_TERMS = [
    "earthbath",
    "tropiclean",
    "safari",
    "coastal pet",
    "andis",
    "oster",
    "wahl",
    "proselect",
    "zanies",
    "kong",
    "furminator",
    "bio-groom",
    "espree",
]

PETEDGE_BRANDS = [
    "Andis",
    "Oster",
    "Wahl",
    "Chris Christensen",
    "Bio-Groom",
    "TropiClean",
    "Espree",
    "Earthbath",
    "KONG",
    "Nylabone",
    "Outward Hound",
    "Chuckit!",
    "MidWest Homes for Pets",
    "PetSafe",
    "Furminator",
    "Coastal Pet",
    "Safari",
    "ProSelect",
    "Top Performance",
    "Zanies",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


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
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if not b_up or b_up in (VENDOR_NAME, "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(b and len(b) >= 4 and (b == b_up or b in t_up) for b in blocked)


def normalize_upc(val: Any) -> str:
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        val = float(text)
        return val / 100.0 if val >= 5000 and float(int(val)) == val else val
    if isinstance(text, dict):
        for k in ("price", "wholesale_price", "final_price", "amount", "value"):
            if text.get(k) is not None:
                v = parse_price(text[k])
                if v > 0:
                    return v
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
    try:
        return float(m.group(1).replace(",", "")) if m else 0.0
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:case\s*of|pack\s*of|box\s*of|pkg\s*qty|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 500:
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
    brand_clean = str(brand or (title_clean.split()[0] if title_clean else "")).strip()
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= price <= 1500.0):
        return None
    case_qty = parse_pack_qty(title_clean)
    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku_clean)
    upc_norm = normalize_upc(upc)
    return {
        "vendor": VENDOR_NAME,
        "brand": brand_clean,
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


def extract_records_from_json_payload(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []

    def _walk(node: Any, depth: int = 0) -> None:
        if depth > 7:
            return
        if isinstance(node, list):
            for item in node:
                _walk(item, depth + 1)
            return
        if not isinstance(node, dict):
            return

        if "title" in node and isinstance(node.get("variants"), list) and node["variants"]:
            brand = str(node.get("vendor") or node.get("brand") or "").strip()
            base_title = clean_title(node.get("title") or "")
            handle = str(node.get("handle") or "").strip()
            if base_title and not is_blocked(brand, base_title, blocked):
                for var in node["variants"]:
                    if not isinstance(var, dict):
                        continue
                    v_title = clean_title(var.get("title") or "")
                    title = base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                    price = parse_price(var.get("price") or 0)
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
                        found.append(rec)
            return

        sku_raw = node.get("sku") or node.get("itemNumber") or node.get("mpn") or node.get("objectID")
        title_raw = node.get("name") or node.get("title") or node.get("productName")
        price_raw = node.get("price") or node.get("final_price") or node.get("wholesale_price") or node.get("price_range")
        if sku_raw and title_raw and price_raw is not None:
            title = clean_title(title_raw)
            brand = str(node.get("brand") or node.get("manufacturer") or node.get("vendor") or (title.split()[0] if title else "")).strip()
            price = parse_price(price_raw)
            if not is_blocked(brand, title, blocked):
                raw_url = str(node.get("url") or node.get("url_key") or "").strip()
                direct_url = raw_url if raw_url.startswith("http") else urljoin(BASE_URL, raw_url if raw_url.startswith("/") else f"/{raw_url}")
                rec = build_sku_record(
                    brand=brand,
                    sku=str(sku_raw),
                    title=title,
                    price=price,
                    upc=str(node.get("upc") or node.get("barcode") or node.get("gtin") or ""),
                    direct_url=direct_url or BASE_URL,
                )
                if rec:
                    found.append(rec)

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return found


def extract_listing_cards(html_doc: str, blocked: Set[str]) -> Tuple[List[Dict[str, Any]], List[str]]:
    soup = BeautifulSoup(html_doc, "html.parser")
    rows: List[Dict[str, Any]] = []
    pdp_urls: List[str] = []

    for script in soup.find_all("script", type="application/ld+json"):
        try:
            ld = json.loads(script.string or "")
            nodes = ld if isinstance(ld, list) else ld.get("@graph", [ld])
            for n in nodes:
                if isinstance(n, dict) and "product" in str(n.get("@type", "")).lower():
                    offers = n.get("offers") or {}
                    if isinstance(offers, list) and offers:
                        offers = offers[0]
                    price = parse_price(offers.get("price") if isinstance(offers, dict) else 0)
                    title = clean_title(n.get("name") or "")
                    b_obj = n.get("brand")
                    brand = b_obj.get("name", "") if isinstance(b_obj, dict) else str(b_obj or (title.split()[0] if title else ""))
                    sku = str(n.get("sku") or n.get("mpn") or "").strip()
                    if title and sku and price > 0 and not is_blocked(brand, title, blocked):
                        rec = build_sku_record(
                            brand=brand,
                            sku=sku,
                            title=title,
                            price=price,
                            upc=str(n.get("gtin14") or n.get("gtin13") or n.get("gtin12") or n.get("gtin") or ""),
                            direct_url=urljoin(BASE_URL, str(n.get("url") or "")),
                        )
                        if rec:
                            rows.append(rec)
        except Exception:
            continue

    for card in soup.select(".product-card, .grid-product, .product-item, [data-product-id], .card-wrapper"):
        try:
            t_el = card.select_one(".product-card__title, .grid-product__title, .card__heading, h2, h3, a[href*='/products/']")
            p_el = card.select_one(".price-item--regular, .price__regular, .money, .price, [data-product-price]")
            if not t_el or not p_el:
                continue
            title = clean_title(t_el.get_text(" ", strip=True))
            price = parse_price(p_el.get_text(" ", strip=True))
            href = ""
            a_tag = card.select_one("a[href*='/products/']") or card.select_one("a[href]")
            if a_tag and a_tag.get("href"):
                href = urljoin(BASE_URL, a_tag["href"].split("?")[0])
            sku_attr = card.get("data-sku") or card.get("data-product-id") or (href.rstrip("/").split("/")[-1] if href else "")
            brand = title.split()[0] if title else ""
            if not is_blocked(brand, title, blocked):
                rec = build_sku_record(brand=brand, sku=str(sku_attr), title=title, price=price, direct_url=href)
                if rec:
                    rows.append(rec)
        except Exception:
            continue

    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if BASE_URL in href and any(seg in href.lower() for seg in ("/products/", "/product/", ".html")) and href not in pdp_urls:
            if not any(skip in href.lower() for skip in ("/customer/", "/checkout/", "/catalogsearch/")):
                pdp_urls.append(href)

    return rows, pdp_urls


def fetch_shopify_catalog_endpoints(
    session: requests.Session,
    blocked: Set[str],
    max_items: int,
    max_pages_per_collection: int = 25,
) -> List[Dict[str, Any]]:
    """Crawls paginated Shopify /products.json and /collections/<handle>/products.json endpoints."""
    found: Dict[str, Dict[str, Any]] = {}
    endpoints = [f"{BASE_URL}/products.json"] + [
        f"{BASE_URL}/collections/{h}/products.json" for h in COLLECTION_HANDLES
    ]

    for ep in endpoints:
        if len(found) >= max_items:
            break
        for page_num in range(1, max_pages_per_collection + 1):
            if len(found) >= max_items:
                break
            try:
                resp = session.get(
                    ep,
                    params={"limit": 250, "page": page_num},
                    timeout=25,
                )
                if resp.status_code != 200:
                    if page_num == 1:
                        logger.warning("Shopify JSON %s returned HTTP %s", ep.replace(BASE_URL, ""), resp.status_code)
                    break
                data = resp.json()
                products = data.get("products") or []
                if not products:
                    break
                extracted = extract_records_from_json_payload(data, blocked)
                for rec in extracted:
                    key = f"{rec['sku']}::{rec['title'][:55]}"
                    if key not in found:
                        found[key] = rec
                logger.info(
                    "Shopify JSON %s (page %d): +%d variants | total_unique=%d",
                    ep.replace(BASE_URL, ""),
                    page_num,
                    len(extracted),
                    len(found),
                )
                if len(products) < 250:
                    break
                time.sleep(0.6)
            except Exception as exc:
                logger.warning("Shopify JSON %s error on page %d: %s", ep.replace(BASE_URL, ""), page_num, exc)
                break

    return list(found.values())[:max_items]


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    """Enqueues harvested PetEdge SKUs into SQLite `catalog_ingest_queue` and backfills missing raw_upc."""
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
        logger.info("Backfilled %d missing raw_upc values into existing PetEdge queue rows.", backfilled_upcs)
    return inserted


def save_catalog(rows: List[Dict[str, Any]]) -> Tuple[int, bool]:
    """Merges new PetEdge records with existing `petedge_normalized.parquet` and saves all canonical files."""
    if not rows:
        logger.warning("No new PetEdge rows to save; keeping existing catalog files intact.")
        return 0, False

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    if NORM_PQ.exists():
        try:
            dfs.append(pd.read_parquet(NORM_PQ))
        except Exception:
            pass
    df = pd.concat(dfs, ignore_index=True)

    # Hygiene: coerce costs to numeric and drop corrupt <= $0.05 rows
    if "unit_cost" in df.columns:
        df["unit_cost"] = pd.to_numeric(df["unit_cost"], errors="coerce")
        df = df[df["unit_cost"].notna() & (df["unit_cost"] > 0.05) & (df["unit_cost"] < 9999.0)]

    if "sku" in df.columns and "title" in df.columns:
        df = df.drop_duplicates(subset=["sku", "title"], keep="first")
    elif "mpn_clean" in df.columns:
        df = df.drop_duplicates(subset=["brand", "mpn_clean"], keep="first")

    for p in (
        INCOMING_DIR / "PetEdge_Catalog.csv",
        INDEXED_DIR / "PetEdge_Catalog.csv",
        INDEXED_DIR / "petedge_normalized.csv",
    ):
        df.to_csv(p, index=False)
    try:
        df.to_parquet(NORM_PQ, index=False)
    except Exception as exc:
        logger.warning("Could not write %s: %s", NORM_PQ, exc)

    enq = enqueue_to_sqlite(rows)
    has_upcs = bool(
        "upc" in df.columns and df["upc"].fillna("").astype(str).str.strip().str.len().ge(11).any()
    )
    logger.info(
        "Saved %d normalized PetEdge SKUs -> %s (enqueued %d new | has_upcs=%s).",
        len(df), NORM_PQ, enq, has_upcs,
    )
    return len(df), has_upcs


def keepa_request_with_retry(
    method: str, url: str, params: Dict[str, Any], json_body: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    for attempt in range(1, 16):
        yield_if_catalog_priority(logger)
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


def run_petedge_keepa_finder(
    blocked: Set[str],
    catalog_lookup: Dict[str, float],
    pages: int = 3,
) -> Tuple[int, List[Dict[str, Any]]]:
    if not KEEPA_API_KEY:
        return 0, []
    clean_brands = [b for b in PETEDGE_BRANDS if not is_blocked(b, b, blocked)]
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
            logger.info("[PETEDGE-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("PetEdge Keepa Finder error: %s", e)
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
            if len(asin) != 10 or not title or is_blocked(brand, title, blocked):
                continue
            seen.add(asin)
            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            mpn_clean = re.sub(r"[^A-Z0-9]", "", mpn.upper())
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

            real_cost = catalog_lookup.get(upc) or catalog_lookup.get(mpn_clean) or 0.0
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
            pe_url = f"{BASE_URL}/search?q={quote_plus(lookup)}"
            order_tag = "[HAS UPC]" if upc else "[ORDER BY MPN]"

            if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
                lead_status = "REJECTED_PACK_AMBIGUOUS"
                conf_tier = "[REJECTED — SUB-15% COGS]"
            else:
                lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
                conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA PET DISCOVERY]"

            cost_label = (
                f"Verified PetEdge Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify PetEdge Quote)"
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
                "direct_url": pe_url,
                "notes": f"{order_tag} {cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {pe_url}",
            })
            normalized_export.append({
                "vendor": VENDOR_NAME,
                "brand": brand.upper(),
                "sku": mpn or asin,
                "mpn": mpn or asin,
                "mpn_clean": mpn_clean or asin,
                "clean_mpn": mpn_clean or asin,
                "upc": upc,
                "upc_gtin14": upc.zfill(14) if upc else "",
                "gtin14": upc.zfill(14) if upc else "",
                "order_method": "HAS_UPC" if upc else "ORDER_BY_MPN",
                "title": title[:180],
                "unit_cost": round(landed_cogs / max(1, pack_count), 4),
                "wholesale_cost": landed_cogs,
                "pack_price": landed_cogs,
                "pack_qty": pack_count,
                "case_qty": pack_count,
                "in_stock": "YES",
                "direct_url": pe_url,
            })
        time.sleep(1.5)

    SEEN_ASINS_FILE.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    if not qualified:
        return 0, []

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
            }
            use_cols = [c for c in cols if c in row_map]
            col_sql = ", ".join(use_cols)
            q_sql = ", ".join("?" for _ in use_cols)
            cur.execute(
                f"INSERT OR REPLACE INTO verified_deals ({col_sql}) VALUES ({q_sql})",
                [row_map[c] for c in use_cols],
            )
        conn.commit()
        conn.close()

    to_push = [item for item in qualified if item["status"] != "REJECTED_PACK_AMBIGUOUS"]
    if to_push:
        post_leads_safe(to_push)
    logger.info("Saved %d PetEdge leads (%d pushed, %d rejected_pack_ambiguous).", len(qualified), len(to_push), len(qualified) - len(to_push))
    return len(qualified), normalized_export


def main() -> None:
    parser = argparse.ArgumentParser(description="PetEdge Full B2B Catalog Scraper + Keepa Pet Discovery (v4.1)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=20)
    parser.add_argument("--keepa-pages", type=int, default=3)
    parser.add_argument("--run-pipeline", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip Keepa/matcher/sheet sync)")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another PetEdgeScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        collected: Dict[str, Dict[str, Any]] = {}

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
                logger.info("Loaded %d existing PetEdge SKUs from %s.", len(old_pq), NORM_PQ.name)
            except Exception as exc:
                logger.warning("Could not read existing %s: %s", NORM_PQ, exc)

        def _add_items(items: List[Dict[str, Any]]) -> int:
            added = 0
            for item in items:
                if len(collected) >= args.max_items:
                    break
                key = f"{item['sku']}::{item['title'][:55]}"
                if key not in collected:
                    collected[key] = item
                    added += 1
            return added

        # 1. Fast paginated Shopify JSON catalog crawl across all PetEdge collections
        sess = requests.Session()
        sess.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json, text/html"})
        req_proxies = get_requests_proxies()
        if req_proxies:
            sess.proxies.update(req_proxies)
        shopify_rows = fetch_shopify_catalog_endpoints(
            sess, blocked=blocked, max_items=args.max_items, max_pages_per_collection=args.max_pages
        )
        _add_items(shopify_rows)

        # 2. Authenticated Chromium category & search crawl using universal DISTRIBUTOR_USER / DISTRIBUTOR_PASS
        if len(collected) < args.max_items:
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
                    proxy_cfg = get_playwright_proxy()
                    if proxy_cfg:
                        launch_kwargs["proxy"] = proxy_cfg
                        logger.info("Routing PetEdge Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

                    browser = p.chromium.launch(**launch_kwargs)
                    ctx = browser.new_context(
                        user_agent=USER_AGENT,
                        viewport={"width": 1366, "height": 900},
                        locale="en-US",
                        ignore_https_errors=True,
                    )
                    ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
                    page = ctx.new_page()

                    if DISTRIBUTOR_USER and DISTRIBUTOR_PASS:
                        try:
                            logger.info("Authenticating to PetEdge B2B portal as %s...", DISTRIBUTOR_USER)
                            page.goto(f"{BASE_URL}/account/login", timeout=25000, wait_until="domcontentloaded")
                            page.wait_for_timeout(1200)
                            email_input = page.locator("input[type='email'], input[name='customer[email]'], #CustomerEmail").first
                            pass_input = page.locator("input[type='password'], input[name='customer[password]'], #CustomerPassword").first
                            if email_input.count() > 0 and pass_input.count() > 0:
                                email_input.fill(DISTRIBUTOR_USER)
                                pass_input.fill(DISTRIBUTOR_PASS)
                                pass_input.press("Enter")
                                page.wait_for_timeout(3000)
                                logger.info("PetEdge login submitted; current URL: %s", page.url)
                        except Exception as login_err:
                            logger.warning("PetEdge B2B login notice: %s", login_err)

                    def _on_response(resp) -> None:
                        try:
                            ct = (resp.headers.get("content-type") or "").lower()
                            if "json" not in ct or resp.status >= 400:
                                return
                            if any(k in resp.url.lower() for k in ("product", "search", "catalog", "graphql", "algolia", "collection")):
                                added = _add_items(extract_records_from_json_payload(resp.json(), blocked))
                                if added > 0:
                                    logger.info("Intercepted +%d PetEdge SKUs from JSON | total=%d", added, len(collected))
                        except Exception:
                            pass

                    page.on("response", _on_response)
                    for base_target in CATEGORY_URLS:
                        if len(collected) >= args.max_items:
                            break
                        for pg in range(1, min(args.max_pages, 10) + 1):
                            if len(collected) >= args.max_items:
                                break
                            paged_url = f"{base_target}?page={pg}" if pg > 1 else base_target
                            try:
                                resp = page.goto(paged_url, timeout=25000, wait_until="domcontentloaded")
                                if not resp or resp.status >= 400:
                                    break
                                page.wait_for_timeout(1500)
                                batch, _ = extract_listing_cards(page.content(), blocked)
                                added = _add_items(batch)
                                if added == 0 and pg > 1:
                                    break
                            except Exception:
                                break

                    for term in SEARCH_TERMS:
                        if len(collected) >= args.max_items:
                            break
                        try:
                            resp = page.goto(f"{BASE_URL}/search?q={quote_plus(term)}", timeout=25000, wait_until="domcontentloaded")
                            if resp and resp.status < 400:
                                page.wait_for_timeout(1500)
                                batch, _ = extract_listing_cards(page.content(), blocked)
                                _add_items(batch)
                        except Exception:
                            continue

                    browser.close()
            except Exception as exc:
                logger.warning("Playwright notice: %s", exc)

        rows = list(collected.values())[: args.max_items]
        if rows:
            _, upc_flag = save_catalog(rows)
            has_any_upc = has_any_upc or upc_flag
            for r in rows:
                if r.get("upc"):
                    catalog_lookup[r["upc"]] = float(r["unit_cost"])
                if r.get("clean_mpn"):
                    catalog_lookup[r["clean_mpn"]] = float(r["unit_cost"])

        keepa_leads = 0
        keepa_records: List[Dict[str, Any]] = []
        if not args.skip_pipeline:
            keepa_leads, keepa_records = run_petedge_keepa_finder(blocked, catalog_lookup, pages=args.keepa_pages)
            if keepa_records:
                _, k_upc_flag = save_catalog(keepa_records)
                has_any_upc = has_any_upc or k_upc_flag

        logger.info("PetEdge v4.1 complete: portal_skus=%d, has_upcs=%s, keepa_leads=%d", len(rows), has_any_upc, keepa_leads)

        if not args.skip_pipeline and (len(rows) > 0 or keepa_leads > 0):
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
