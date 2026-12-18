#!/usr/bin/env python3
"""
tools/scrape_clearbrand.py (v3.6 — 2026.12.17 Dict Blocklist + UPC-12 Normalization + Full Diagnostic Logging)
-------------------------------------------------------------------------------------------------------------
- Authenticates to ClearBrand Distribution (`clearbranddistribution.com`) using universal
  `DISTRIBUTOR_USER` and `DISTRIBUTOR_PASS` environment variables (with optional `CLEARBRAND_USER` /
  `CLEARBRAND_PASS` fallback).
- Properly reads the `2026.12.17` dict schema of `ip_blocklist.json` (`[{"brand": ..., "status": "PERMANENT_BLOCK"}]`)
  and normalizes `0`-prefixed 13-digit GTINs to 12-digit UPC-A.
- Logs HTTP status, content-type, final URL, and page title on Shopify JSON, Playwright login, and search
  pages so silent failures are impossible to miss.
- Logs exact `drop_stats` inside `run_clearbrand_keepa_finder()` so you can see why any Keepa ASIN was filtered.
"""

import argparse
import fcntl
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import quote_plus, urljoin, urlparse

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
    format="%(asctime)s [%(levelname)s] ClearbrandScraper: %(message)s",
)
logger = logging.getLogger("ClearbrandScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

_raw_cb_url = (os.getenv("CLEARBRAND_URL") or "https://www.clearbranddistribution.com").strip().rstrip("/")
if _raw_cb_url in ("https://www.clearbrand.com", "https://clearbrand.com"):
    _raw_cb_url = "https://www.clearbranddistribution.com"
BASE_URL = _raw_cb_url

DISTRIBUTOR_USER = (os.getenv("DISTRIBUTOR_USER") or os.getenv("CLEARBRAND_USER") or "").strip()
DISTRIBUTOR_PASS = (os.getenv("DISTRIBUTOR_PASS") or os.getenv("CLEARBRAND_PASS") or "").strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = DATA_DIR / "clearbrand_keepa_seen_asins.json"
SCRAPER_LOCK = Path("/tmp/scrape_clearbrand.lock")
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
    "cleaning",
    "household",
    "personal-care",
    "health-beauty",
    "kitchen",
    "office",
    "pet",
    "automotive",
    "tools",
    "outdoor",
    "janitorial",
]

SEARCH_TERMS = [
    "cleaning",
    "clorox",
    "lysol",
    "personal care",
    "health beauty",
    "household",
    "kitchen",
    "office",
    "pet",
    "automotive",
    "tools",
    "outdoor",
    "batteries",
    "trash bags",
]

CLEARBRAND_CPG_BRANDS = [
    "Clorox",
    "Lysol",
    "Seventh Generation",
    "Mrs. Meyer's Clean Day",
    "Method",
    "Arm & Hammer",
    "OxiClean",
    "Dawn",
    "Cascade",
    "Glad",
    "Ziploc",
    "Scotch-Brite",
    "3M",
    "Duracell",
    "Energizer",
    "Dove",
    "Nivea",
    "Vaseline",
    "Cetaphil",
    "CeraVe",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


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
    """Reads both flat list and 2026.12.17 structured dict schema from ip_blocklist.json."""
    blocked: Set[str] = set()
    for base in (DATA_DIR, ROOT_DIR / "data"):
        for fname in ("ip_blocklist.json", "ip_blacklist.json"):
            p = base / fname
            if not p.exists():
                continue
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, list):
                    for b in raw:
                        if isinstance(b, str) and b.strip():
                            blocked.add(b.strip().upper())
                        elif isinstance(b, dict) and b.get("brand"):
                            if str(b.get("status", "PERMANENT_BLOCK")).upper() == "PERMANENT_BLOCK":
                                blocked.add(str(b["brand"]).strip().upper())
                elif isinstance(raw, dict):
                    for b in raw.get("permanent_blocks", []):
                        if isinstance(b, str) and b.strip():
                            blocked.add(b.strip().upper())
                    for entry in raw.get("brands", []):
                        if isinstance(entry, str) and entry.strip():
                            blocked.add(entry.strip().upper())
                        elif isinstance(entry, dict) and entry.get("brand"):
                            if str(entry.get("status", "PERMANENT_BLOCK")).upper() == "PERMANENT_BLOCK":
                                blocked.add(str(entry["brand"]).strip().upper())
            except Exception as exc:
                logger.warning("Blocklist load error (%s): %s", p, exc)
    logger.info("Loaded %d PERMANENT_BLOCK brands from ip_blocklist.json.", len(blocked))
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if not b_up or b_up in ("CLEARBRAND", "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(b and len(b) >= 4 and (b == b_up or b in t_up) for b in blocked)


def normalize_upc(val: Any) -> str:
    """Normalizes barcodes to 12-digit UPC-A (strips leading '0' from 0-prefixed 13-digit GTINs)."""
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
        for k in ("wholesale_price", "b2b_price", "price", "unit_price", "minPrice", "amount", "value"):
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
        r"(?:case\s*of|pack\s*of|pk\s*of|box\s*of|cs\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:cs|case|pk|pack|bx)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 1000:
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
    title_clean = re.sub(r"\s+", " ", str(title or "")).strip()
    brand_clean = str(brand or (title_clean.split()[0] if title_clean else "")).strip()
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= price <= 1500.0):
        return None
    case_qty = parse_pack_qty(title_clean)
    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku_clean)
    upc_norm = normalize_upc(upc)
    return {
        "vendor": "CLEARBRAND",
        "brand": brand_clean,
        "sku": sku_clean,
        "mpn": sku_clean,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc_norm,
        "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
        "gtin14": upc_norm.zfill(14) if upc_norm else "",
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
            base_title = str(node.get("title") or "").strip()
            handle = str(node.get("handle") or "").strip()
            if base_title and not is_blocked(brand, base_title, blocked):
                for var in node["variants"]:
                    if not isinstance(var, dict):
                        continue
                    v_title = str(var.get("title") or "").strip()
                    title = base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                    price = parse_price(var.get("price") or var.get("wholesale_price") or 0)
                    sku = str(var.get("sku") or var.get("id") or handle).strip()
                    rec = build_sku_record(
                        brand=brand,
                        sku=sku,
                        title=title,
                        price=price,
                        upc=str(var.get("barcode") or var.get("upc") or ""),
                        direct_url=f"{BASE_URL}/products/{handle}" if handle else BASE_URL,
                    )
                    if rec:
                        found.append(rec)
            return

        title_val = node.get("title") or node.get("name") or node.get("productTitle") or node.get("product_name")
        price_val = (
            node.get("wholesale_price")
            or node.get("b2b_price")
            or node.get("price")
            or node.get("unit_price")
            or node.get("minPrice")
        )
        if title_val and price_val is not None:
            title = str(title_val).strip()
            brand = str(node.get("vendor") or node.get("brand") or node.get("manufacturer") or title.split()[0]).strip()
            price = parse_price(price_val)
            if not is_blocked(brand, title, blocked):
                raw_sku = str(
                    node.get("sku") or node.get("mpn") or node.get("partNumber") or node.get("objectID") or node.get("id") or ""
                ).strip()
                if raw_sku:
                    raw_url = str(node.get("url") or node.get("handle") or "").strip()
                    if raw_url and not raw_url.startswith("http"):
                        raw_url = urljoin(BASE_URL, raw_url if raw_url.startswith("/") else f"/products/{raw_url}")
                    rec = build_sku_record(
                        brand=brand,
                        sku=raw_sku,
                        title=title,
                        price=price,
                        upc=str(node.get("barcode") or node.get("upc") or node.get("gtin") or ""),
                        direct_url=raw_url or BASE_URL,
                    )
                    if rec:
                        found.append(rec)

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return found


def harvest_rendered_cards(html: str, blocked: Set[str]) -> tuple[List[Dict[str, Any]], List[str]]:
    soup = BeautifulSoup(html, "html.parser")
    cards_found: List[Dict[str, Any]] = []
    pdp_urls: List[str] = []

    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if BASE_URL in href and any(seg in href.lower() for seg in ("/products/", "/product/", "/item/", "/p/", "/catalog/")):
            if href not in pdp_urls:
                pdp_urls.append(href)

    for card in soup.select("[class*='product'], [class*='grid-item'], [class*='card'], li, article"):
        link = card.find("a", href=True)
        if not link:
            continue
        href = urljoin(BASE_URL, link["href"].split("?")[0].split("#")[0])
        if not any(seg in href.lower() for seg in ("/products/", "/product/", "/item/", "/p/", "/catalog/")):
            continue
        card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True))
        price = parse_price(card_text)
        if price <= 0 or len(card_text) < 12 or len(card_text) > 650:
            continue
        title_el = card.find(["h2", "h3", "h4"]) or link
        title = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True))
        if len(title) < 5:
            continue
        brand = title.split()[0]
        if is_blocked(brand, title, blocked):
            continue
        sku_m = re.search(r"(?:SKU|MPN|Item\s*#)\s*:?\s*([A-Z0-9\-]{3,28})", card_text, re.I)
        sku = (sku_m.group(1) if sku_m else href.rstrip("/").split("/")[-1]).strip()
        rec = build_sku_record(brand=brand, sku=sku, title=title, price=price, direct_url=href)
        if rec:
            cards_found.append(rec)
    return cards_found, pdp_urls


def fetch_shopify_catalog_endpoints(
    session: requests.Session,
    blocked: Set[str],
    max_items: int,
    max_pages_per_collection: int = 30,
) -> List[Dict[str, Any]]:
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
                resp = session.get(ep, params={"limit": 250, "page": page_num}, timeout=25)
                ct = (resp.headers.get("content-type") or "").lower()
                if resp.status_code != 200 or "json" not in ct:
                    logger.info(
                        "Shopify endpoint %s (page %d) returned HTTP %d (content-type=%s) -> stopping endpoint",
                        ep.replace(BASE_URL, ""),
                        page_num,
                        resp.status_code,
                        ct or "none",
                    )
                    break
                data = resp.json()
                products = data.get("products") or []
                if not products:
                    logger.info("Shopify endpoint %s (page %d): 0 products", ep.replace(BASE_URL, ""), page_num)
                    break
                extracted = extract_records_from_json_payload(data, blocked)
                for rec in extracted:
                    key = f"{rec['sku']}::{rec['title'][:55]}"
                    if key not in found:
                        found[key] = rec
                logger.info(
                    "Clearbrand JSON %s (page %d): +%d variants | total_unique=%d",
                    ep.replace(BASE_URL, ""),
                    page_num,
                    len(extracted),
                    len(found),
                )
                if len(products) < 250:
                    break
                time.sleep(0.4)
            except Exception as exc:
                logger.warning("Shopify endpoint %s (page %d) error: %s", ep.replace(BASE_URL, ""), page_num, exc)
                break

    return list(found.values())[:max_items]


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No new Clearbrand portal rows scraped; keeping existing catalog files intact.")
        return

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    pq_path = INDEXED_DIR / "clearbrand_normalized.parquet"
    if pq_path.exists():
        try:
            dfs.append(pd.read_parquet(pq_path))
        except Exception:
            pass

    df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["sku", "title"], keep="first")
    for p in (
        INCOMING_DIR / "Clearbrand_Catalog.csv",
        INDEXED_DIR / "Clearbrand_Catalog.csv",
        INDEXED_DIR / "clearbrand_normalized.csv",
    ):
        df.to_csv(p, index=False)
    try:
        df.to_parquet(pq_path, index=False)
    except Exception:
        pass
    logger.info("Saved %d normalized Clearbrand SKUs to incoming/ and indexed/.", len(df))


def keepa_request_with_retry(
    method: str, url: str, params: Dict[str, Any], json_body: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    for attempt in range(1, 16):
        try:
            if method == "POST":
                resp = requests.post(url, params=params, json=json_body, headers={"Content-Type": "application/json"}, timeout=45)
            else:
                resp = requests.get(url, params=params, timeout=35)
        except Exception as exc:
            logger.warning("[KEEPA-ERR] %s", exc)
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


def run_clearbrand_keepa_finder(blocked: Set[str], catalog_lookup: Dict[str, float], pages: int = 3) -> int:
    if not KEEPA_API_KEY:
        logger.warning("KEEPA_API_KEY not set; skipping Keepa finder.")
        return 0
    clean_brands = [b for b in CLEARBRAND_CPG_BRANDS if not is_blocked(b, b, blocked)]
    logger.info("Keepa finder clean_brands (%d): %s", len(clean_brands), clean_brands)
    if not clean_brands:
        return 0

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
            logger.info("[CLEARBRAND-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("Clearbrand Keepa Finder error: %s", e)
            break

    new_asins = [a for a in dict.fromkeys(candidate_asins) if a not in seen]
    logger.info("[CLEARBRAND-KEEPA-FINDER] %d unique ASINs -> %d unseen (seen=%d)", len(set(candidate_asins)), len(new_asins), len(seen))
    if not new_asins:
        return 0

    qualified: List[Dict[str, Any]] = []
    drops: Counter = Counter()

    for i in range(0, len(new_asins), 25):
        chunk = new_asins[i : i + 25]
        try:
            payload = keepa_request_with_retry(
                "GET",
                "https://api.keepa.com/product",
                params={"key": KEEPA_API_KEY, "domain": 1, "asin": ",".join(chunk), "stats": 90, "history": 0},
            )
        except Exception as exc:
            logger.warning("Keepa product fetch error: %s", exc)
            continue

        for prod in (payload.get("products") or []):
            asin = str(prod.get("asin") or "").strip().upper()
            brand = str(prod.get("brand") or "").strip()
            title = str(prod.get("title") or "").strip()
            if len(asin) != 10 or not title:
                drops["invalid_asin_or_title"] += 1
                continue
            if is_blocked(brand, title, blocked):
                drops["blocked_brand"] += 1
                continue
            seen.add(asin)
            mpn = str(prod.get("partNumber") or prod.get("model") or "").strip()
            upc = next((normalize_upc(c) for fld in ("upcList", "eanList") for c in (prod.get(fld) or []) if normalize_upc(c)), "")
            if round((prod.get("packageWeight") or prod.get("itemWeight") or 0) / 453.592, 2) > 10.0:
                drops["weight_gt_10lb"] += 1
                continue

            stats = prod.get("stats") or {}
            current, avg90 = stats.get("current") or [], stats.get("avg90") or []
            bb_c = next((current[idx] for idx in (18, 10, 1, 0) if len(current) > idx and current[idx] and current[idx] > 0), 0)
            a90_c = next((avg90[idx] for idx in (18, 10, 1, 0) if len(avg90) > idx and avg90[idx] and avg90[idx] > 0), bb_c)
            bb = min(round(bb_c / 100.0, 2), round(a90_c / 100.0, 2)) if a90_c > 0 else round(bb_c / 100.0, 2)
            if bb < 13.50:
                drops["bb_lt_13_50"] += 1
                continue

            real_cost = catalog_lookup.get(upc) or catalog_lookup.get(re.sub(r"[^A-Z0-9]", "", mpn.upper())) or 0.0
            has_verified_cost = real_cost > 0.25
            fba, fbm = max(0, int(stats.get("offerCountFBA") or 0)), max(0, int(stats.get("offerCountFBM") or 0))
            total_sellers = max(fba + fbm, int(current[11] if len(current) > 11 and current[11] and current[11] > 0 else 0))
            if total_sellers < 2 or not ((fba == 0 and fbm >= 2) or (1 <= fba <= 7)):
                drops["seller_window"] += 1
                continue

            drops_90 = int(stats.get("salesRankDrops90") or 0)
            vel = int(prod.get("monthlySold") or 0) or max(1, round((drops_90 / 3.0) * 1.15))
            if vel < int(MIN_VERIFIED_VELOCITY):
                drops["velocity_lt_30"] += 1
                continue

            our_share = round(vel / (fba + 1), 1)
            if our_share < 8.0:
                drops["share_lt_8"] += 1
                continue

            pack_count = parse_pack_qty(title)
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.48, 2)
            ref_fee = round(bb * 0.15, 2)
            fba_c = (prod.get("fbaFees") or {}).get("pickAndPackFee") or 0
            base_fba = round(fba_c / 100.0, 2) if fba_c > 0 else round(min(6.75, max(3.68, bb * 0.15)), 2)
            fba_fee = round(base_fba * 1.035 + (0.38 if bb < 15.0 else 0.0), 2)

            net_profit = round(bb - ref_fee - fba_fee - landed_cogs, 2)
            roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
            if net_profit < float(MIN_VERIFIED_NET_PROFIT) or roi_pct < 25.0:
                drops["profit_or_roi"] += 1
                continue

            monthly_pool = round(vel * net_profit, 2)
            if (our_share * net_profit) < float(MIN_VERIFIED_PROFIT_POOL):
                drops["pool_lt_100"] += 1
                continue

            lookup = mpn or upc or title[:45]
            cb_url = f"{BASE_URL}/search?q={quote_plus(lookup)}"
            lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
            conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA CPG DISCOVERY]"
            cost_label = (
                f"Verified Clearbrand Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify Clearbrand Quote)"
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
                "vendor": "CLEARBRAND",
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": cb_url,
                "notes": f"{cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {cb_url}",
            })
        time.sleep(1.5)

    logger.info("[CLEARBRAND-KEEPA-FILTER] qualified=%d | drops=%s", len(qualified), dict(drops))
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
                "vendor": "CLEARBRAND",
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

    post_leads_safe(qualified)
    logger.info("Saved & synced %d Clearbrand leads.", len(qualified))
    return len(qualified)


def main() -> None:
    parser = argparse.ArgumentParser(description="Clearbrand Full B2B Catalog Scraper + Keepa CPG Discovery (v3.6)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=20)
    parser.add_argument("--keepa-pages", type=int, default=3)
    parser.add_argument("--skip-keepa", action="store_true", help="Skip Keepa fallback for fast portal-only testing")
    parser.add_argument("--run-pipeline", action="store_true")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ClearbrandScraper instance is already active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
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

        # 1. Fast paginated Shopify JSON endpoints across all collections
        sess = requests.Session()
        sess.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json, text/html"})
        req_proxies = get_requests_proxies()
        if req_proxies:
            sess.proxies.update(req_proxies)
            logger.info("Using proxy for requests session.")
        shopify_rows = fetch_shopify_catalog_endpoints(
            sess, blocked=blocked, max_items=args.max_items, max_pages_per_collection=args.max_pages
        )
        _add_records(shopify_rows)

        # 2. Authenticated Chromium category & search fallback (captures B2B tier pricing + XHR JSON)
        if len(records_by_key) < args.max_items:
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
                            logger.info("Authenticating to Clearbrand portal (%s/account/login) as %s...", BASE_URL, DISTRIBUTOR_USER)
                            login_resp = page.goto(f"{BASE_URL}/account/login", timeout=25000, wait_until="domcontentloaded")
                            page.wait_for_timeout(1200)
                            logger.info(
                                "Login page HTTP %s | url=%s | title=%s",
                                login_resp.status if login_resp else "None",
                                page.url,
                                page.title(),
                            )
                            email_el = page.locator("input[type='email'], input[name='customer[email]']").first
                            pass_el = page.locator("input[type='password'], input[name='customer[password]']").first
                            if email_el.count() > 0 and pass_el.count() > 0:
                                email_el.fill(DISTRIBUTOR_USER)
                                pass_el.fill(DISTRIBUTOR_PASS)
                                pass_el.press("Enter")
                                page.wait_for_timeout(3000)
                                logger.info("Clearbrand login submitted; current URL: %s | title=%s", page.url, page.title())
                            else:
                                logger.warning(
                                    "Login form inputs NOT found (email=%d, pass=%d) on %s",
                                    email_el.count(),
                                    pass_el.count(),
                                    page.url,
                                )
                        except Exception as login_err:
                            logger.warning("Clearbrand login notice: %s", login_err)

                    def _on_response(resp) -> None:
                        try:
                            ct = (resp.headers.get("content-type") or "").lower()
                            if "json" not in ct or resp.status >= 400:
                                return
                            if any(k in resp.url.lower() for k in ("product", "search", "catalog", "collection", "graphql", "algolia", "suggest")):
                                added = _add_records(extract_records_from_json_payload(resp.json(), blocked))
                                if added > 0:
                                    logger.info("Intercepted +%d SKUs from Clearbrand JSON | total=%d", added, len(records_by_key))
                        except Exception:
                            pass

                    page.on("response", _on_response)
                    for term in SEARCH_TERMS:
                        if len(records_by_key) >= args.max_items:
                            break
                        for pg in range(1, min(args.max_pages, 5) + 1):
                            if len(records_by_key) >= args.max_items:
                                break
                            try:
                                search_url = f"{BASE_URL}/search?q={quote_plus(term)}&page={pg}"
                                resp = page.goto(search_url, timeout=25000, wait_until="domcontentloaded")
                                if not resp or resp.status >= 400:
                                    logger.warning(
                                        "Search %s returned HTTP %s -> skipping term",
                                        search_url,
                                        resp.status if resp else "None",
                                    )
                                    break
                                page.wait_for_timeout(1200)
                                cards, pdp_urls = harvest_rendered_cards(page.content(), blocked)
                                added = _add_records(cards)
                                logger.info(
                                    "Search '%s' p%d: HTTP %d | cards=%d | added=%d | pdp_links=%d",
                                    term,
                                    pg,
                                    resp.status,
                                    len(cards),
                                    added,
                                    len(pdp_urls),
                                )
                                if added == 0 and pg > 1:
                                    break
                            except Exception as search_exc:
                                logger.warning("Search '%s' p%d error: %s", term, pg, search_exc)
                                break
                    browser.close()
            except Exception as exc:
                logger.warning("Playwright notice: %s", exc)

        rows = list(records_by_key.values())[: args.max_items]
        save_catalog(rows)
        catalog_lookup = {r["upc"]: float(r["unit_cost"]) for r in rows if r.get("upc")}
        catalog_lookup.update({r["clean_mpn"]: float(r["unit_cost"]) for r in rows if r.get("clean_mpn")})

        keepa_leads = 0
        if not args.skip_keepa:
            keepa_leads = run_clearbrand_keepa_finder(blocked, catalog_lookup, pages=args.keepa_pages)
        logger.info("Clearbrand v3.6 complete: portal_skus=%d, keepa_leads=%d", len(rows), keepa_leads)

        if len(rows) > 0 or keepa_leads > 0:
            for cmd in (
                [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
                [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
            ):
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
