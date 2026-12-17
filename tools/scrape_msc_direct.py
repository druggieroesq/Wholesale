#!/usr/bin/env python3
"""
tools/scrape_msc_direct.py (v3.4 — Optional RESIDENTIAL_PROXY + Clean Skip + Keepa 20/min Pacing)
----------------------------------------------------------------------------------------------------------
- Authenticates to MSC Industrial Supply (`mscdirect.com`) using universal `DISTRIBUTOR_USER` and
  `DISTRIBUTOR_PASS` environment variables (with optional `MSC_USER` / `MSC_PASS` fallback).
- Routes Playwright through `RESIDENTIAL_PROXY` (if set) to bypass bot-wall blocks; if unset,
  skips the blocked storefront crawl cleanly (unless `FORCE_NO_PROXY_SCRAPE=1`) so it never stalls
  `weekly_catalog_refresh.py`.
- Saves canonical `MSC DIRECT` catalog files (`MSC_Direct_Catalog.csv`, `msc_normalized.csv/.parquet`,
  and `msc_direct_normalized.csv/.parquet`) to both `incoming/` and `indexed/`.
- Runs Keepa Reverse-MRO discovery tuned for a 20 tokens/min bucket (`perPage=100`, `tokensLeft <= 5`
  throttle) and triggers `auto_cross_catalog_matcher_daemon.py` + `push_full_backlog_to_sheet.py`.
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
    format="%(asctime)s [%(levelname)s] MSCDirectScraper: %(message)s",
)
logger = logging.getLogger("MSCDirectScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.mscdirect.com"
DISTRIBUTOR_USER = (os.getenv("DISTRIBUTOR_USER") or os.getenv("MSC_USER") or "").strip()
DISTRIBUTOR_PASS = (os.getenv("DISTRIBUTOR_PASS") or os.getenv("MSC_PASS") or "").strip()
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SEEN_ASINS_FILE = DATA_DIR / "msc_keepa_seen_asins.json"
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

CATEGORY_URLS = [
    f"{BASE_URL}/browse/Measuring-Inspecting",
    f"{BASE_URL}/browse/Abrasives",
    f"{BASE_URL}/browse/Hand-Tools",
    f"{BASE_URL}/browse/Adhesives-Sealants-Tape",
    f"{BASE_URL}/browse/Lubricants-Coolants-Fluids",
    f"{BASE_URL}/browse/Safety",
    f"{BASE_URL}/browse/Electrical",
    f"{BASE_URL}/browse/Fasteners",
    f"{BASE_URL}/browse/Holemaking",
    f"{BASE_URL}/browse/Milling",
]

SEARCH_TERMS = [
    "starrett",
    "mitutoyo",
    "3m abrasive",
    "3m tape",
    "loctite",
    "norton grinding",
    "klein tools",
    "lenox blade",
    "irwin drill",
    "crc lubricant",
    "wd-40",
    "permatex",
    "brady label",
    "panduit",
    "proto tools",
    "morse cutting",
    "greenlee",
    "ideal wire",
    "bussmann fuse",
    "ansell gloves",
    "uvex safety",
    "tap magic",
    "dykem",
    "bondhus",
]

MSC_MRO_BRANDS = [
    "Starrett",
    "Mitutoyo",
    "3M",
    "Loctite",
    "Norton",
    "Klein Tools",
    "Lenox",
    "Irwin",
    "CRC",
    "Permatex",
    "Brady",
    "Panduit",
    "Proto",
    "Stanley",
    "DeWalt",
    "Milwaukee",
    "Greenlee",
    "IDEAL",
    "Rust-Oleum",
    "Bondhus",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def get_playwright_proxy() -> Optional[Dict[str, str]]:
    """
    Parses RESIDENTIAL_PROXY (or PLAYWRIGHT_PROXY) into Playwright's
    required {'server', 'username', 'password'} dictionary.
    """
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
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if not b_up or b_up in ("MSC", "MSC DIRECT", "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(b and len(b) >= 4 and (b == b_up or b in t_up) for b in blocked)


def normalize_upc(val: Any) -> str:
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        return float(text) if float(text) > 0 else 0.0
    if isinstance(text, dict):
        for k in ("customerPrice", "webPrice", "yourPrice", "unitPrice", "listPrice", "price", "value", "amount"):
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
        r"(?:pack\s*of|pk\s*of|box\s*of|package\s*qty|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pk|pack|bx|cs)\b",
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
    mpn: str,
    title: str,
    price: float,
    upc: str = "",
    case_qty: int = 0,
    direct_url: str = "",
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    mpn_clean_raw = str(mpn or sku_clean).strip().upper()
    title_clean = re.sub(r"\s+", " ", str(title or "")).strip()
    brand_clean = str(brand or (title_clean.split()[0] if title_clean else "")).strip()
    if len(sku_clean) < 3 or len(title_clean) < 4 or not (0.50 <= price <= 1500.0):
        return None
    qty = case_qty if case_qty >= 1 else parse_pack_qty(title_clean)
    unit_cost = round(price / qty, 4) if qty > 1 else round(price, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_clean_raw)
    upc_norm = normalize_upc(upc)
    return {
        "vendor": "MSC DIRECT",
        "brand": brand_clean,
        "sku": sku_clean,
        "mpn": mpn_clean_raw,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc_norm,
        "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
        "gtin14": upc_norm.zfill(14) if upc_norm else "",
        "title": title_clean[:180],
        "unit_cost": unit_cost,
        "wholesale_cost": unit_cost,
        "pack_price": round(price, 4),
        "pack_qty": qty,
        "case_qty": qty,
        "in_stock": "YES",
        "direct_url": direct_url or f"{BASE_URL}/product/details/{sku_clean}",
    }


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
            node.get("mscPartNumber")
            or node.get("itemNumber")
            or node.get("partNumber")
            or node.get("sku")
        )
        mpn_raw = (
            node.get("mfrPartNumber")
            or node.get("manufacturerPartNumber")
            or node.get("mpn")
            or sku_raw
        )
        title_raw = (
            node.get("description")
            or node.get("shortDescription")
            or node.get("title")
            or node.get("name")
        )
        price_raw = (
            node.get("customerPrice")
            or node.get("webPrice")
            or node.get("unitPrice")
            or node.get("listPrice")
            or node.get("price")
        )

        if sku_raw and title_raw and price_raw is not None:
            sku = str(sku_raw).strip().upper()
            mpn = str(mpn_raw or sku).strip().upper()
            title = re.sub(r"\s+", " ", str(title_raw)).strip()
            brand = str(
                node.get("manufacturer")
                or node.get("brand")
                or node.get("brandName")
                or (title.split()[0] if title else "")
            ).strip()
            price = parse_price(price_raw)

            if not is_blocked(brand, title, blocked):
                upc = normalize_upc(node.get("upc") or node.get("gtin") or "")
                try:
                    case_qty = max(1, int(float(node.get("packageQuantity") or node.get("pkgQty") or 0)))
                except Exception:
                    case_qty = 0
                pdp_slug = str(node.get("url") or node.get("pdpUrl") or f"/product/details/{sku}").strip()
                direct_url = pdp_slug if pdp_slug.startswith("http") else urljoin(BASE_URL, pdp_slug)
                rec = build_sku_record(
                    brand=brand,
                    sku=sku,
                    mpn=mpn,
                    title=title,
                    price=price,
                    upc=upc,
                    case_qty=case_qty,
                    direct_url=direct_url,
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

    for sc in soup.find_all("script"):
        stxt = sc.string or ""
        if "mscPartNumber" in stxt or "mfrPartNumber" in stxt:
            for m_obj in re.finditer(r"\{[^{}]{40,1400}\}", stxt):
                try:
                    cards_found.extend(extract_records_from_json_payload(json.loads(m_obj.group(0)), blocked))
                except Exception:
                    pass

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
                    title = str(n.get("name") or "").strip()
                    b_obj = n.get("brand")
                    brand = b_obj.get("name", "") if isinstance(b_obj, dict) else str(b_obj or (title.split()[0] if title else ""))
                    sku = str(n.get("sku") or n.get("mpn") or "").strip().upper()
                    mpn = str(n.get("mpn") or sku).strip().upper()
                    if title and sku and price > 0 and not is_blocked(brand, title, blocked):
                        upc = normalize_upc(n.get("gtin14") or n.get("gtin13") or n.get("gtin12") or n.get("gtin") or "")
                        rec = build_sku_record(
                            brand=brand,
                            sku=sku,
                            mpn=mpn,
                            title=title,
                            price=price,
                            upc=upc,
                            direct_url=urljoin(BASE_URL, str(n.get("url") or f"/product/details/{sku}")),
                        )
                        if rec:
                            cards_found.append(rec)
        except Exception:
            continue

    for card in soup.select("[data-msc-part], [data-sku], .product-card, .search-result-item, article"):
        try:
            txt = card.get_text(" ", strip=True)
            m_sku = re.search(r"(?:MSC\s*#|Part\s*#)\s*:?\s*([0-9A-Z-]{5,15})", txt, re.I)
            sku_val = card.get("data-msc-part") or card.get("data-sku") or (m_sku.group(1) if m_sku else "")
            m_mpn = re.search(r"(?:Mfr\s*Part\s*#|MPN)\s*:?\s*([0-9A-Z-]{3,25})", txt, re.I)
            mpn_val = m_mpn.group(1) if m_mpn else sku_val
            m_price = re.search(r"\$(\d[\d,]*\.\d{2})", txt)
            title_el = card.select_one("a[href*='/product/details/'], h2, h3, .product-title")
            brand_el = card.select_one(".brand, .manufacturer, [data-brand]")
            if sku_val and m_price and title_el:
                title = title_el.get_text(" ", strip=True)
                brand = brand_el.get_text(strip=True) if brand_el else (title.split()[0] if title else "")
                href = urljoin(BASE_URL, title_el.get("href", "")) if title_el.name == "a" else ""
                if not is_blocked(brand, title, blocked):
                    rec = build_sku_record(
                        brand=brand,
                        sku=str(sku_val),
                        mpn=str(mpn_val),
                        title=title,
                        price=parse_price(m_price.group(1)),
                        direct_url=href,
                    )
                    if rec:
                        cards_found.append(rec)
        except Exception:
            continue

    for a in soup.find_all("a", href=True):
        href = urljoin(BASE_URL, a["href"].split("?")[0].split("#")[0])
        if BASE_URL in href and "/product/details/" in href.lower() and href not in pdp_urls:
            pdp_urls.append(href)

    return cards_found, pdp_urls


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No MSC Direct portal rows scraped; skipping CSV/Parquet overwrite.")
        return

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    for pq_name in ("msc_normalized.parquet", "msc_direct_normalized.parquet"):
        pq_path = INDEXED_DIR / pq_name
        if pq_path.exists():
            try:
                dfs.append(pd.read_parquet(pq_path))
            except Exception:
                pass

    df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["sku", "title"], keep="first")
    for p in (
        INCOMING_DIR / "MSC_Direct_Catalog.csv",
        INDEXED_DIR / "MSC_Direct_Catalog.csv",
        INDEXED_DIR / "msc_normalized.csv",
        INDEXED_DIR / "msc_direct_normalized.csv",
    ):
        df.to_csv(p, index=False)
    for pq in (
        INDEXED_DIR / "msc_normalized.parquet",
        INDEXED_DIR / "msc_direct_normalized.parquet",
    ):
        try:
            df.to_parquet(pq, index=False)
        except Exception:
            pass
    logger.info("Saved %d normalized MSC Direct SKUs to incoming/ and indexed/.", len(df))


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


def run_msc_keepa_finder(blocked: Set[str], catalog_lookup: Dict[str, float], pages: int = 3) -> int:
    if not KEEPA_API_KEY:
        return 0
    clean_brands = [b for b in MSC_MRO_BRANDS if not is_blocked(b, b, blocked)]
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
            logger.info("[MSC-KEEPA-FINDER] Matched %s total ASINs (page %d: %d)", data.get("totalResults", len(batch)), page, len(batch))
            candidate_asins.extend(batch)
            if len(batch) < 100:
                break
        except Exception as e:
            logger.warning("MSC Keepa Finder error: %s", e)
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
            msc_url = f"{BASE_URL}/browse/tn/?searchterm={quote_plus(lookup)}"
            lead_status = "ACTIVE" if (has_verified_cost and roi_pct <= 150.0) else "MANUAL_REVIEW"
            conf_tier = "[VERIFIED WHOLESALE]" if has_verified_cost else "[KEEPA MRO DISCOVERY]"
            cost_label = (
                f"Verified MSC Catalog COGS ${landed_cogs:.2f}"
                if has_verified_cost
                else f"Est. Wholesale COGS ${landed_cogs:.2f} (Verify MSC Quote)"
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
                "vendor": "MSC DIRECT",
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": msc_url,
                "notes": f"{cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {msc_url}",
            })
        time.sleep(1.5)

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
                "vendor": "MSC DIRECT",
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
    logger.info("Saved & synced %d MSC Direct MRO leads.", len(qualified))
    return len(qualified)


def main() -> None:
    parser = argparse.ArgumentParser(description="MSC Direct Full B2B Scraper + Keepa MRO Discovery (v3.4)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=5)
    parser.add_argument("--keepa-pages", type=int, default=3)
    parser.add_argument("--run-pipeline", action="store_true")
    args = parser.parse_args()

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

    proxy_cfg = get_playwright_proxy()
    if not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
        logger.info(
            "Skipping MSC Direct Playwright portal crawl: RESIDENTIAL_PROXY is not set "
            "(bot-wall blocks Railway IP with 'Pardon Our Interruption'). "
            "Proceeding straight to Keepa MRO discovery."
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
                    logger.info("Routing MSC Direct Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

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
                        if any(k in resp.url.lower() for k in ("product", "search", "catalog", "browse", "price", "graphql", "item")):
                            added = _add_records(extract_records_from_json_payload(resp.json(), blocked))
                            if added > 0:
                                logger.info("Intercepted +%d SKUs from MSC JSON | total=%d", added, len(records_by_key))
                    except Exception:
                        pass

                page.on("response", _on_response)
                try:
                    page.goto(BASE_URL, timeout=30000, wait_until="domcontentloaded")
                    page.wait_for_timeout(2000)
                except Exception as nav_err:
                    logger.warning("MSC Direct homepage navigation notice: %s", nav_err)

                if DISTRIBUTOR_USER and DISTRIBUTOR_PASS:
                    try:
                        logger.info("Authenticating to MSC Direct portal as %s...", DISTRIBUTOR_USER)
                        page.goto(
                            f"{BASE_URL}/webapp/wcs/stores/servlet/LogonForm",
                            timeout=30000,
                            wait_until="domcontentloaded",
                        )
                        page.wait_for_timeout(1500)
                        user_el = page.locator("input[name='logonId'], input[type='email'], input[name*='user' i]").first
                        pass_el = page.locator("input[name='logonPassword'], input[type='password']").first
                        if user_el.count() > 0 and pass_el.count() > 0:
                            user_el.fill(DISTRIBUTOR_USER)
                            pass_el.fill(DISTRIBUTOR_PASS)
                            pass_el.press("Enter")
                            page.wait_for_timeout(3500)
                            logger.info("MSC Direct login submitted; current URL: %s", page.url)
                    except Exception as login_err:
                        logger.warning("MSC Direct login notice: %s", login_err)

                for cat_url in CATEGORY_URLS:
                    if len(records_by_key) >= args.max_items:
                        break
                    for pg in range(1, min(args.max_pages, 4) + 1):
                        if len(records_by_key) >= args.max_items:
                            break
                        target_url = f"{cat_url}?page={pg}" if pg > 1 else cat_url
                        try:
                            resp = page.goto(target_url, timeout=25000, wait_until="domcontentloaded")
                            if not resp or resp.status >= 400:
                                break
                            page.wait_for_timeout(1800)
                            cards, _ = harvest_rendered_cards(page.content(), blocked)
                            added = _add_records(cards)
                            if added == 0 and pg > 1:
                                break
                        except Exception as nav_err:
                            logger.warning("Navigation error on %s page %d: %s", target_url, pg, nav_err)
                            break

                for term in SEARCH_TERMS:
                    if len(records_by_key) >= args.max_items:
                        break
                    for pg in range(1, args.max_pages + 1):
                        if len(records_by_key) >= args.max_items:
                            break
                        search_url = f"{BASE_URL}/browse/tn/?searchterm={quote_plus(term)}&page={pg}"
                        try:
                            resp = page.goto(search_url, timeout=25000, wait_until="domcontentloaded")
                            if not resp or resp.status >= 400:
                                break
                            page.wait_for_timeout(1800)
                            cards, _ = harvest_rendered_cards(page.content(), blocked)
                            added = _add_records(cards)
                            if added == 0 and pg > 1:
                                break
                        except Exception as nav_err:
                            logger.warning("Navigation error on %s page %d: %s", search_url, pg, nav_err)
                            break

                browser.close()
        except Exception as exc:
            logger.warning("Playwright notice: %s", exc)

    rows = list(records_by_key.values())[: args.max_items]
    save_catalog(rows)
    catalog_lookup = {r["upc"]: float(r["unit_cost"]) for r in rows if r.get("upc")}
    catalog_lookup.update({r["clean_mpn"]: float(r["unit_cost"]) for r in rows if r.get("clean_mpn")})

    if not rows:
        logger.info("MSC Direct portal skipped/0 SKUs — running MSC Keepa-Finder MRO discovery...")
    keepa_leads = run_msc_keepa_finder(blocked, catalog_lookup, pages=args.keepa_pages)
    logger.info("MSC Direct v3.4 complete: portal_skus=%d, keepa_leads=%d", len(rows), keepa_leads)

    if len(rows) > 0 or keepa_leads > 0:
        for cmd in (
            [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
            [sys.executable, str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
        ):
            if Path(cmd[1]).exists():
                subprocess.run(cmd, check=False)


if __name__ == "__main__":
    main()
