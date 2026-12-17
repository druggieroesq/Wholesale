#!/usr/bin/env python3
"""
tools/scrape_lollicupstore.py (v3.2 — Optional RESIDENTIAL_PROXY + Keepa 20/min Pacing)
-------------------------------------------------------------------------------------------------------------
- Authenticates to LollicupStore (`lollicupstore.com`) using universal `DISTRIBUTOR_USER` and
  `DISTRIBUTOR_PASS` environment variables (with optional `LOLLICUP_USER` / `LOLLICUP_PASS` fallback).
- Routes `requests.Session` and Playwright through `RESIDENTIAL_PROXY` if set (runs directly from
  Railway when unset).
- Harvests open-brand Karat, Tea Zone, and foodservice/janitorial SKUs via paginated Shopify
  `/products.json` and `/collections/<handle>/products.json` endpoints + HTML fallback.
- Merges new SKUs with existing indexed rows and exports canonical `LollicupStore_Catalog.csv`,
  `lollicupstore_normalized.csv/.parquet`, and `lollicup_normalized.parquet` to `incoming/` and `indexed/`.
- Runs Keepa Reverse-Discovery tuned for a 20 tokens/min bucket (`perPage=100`, `tokensLeft <= 5`,
  `time.sleep(15)`) using inclusive distributor-tab thresholds (`>= 30 u/mo`, `>= $2.50/u` net,
  `>= $100/mo` rotational pool) and triggers `auto_cross_catalog_matcher_daemon.py` +
  `push_full_backlog_to_sheet.py`.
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
import unicodedata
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
DISTRIBUTOR_USER = (os.getenv("DISTRIBUTOR_USER") or os.getenv("LOLLICUP_USER") or "").strip()
DISTRIBUTOR_PASS = (os.getenv("DISTRIBUTOR_PASS") or os.getenv("LOLLICUP_PASS") or "").strip()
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
    b_up = norm_brand(brand)
    t_up = norm_brand(title)
    if not b_up or b_up in ("LOLLICUP", "LOLLICUPSTORE", "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(b and len(b) >= 4 and (b == b_up or b in t_up) for b in blocked)


def normalize_upc(val: Any) -> str:
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def login_lollicup_session(sess: requests.Session) -> requests.Session:
    if not DISTRIBUTOR_USER or not DISTRIBUTOR_PASS:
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
                email_loc.fill(DISTRIBUTOR_USER, timeout=12000)
                pass_loc.fill(DISTRIBUTOR_PASS, timeout=12000)
                page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=12000)
                page.wait_for_timeout(4500)
            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".lollicupstore.com"))
            browser.close()
            logger.info("Authenticated LollicupStore B2B session for %s on %s", DISTRIBUTOR_USER, BASE_URL)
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
    title_clean = re.sub(r"\s+", " ", str(title or "")).strip()
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= price <= 1500.0):
        return None
    case_qty = parse_pack_qty(title_clean)
    unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku_clean)
    upc_norm = normalize_upc(upc)
    return {
        "vendor": "LOLLICUPSTORE",
        "brand": norm_brand(brand),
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
                    base_title = str(prod.get("title") or "").strip()
                    handle = str(prod.get("handle") or "").strip()
                    if not base_title or is_blocked(brand, base_title, blocked):
                        continue
                    for var in prod.get("variants") or []:
                        v_title = str(var.get("title") or "").strip()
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
            title = re.sub(r"\s+", " ", h1.get_text(" ", strip=True)) if h1 else ""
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


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        logger.warning("No LollicupStore rows scraped; skipping file overwrite.")
        return

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    for pq_name in ("lollicupstore_normalized.parquet", "lollicup_normalized.parquet"):
        pq_path = INDEXED_DIR / pq_name
        if pq_path.exists():
            try:
                dfs.append(pd.read_parquet(pq_path))
            except Exception:
                pass

    df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["sku", "title"], keep="first")
    for p in (
        INCOMING_DIR / "LollicupStore_Catalog.csv",
        INDEXED_DIR / "LollicupStore_Catalog.csv",
        INDEXED_DIR / "lollicupstore_normalized.csv",
        INDEXED_DIR / "lollicup_normalized.csv",
    ):
        df.to_csv(p, index=False)
    for pq in (
        INDEXED_DIR / "lollicupstore_normalized.parquet",
        INDEXED_DIR / "lollicup_normalized.parquet",
    ):
        try:
            df.to_parquet(pq, index=False)
        except Exception:
            pass
    logger.info("Saved %d normalized LollicupStore SKUs to incoming/ and indexed/.", len(df))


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
            landed_cogs = round(real_cost * pack_count, 2) if has_verified_cost else round(bb * 0.45, 2)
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
                "vendor": "LOLLICUPSTORE",
                "confidence_tier": conf_tier,
                "status": lead_status,
                "mpn": mpn,
                "upc": upc,
                "direct_url": lc_url,
                "notes": f"{cost_label} ({roi_pct:.1f}% ROI) | UPC: {upc or 'N/A'} | MPN: {mpn or 'N/A'} | {lc_url}",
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
                "vendor": "LOLLICUPSTORE",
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
    logger.info("Saved & synced %d LollicupStore leads.", len(qualified))
    return len(qualified)


def main() -> None:
    parser = argparse.ArgumentParser(description="LollicupStore Full B2B Catalog Scraper + Keepa Discovery (v3.2)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=6)
    parser.add_argument("--keepa-pages", type=int, default=3)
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
        catalog_lookup = {r["upc"]: float(r["unit_cost"]) for r in records if r.get("upc")}
        catalog_lookup.update({r["clean_mpn"]: float(r["unit_cost"]) for r in records if r.get("clean_mpn")})

        keepa_leads = run_lollicup_keepa_finder(blocked, catalog_lookup, pages=args.keepa_pages)
        logger.info("LollicupStore v3.2 complete: portal_skus=%d, keepa_leads=%d", len(records), keepa_leads)

        if len(records) > 0 or keepa_leads > 0:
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
