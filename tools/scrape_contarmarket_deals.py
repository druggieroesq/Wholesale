#!/usr/bin/env python3
"""
tools/scrape_contarmarket_deals.py (v3.7 — Word-Boundary IP Shield + --run-pipeline Gate + Vendor-First Creds)
----------------------------------------------------------------------------------------------------------------
Upgrades in v3.7:
- Fixes `is_blocked()` to use exact brand or word-boundary regex match on normalized brand only.
- Gates downstream `spapi_upc_matcher.py`, `auto_cross_catalog_matcher_daemon.py`, and
  `push_full_backlog_to_sheet.py` behind explicit `--run-pipeline` flag (prevents Keepa token contention).
- Checks vendor-specific `CONTARMARKET_USER` / `CONTARMARKET_PASS` first before falling back to
  shared `DISTRIBUTOR_USER` / `DISTRIBUTOR_PASS`.
- Guards Parquet merge against legacy rows missing `sku` / `title` columns.
- Preserves v3.6 Shopify `/products.json` discovery, `clean_title()`, 13->12 EAN->UPC normalization,
  `order_method`, canonical CSV/Parquet export, and SQLite `raw_upc` backfill.
"""

import argparse
import fcntl
import html as html_lib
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
from urllib.parse import urlparse

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "CONTARMARKET"
MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ContarmarketScraper: %(message)s",
)
logger = logging.getLogger("ContarmarketScraper")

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

OUT_CSV = INCOMING_DIR / "Contarmarket_Catalog.csv"
INDEXED_CSV = INDEXED_DIR / "Contarmarket_Catalog.csv"
NORM_CSV = INDEXED_DIR / "contarmarket_normalized.csv"
NORM_PQ = INDEXED_DIR / "contarmarket_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path("/tmp/scrape_contarmarket.lock")

BASE_SITE = "https://contarmarket.com"

COLLECTION_HANDLES = [
    "all",
    "grocery",
    "snacks",
    "beverages",
    "household",
    "personal-care",
    "office-supplies",
    "cleaning",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json,text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


def get_distributor_credentials() -> Tuple[str, str]:
    """Vendor-specific CONTARMARKET_USER / PASS first, then shared DISTRIBUTOR_USER / PASS."""
    def first(*names: str) -> str:
        return next((v.strip().strip('"').strip("'") for n in names if (v := os.getenv(n))), "")

    user = first("CONTARMARKET_USER", "CONTARMARKET_EMAIL")
    pwd = first("CONTARMARKET_PASS", "CONTARMARKET_PASSWORD")
    if not (user and pwd):
        user = first("DISTRIBUTOR_USER", "DISTRIBUTOR_EMAIL")
        pwd = first("DISTRIBUTOR_PASS", "DISTRIBUTOR_PASSWORD")
    return user, pwd


def clean_title(text: Any) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    t = html_lib.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def get_playwright_proxy() -> Optional[Dict[str, str]]:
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


def get_requests_proxies() -> Optional[Dict[str, str]]:
    raw = (os.getenv("RESIDENTIAL_PROXY") or os.getenv("PLAYWRIGHT_PROXY") or "").strip()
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


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    """v3.7: Exact brand or word-boundary regex match on normalized brand only."""
    b = norm_brand(brand)
    if not b or b in (VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def normalize_upc(val: Any) -> str:
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:case\s*of|pack\s*of|pk\s*of|box\s*of|cs\s*of|qty)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:cs|case|pk|pack|bx|ct)\b",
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
    inbound_per_unit: float = 0.35,
    direct_url: str = "",
    in_stock: str = "YES",
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    title_clean = clean_title(title)
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= price <= 1500.0):
        return None
    case_qty = parse_pack_qty(title_clean)
    unit_cost = round((price / case_qty) + inbound_per_unit, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", sku_clean)
    upc_norm = normalize_upc(upc)
    return {
        "vendor": VENDOR_NAME,
        "brand": norm_brand(brand),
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
        "in_stock": in_stock,
        "direct_url": direct_url or BASE_SITE,
    }


def login_contarmarket_session(sess: requests.Session) -> requests.Session:
    dist_user, dist_pass = get_distributor_credentials()
    if not dist_user or not dist_pass:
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
            page.goto(f"{BASE_SITE}/account/login", timeout=30000, wait_until="domcontentloaded")
            email_loc = page.locator("input[type='email']:visible, input[name='customer[email]']:visible").first
            pass_loc = page.locator("input[type='password']:visible, input[name='customer[password]']:visible").first
            if email_loc.count() > 0 and pass_loc.count() > 0:
                email_loc.fill(dist_user, timeout=12000)
                pass_loc.fill(dist_pass, timeout=12000)
                page.locator("button[type='submit']:visible, input[type='submit']:visible").first.click(timeout=12000)
                page.wait_for_timeout(4500)
            for c in ctx.cookies():
                sess.cookies.set(c["name"], c["value"], domain=c.get("domain", ".contarmarket.com"))
            browser.close()
            logger.info("Authenticated Contarmarket B2B session for %s.", dist_user)
    except Exception as exc:
        logger.warning("Contarmarket Playwright login fallback (using public catalog): %s", exc)
    return sess


def scrape_shopify_json(
    sess: requests.Session,
    blocked: Set[str],
    max_items: int,
    inbound_per_unit: float,
) -> List[Dict[str, Any]]:
    found: Dict[str, Dict[str, Any]] = {}
    endpoints = [f"{BASE_SITE}/products.json"] + [
        f"{BASE_SITE}/collections/{h}/products.json" for h in COLLECTION_HANDLES
    ]

    for ep in endpoints:
        if max_items > 0 and len(found) >= max_items:
            break
        for page_num in range(1, 41):
            if max_items > 0 and len(found) >= max_items:
                break
            try:
                r = sess.get(f"{ep}?limit=250&page={page_num}", timeout=22)
                if r.status_code != 200 or "application/json" not in (r.headers.get("Content-Type") or ""):
                    break
                products = r.json().get("products") or []
                if not products:
                    break
                for prod in products:
                    brand = str(prod.get("vendor") or "").strip()
                    if not brand or is_blocked(brand, blocked):
                        continue
                    base_title = clean_title(prod.get("title") or "")
                    handle = str(prod.get("handle") or "").strip()
                    prod_url = f"{BASE_SITE}/products/{handle}" if handle else BASE_SITE
                    for var in prod.get("variants") or []:
                        v_title = clean_title(var.get("title") or "")
                        full_title = (
                            base_title if v_title in ("", "Default Title") else f"{base_title} - {v_title}"
                        )
                        try:
                            price = float(str(var.get("price") or 0).replace("$", "").replace(",", ""))
                        except (TypeError, ValueError):
                            price = 0.0
                        sku = str(var.get("sku") or var.get("id") or handle).strip()
                        rec = build_sku_record(
                            brand=brand,
                            sku=sku,
                            title=full_title,
                            price=price,
                            upc=str(var.get("barcode") or ""),
                            inbound_per_unit=inbound_per_unit,
                            direct_url=prod_url,
                            in_stock="YES" if var.get("available", True) else "NO",
                        )
                        if rec:
                            key = f"{rec['sku']}::{rec['title'][:55]}"
                            if key not in found:
                                found[key] = rec
                        if max_items > 0 and len(found) >= max_items:
                            break
                logger.info("Contarmarket %s (p.%d) -> total unique SKUs: %d", ep.replace(BASE_SITE, ""), page_num, len(found))
                if len(products) < 250:
                    break
                time.sleep(0.35)
            except Exception as exc:
                logger.warning("Contarmarket JSON notice on %s p.%d: %s", ep, page_num, exc)
                break

    return list(found.values())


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
        logger.info("Backfilled %d missing raw_upc values into existing Contarmarket queue rows.", backfilled_upcs)
    return inserted


def run_contarmarket_ingestion(
    max_items: int = 15000,
    inbound_per_unit: float = 0.35,
    skip_pipeline: bool = False,
    run_pipeline: bool = False,
) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ContarmarketScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        blocked = load_blocked_brands()
        sess = requests.Session()
        sess.headers.update(HEADERS)
        req_proxies = get_requests_proxies()
        if req_proxies:
            sess.proxies.update(req_proxies)
        sess = login_contarmarket_session(sess)

        records = scrape_shopify_json(sess, blocked=blocked, max_items=max_items, inbound_per_unit=inbound_per_unit)
        if not records:
            logger.warning("No Contarmarket SKUs harvested; keeping existing catalog files intact.")
            return 0

        df_new = pd.DataFrame(records)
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

        enq = enqueue_to_sqlite(records)
        has_any_upc = any(bool(r.get("upc")) for r in records)
        logger.info(
            "Saved %d Contarmarket SKUs -> %s & %s (enqueued %d into SQLite queue | has_upcs=%s).",
            len(df), INDEXED_CSV, NORM_PQ, enq, has_any_upc,
        )

        if run_pipeline and not skip_pipeline and len(records) > 0:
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

        return len(df)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Contarmarket Wholesale Catalog Scraper (v3.7)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--inbound-per-unit", type=float, default=0.35)
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip matcher & sheet sync)")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and sheet backlog push")
    args = parser.parse_args()
    run_contarmarket_ingestion(
        max_items=args.max_items,
        inbound_per_unit=args.inbound_per_unit,
        skip_pipeline=args.skip_pipeline,
        run_pipeline=args.run_pipeline,
    )
