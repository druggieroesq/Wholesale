#!/usr/bin/env python3
"""
tools/scrape_wawak.py (v2.1 — Cloudflare Proxy Gate + Playwright Harvester)
---------------------------------------------------------------------------
Upgrades in v2.1:
- Sets `REQUIRES_RESIDENTIAL_PROXY = True` by default because wawak.com sits behind
  Cloudflare (`HTTP 403` / "Just a moment...") on datacenter IPs.
- Safely skips with exit code 0 when `RESIDENTIAL_PROXY` is unset (unless
  `FORCE_NO_PROXY_SCRAPE=1` is passed).
- Uses `load_dotenv(ROOT_DIR / ".env", override=False)`, WAL + 60s `busy_timeout`,
  word-boundary IP blocklist filtering, canonical `wawak_normalized.parquet` export,
  and SQLite `catalog_ingest_queue` enqueueing.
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
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus, urljoin, urlparse

import pandas as pd
from bs4 import BeautifulSoup
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

try:
    from tools.keepa_priority import yield_if_catalog_priority
except Exception:
    def yield_if_catalog_priority(_logger=None):
        return None

VENDOR_NAME = "WAWAK"
VENDOR_PREFIX = "WAWAK"
BASE_URL = "https://www.wawak.com"
LOGIN_URL = f"{BASE_URL}/account/login"
REQUIRES_RESIDENTIAL_PROXY = True
CATALOG_FILENAME = "WAWAK_Catalog.csv"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WAWAKScraper: %(message)s",
)
logger = logging.getLogger("WAWAKScraper")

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

OUT_CSV = INCOMING_DIR / CATALOG_FILENAME
INDEXED_CSV = INDEXED_DIR / CATALOG_FILENAME
NORM_CSV = INDEXED_DIR / f"{VENDOR_PREFIX.lower()}_normalized.csv"
NORM_PQ = INDEXED_DIR / f"{VENDOR_PREFIX.lower()}_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path("/tmp/scrape_wawak.lock")

SEARCH_TERMS = [
    "thread", "zipper", "needles", "scissors", "shears", "buttons",
    "elastic", "interfacing", "bobbins", "pins", "chalk", "tape",
    "velcro", "snaps", "hooks", "rivets", "steam", "iron",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def get_playwright_proxy() -> Optional[Dict[str, str]]:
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
    cfg: Dict[str, str] = {"server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}"}
    if parsed.username and parsed.password:
        cfg["username"] = parsed.username
        cfg["password"] = parsed.password
    return cfg


def clean_title(text: Any) -> str:
    t = html.unescape(str(text or ""))
    return re.sub(r"\s+", " ", t).strip()


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_upc(val: Any) -> str:
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def parse_price(text: Any) -> float:
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(text or ""))
    try:
        return float(m.group(1).replace(",", "")) if m else 0.0
    except ValueError:
        return 0.0


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_BLOCKLIST_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                blocked |= {norm_brand(b) for b in raw if isinstance(b, str) and b.strip()}
            elif isinstance(raw, dict):
                blocked |= {norm_brand(b) for b in raw.get("permanent_blocks", []) if isinstance(b, str) and b.strip()}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry.strip():
                        blocked.add(norm_brand(entry))
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        b = norm_brand(entry.get("brand", ""))
                        if b:
                            blocked.add(b)
        except Exception:
            pass
    return {b for b in blocked if b}


def is_blocked(brand: str, blocked: Set[str]) -> bool:
    b = norm_brand(brand)
    if not b or b in (VENDOR_NAME, "UNKNOWN", "GENERIC", "NA") or b in blocked:
        return True
    return any(
        len(blk) >= 4 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def build_sku_record(
    brand: str,
    sku: str,
    title: str,
    price: float,
    upc: str = "",
    pack_qty: int = 1,
    direct_url: str = "",
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    title_clean = clean_title(title)
    brand_clean = norm_brand(brand) or (norm_brand(title_clean.split()[0]) if title_clean else VENDOR_NAME)
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.25 <= price <= 1500.0):
        return None
    qty = max(1, pack_qty)
    unit_cost = round(price / qty, 4) if qty > 1 else round(price, 4)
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
        "pack_qty": qty,
        "case_qty": qty,
        "in_stock": "YES",
        "direct_url": direct_url or f"{BASE_URL}/search?q={quote_plus(sku_clean)}",
    }


def harvest_html(html_doc: str, blocked: Set[str]) -> List[Dict[str, Any]]:
    soup = BeautifulSoup(html_doc, "html.parser")
    found: List[Dict[str, Any]] = []
    for card in soup.select(".product-card, .product-tile, [data-sku], [data-product-id], article"):
        t_el = card.select_one("h2, h3, .product-title, .product-name, a[title]")
        p_el = card.select_one(".price, [class*='price'], [data-price]")
        if not t_el or not p_el:
            continue
        title = clean_title(t_el.get_text(" ", strip=True))
        price = parse_price(p_el.get_text(" ", strip=True))
        a_el = card.select_one("a[href]")
        href = urljoin(BASE_URL, a_el["href"].split("?")[0]) if a_el and a_el.get("href") else ""
        sku = str(card.get("data-sku") or card.get("data-product-id") or "").strip()
        if not sku and href:
            m = re.search(r"/([A-Za-z0-9_-]{3,20})(?:\.html)?$", href)
            if m:
                sku = m.group(1)
        brand = title.split()[0] if title else ""
        if sku and not is_blocked(brand, blocked):
            rec = build_sku_record(brand=brand, sku=sku, title=title, price=price, direct_url=href)
            if rec:
                found.append(rec)
    return found


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    if not records or not os.path.exists(DB_PATH):
        return 0
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()
    now_iso = datetime.now(timezone.utc).isoformat()
    inserted = 0
    for r in records:
        mpn = str(r.get("mpn") or r.get("sku") or "").strip().upper()
        raw_upc = normalize_upc(r.get("upc"))
        gtin14 = raw_upc.zfill(14) if raw_upc else (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue
        cur.execute("""
            INSERT INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
            ON CONFLICT(vendor, gtin14) DO UPDATE SET
                wholesale_cost = excluded.wholesale_cost,
                pack_qty = excluded.pack_qty,
                title = excluded.title,
                direct_url = excluded.direct_url,
                updated_at = excluded.updated_at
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
    conn.commit()
    conn.close()
    return inserted


def run_scraper(max_items: int = 5000, max_pages: int = 5, run_pipeline: bool = False, skip_pipeline: bool = False) -> int:
    proxy_cfg = get_playwright_proxy()
    if REQUIRES_RESIDENTIAL_PROXY and not proxy_cfg and os.getenv("FORCE_NO_PROXY_SCRAPE", "0") != "1":
        logger.info(
            "Skipping WAWAK Playwright crawl: RESIDENTIAL_PROXY is not set "
            "(Cloudflare returns HTTP 403 on datacenter IP)."
        )
        return 0

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WAWAKScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        blocked = load_blocked_brands()
        records_by_key: Dict[str, Dict[str, Any]] = {}

        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            launch_kwargs: Dict[str, Any] = {
                "headless": True,
                "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"],
            }
            if proxy_cfg:
                launch_kwargs["proxy"] = proxy_cfg
                logger.info("Routing WAWAK Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

            browser = p.chromium.launch(**launch_kwargs)
            ctx = browser.new_context(user_agent=USER_AGENT, viewport={"width": 1366, "height": 900}, locale="en-US")
            ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
            page = ctx.new_page()

            for term in SEARCH_TERMS:
                if len(records_by_key) >= max_items:
                    break
                for pg in range(1, max_pages + 1):
                    if len(records_by_key) >= max_items:
                        break
                    url = f"{BASE_URL}/search?q={quote_plus(term)}&page={pg}"
                    try:
                        resp = page.goto(url, timeout=25000, wait_until="domcontentloaded")
                        if not resp or resp.status >= 400:
                            break
                        page.wait_for_timeout(1500)
                        items = harvest_html(page.content(), blocked)
                        added = 0
                        for rec in items:
                            k = f"{rec['sku']}::{rec['title'][:60]}"
                            if k not in records_by_key:
                                records_by_key[k] = rec
                                added += 1
                        if added == 0 and pg > 1:
                            break
                    except Exception as exc:
                        logger.warning("Navigation error on %s: %s", url, exc)
                        break
            browser.close()

        rows = list(records_by_key.values())[:max_items]
        if not rows:
            logger.warning("No valid IP-clean SKUs harvested for WAWAK.")
            return 0

        df = pd.DataFrame(rows).drop_duplicates(subset=["mpn_clean", "title"], keep="first")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        df.to_parquet(NORM_PQ, index=False)

        enq = enqueue_to_sqlite(df.to_dict(orient="records"))
        logger.info("Saved %d WAWAK SKUs -> %s (enqueued %d into SQLite).", len(df), NORM_PQ, enq)

        if run_pipeline and not skip_pipeline:
            cmd = [sys.executable, str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"]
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
    parser = argparse.ArgumentParser(description="WAWAK Scraper v2.1 (Cloudflare Proxy-Gated)")
    parser.add_argument("--max-items", type=int, default=5000)
    parser.add_argument("--max-pages", type=int, default=5)
    parser.add_argument("--run-pipeline", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true")
    args = parser.parse_args()
    run_scraper(
        max_items=args.max_items,
        max_pages=args.max_pages,
        run_pipeline=args.run_pipeline,
        skip_pipeline=args.skip_pipeline,
    )
