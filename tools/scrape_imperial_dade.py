#!/usr/bin/env python3
"""
tools/scrape_imperial_dade.py (v3.6 — MPN-First + SQLite Enqueue + Smart SP-API Hook + No Dup Parquet)
------------------------------------------------------------------------------------------------------
Direct JSON API scraper for Imperial Brady (https://www.imperialbrady.com, formerly
imperialdade.com).

Key Features:
- Uses the live L1/L2 navigation API (api.imperialbrady.com/product/api/v1/navigation)
  to discover real category IDs and URLs dynamically.
- Authenticates through the homepage "Sign in" modal -> POST /authentication using
  IMPERIAL_USER / IMPERIAL_PASS (with DISTRIBUTOR_USER / DISTRIBUTOR_PASS fallback).
- Fails safely on HTTP 401 (e.g., pending account approval) without overwriting any
  existing catalog files.
- Policy aligned with v3.3 matcher & v20.86 sheet pusher:
  * UPC is a BONUS (`HAS_UPC`), NOT a requirement — rows pass via MPN/SKU (`ORDER_BY_MPN`).
- Ingest Hygiene: `clean_title()` (`html.unescape()` + shipping-warning strip), 13->12 EAN->UPC
  normalization, and `raw_upc` backfill in SQLite `catalog_ingest_queue`.
- Exports canonical `Imperial_Dade_Catalog.csv` and `indexed/imperial_dade_normalized.csv/.parquet`
  (no longer writes duplicate `imperial_normalized.*`).
- Smart SP-API hook: only triggers `spapi_upc_matcher.py` when UPCs actually exist, then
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
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from urllib.parse import urljoin, urlparse

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

VENDOR_NAME = "IMPERIAL DADE"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ImperialBradyScraper: %(message)s",
)
logger = logging.getLogger("ImperialBradyScraper")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
INCOMING_DIR.mkdir(parents=True, exist_ok=True)
INDEXED_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://www.imperialbrady.com"
API_BASE = "https://api.imperialbrady.com"
NAV_API_URL = (
    f"{API_BASE}/product/api/v1/navigation"
    "?action=L1L2CatNav&catalogIds=&accountId=__UNAUTH__&categoryId=&loggedIn=false"
)
SCRAPER_LOCK = Path("/tmp/scrape_imperial_dade.lock")

IMPERIAL_USER = (os.getenv("IMPERIAL_USER") or os.getenv("DISTRIBUTOR_USER") or "").strip()
IMPERIAL_PASS = (os.getenv("IMPERIAL_PASS") or os.getenv("DISTRIBUTOR_PASS") or "").strip()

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
    """Parse RESIDENTIAL_PROXY or PLAYWRIGHT_PROXY into Playwright's proxy dict."""
    raw = (os.getenv("RESIDENTIAL_PROXY") or os.getenv("PLAYWRIGHT_PROXY") or "").strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"http://{raw}"
    parsed = urlparse(raw)
    if not parsed.hostname or not parsed.port:
        logger.warning("Invalid proxy format (expected http://[user:pass@]host:port): %s", raw)
        return None
    cfg: Dict[str, str] = {"server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}"}
    if parsed.username and parsed.password:
        cfg["username"] = parsed.username
        cfg["password"] = parsed.password
    return cfg


def load_blocked_brands() -> Set[str]:
    """Load PERMANENT_BLOCK brands supporting both list and dict JSON schemas."""
    blocked: Set[str] = set()
    for base in (DATA_DIR, ROOT_DIR / "data"):
        for fname in ("ip_blocklist.json", "ip_blacklist.json"):
            p = base / fname
            if not p.exists():
                continue
            try:
                raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
                if isinstance(raw, list):
                    for item in raw:
                        if isinstance(item, str) and item.strip():
                            blocked.add(item.strip().upper())
                        elif isinstance(item, dict) and item.get("brand"):
                            if str(item.get("status", "PERMANENT_BLOCK")).upper() == "PERMANENT_BLOCK":
                                blocked.add(str(item["brand"]).strip().upper())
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
    logger.info("Loaded %d PERMANENT_BLOCK brands.", len(blocked))
    return blocked


def is_blocked(brand: str, title: str, blocked: Set[str]) -> bool:
    b_up = (brand or "").strip().upper()
    t_up = (title or "").strip().upper()
    if not b_up or b_up in (VENDOR_NAME, "IMPERIAL BRADY", "UNKNOWN", "GENERIC") or b_up in blocked:
        return True
    return any(b and len(b) >= 4 and (b == b_up or b in t_up) for b in blocked)


def normalize_upc(val: Any) -> str:
    """Normalize barcode digits to 12-digit UPC-A (stripping leading 0 on 13-digit GTIN)."""
    d = re.sub(r"\D", "", str(val or ""))
    if len(d) == 11:
        d = "0" + d
    elif len(d) == 13 and d.startswith("0"):
        d = d[1:]
    return d if len(d) in (12, 13, 14) and len(set(d)) > 1 else ""


def parse_price(val: Any) -> float:
    if isinstance(val, (int, float)):
        return float(val) if float(val) > 0 else 0.0
    if isinstance(val, dict):
        for k in (
            "customerPrice",
            "contractPrice",
            "yourPrice",
            "unitPrice",
            "listPrice",
            "price",
            "value",
            "amount",
        ):
            if val.get(k) is not None:
                parsed = parse_price(val[k])
                if parsed > 0:
                    return parsed
    m = re.search(r"\$?\s*([\d,]+(?:\.\d{1,2})?)", str(val or ""))
    try:
        return float(m.group(1).replace(",", "")) if m else 0.0
    except ValueError:
        return 0.0


def parse_pack_qty(text: str) -> int:
    m = re.search(
        r"(?:case\s*of|pack\s*of|pk\s*of|box\s*of|cs\s*of|qty)\s*:?\s*(\d+)"
        r"|\b(\d+)[-\s]?(?:cs|case|pk|pack|bx|ct)\b",
        str(text or ""),
        re.I,
    )
    if m:
        val = int(m.group(1) or m.group(2) or 1)
        if 2 <= val <= 1000:
            return val
    return 1


def fetch_categories() -> List[Dict[str, str]]:
    """Fetch live L1 categories from api.imperialbrady.com with static fallback."""
    try:
        r = requests.get(NAV_API_URL, headers={"User-Agent": USER_AGENT}, timeout=15)
        r.raise_for_status()
        cats = [
            {"id": str(item["id"]), "name": str(item.get("name") or ""), "path": str(item["path"])}
            for item in r.json()
            if isinstance(item, dict) and item.get("id") and item.get("path")
        ]
        if cats:
            logger.info("Loaded %d live L1 categories from api.imperialbrady.com.", len(cats))
            return cats
    except Exception as exc:
        logger.warning("Category API fallback (%s)", exc)

    return [
        {"id": "WCL1001", "name": "Foodservice", "path": "/catalog/foodservice?cid=WCL1001"},
        {"id": "WCL1002", "name": "Janitorial & Sanitation", "path": "/catalog/janitorial-sanitation?cid=WCL1002"},
        {"id": "WCL1005", "name": "Personal Protection & Safety", "path": "/catalog/personal-protection-safety?cid=WCL1005"},
        {"id": "WCL1008", "name": "Packaging", "path": "/catalog/packaging?cid=WCL1008"},
    ]


def extract_records_from_json(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
    """Recursively extract priced product records from Imperial Brady JSON responses."""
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

        sku_raw = node.get("sku") or node.get("itemNumber") or node.get("productCode") or node.get("id")
        mpn_raw = node.get("mfr") or node.get("manufacturerPartNumber") or node.get("mpn") or sku_raw
        title_raw = (
            node.get("name")
            or node.get("description")
            or node.get("shortDescription")
            or node.get("title")
        )
        price_raw = (
            node.get("customerPrice")
            or node.get("contractPrice")
            or node.get("yourPrice")
            or node.get("unitPrice")
            or node.get("listPrice")
            or node.get("price")
            or node.get("pricing")
        )

        if sku_raw and title_raw and price_raw is not None:
            price = parse_price(price_raw)
            title = clean_title(title_raw)
            brand = str(node.get("brand") or node.get("brandName") or node.get("manufacturer") or "").strip()
            if 0.25 <= price <= 1500.0 and not is_blocked(brand, title, blocked):
                sku = str(sku_raw).strip().upper()
                mpn = str(mpn_raw or sku).strip().upper()
                mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn)
                upc_norm = normalize_upc(node.get("upc") or node.get("gtin") or node.get("gtin14") or "")
                try:
                    case_qty = max(
                        1,
                        int(float(node.get("packageQuantity") or node.get("caseQty") or node.get("packQty") or 0)),
                    )
                except Exception:
                    case_qty = parse_pack_qty(title)
                unit_cost = round(price / case_qty, 4) if case_qty > 1 else round(price, 4)
                pdp = str(node.get("url") or f"/catalog/product-detail/{sku}").strip()
                found.append({
                    "vendor": VENDOR_NAME,
                    "brand": brand,
                    "sku": sku,
                    "mpn": mpn,
                    "mpn_clean": mpn_alnum,
                    "clean_mpn": mpn_alnum,
                    "upc": upc_norm,
                    "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
                    "gtin14": upc_norm.zfill(14) if upc_norm else "",
                    "order_method": "HAS_UPC" if upc_norm else "ORDER_BY_MPN",
                    "title": title[:180],
                    "unit_cost": unit_cost,
                    "wholesale_cost": unit_cost,
                    "pack_price": round(price, 4),
                    "pack_qty": case_qty,
                    "case_qty": case_qty,
                    "in_stock": "YES",
                    "direct_url": pdp if pdp.startswith("http") else urljoin(BASE_URL, pdp),
                })

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return found


def enqueue_to_sqlite(records: List[Dict[str, Any]]) -> int:
    """Enqueues harvested Imperial Dade SKUs into SQLite `catalog_ingest_queue` with raw_upc backfill."""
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
        logger.info("Backfilled %d missing raw_upc values into existing Imperial Dade queue rows.", backfilled_upcs)
    return inserted


def save_catalog(rows: List[Dict[str, Any]]) -> None:
    """Merge and save normalized Imperial Brady SKUs to incoming/ and indexed/."""
    if not rows:
        logger.warning("No Imperial Brady rows extracted; keeping existing catalog files intact.")
        return

    df_new = pd.DataFrame(rows)
    dfs = [df_new]
    pq_path = INDEXED_DIR / "imperial_dade_normalized.parquet"
    if pq_path.exists():
        try:
            dfs.append(pd.read_parquet(pq_path))
        except Exception:
            pass

    df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["sku", "title"], keep="first")
    for p in (
        INCOMING_DIR / "Imperial_Dade_Catalog.csv",
        INDEXED_DIR / "Imperial_Dade_Catalog.csv",
        INDEXED_DIR / "imperial_dade_normalized.csv",
    ):
        df.to_csv(p, index=False)
    try:
        df.to_parquet(pq_path, index=False)
    except Exception:
        pass
    enq = enqueue_to_sqlite(rows)
    logger.info("Saved %d clean Imperial Brady SKUs to incoming/ and indexed/ (enqueued %d into SQLite queue).", len(df), enq)


def authenticate_modal(page) -> bool:
    """Open the homepage Sign in modal and submit credentials to POST /authentication."""
    if not IMPERIAL_USER or not IMPERIAL_PASS:
        logger.error("IMPERIAL_USER / IMPERIAL_PASS not set in .env.")
        return False

    auth_status: List[int] = []

    def _on_auth(resp) -> None:
        if "/authentication" in resp.url and resp.request.method == "POST":
            auth_status.append(resp.status)

    page.on("response", _on_auth)
    logger.info("Opening %s and triggering Sign in modal for %s...", BASE_URL, IMPERIAL_USER)
    page.goto(BASE_URL, timeout=30000, wait_until="domcontentloaded")
    page.wait_for_timeout(2000)

    page.get_by_role("button", name="Sign in").first.click()
    page.wait_for_timeout(1500)

    user_el = page.locator("input[name='username']").first
    pass_el = page.locator("input[name='password']").first
    if user_el.count() == 0 or pass_el.count() == 0:
        logger.error("Sign in modal inputs (username/password) not found.")
        page.remove_listener("response", _on_auth)
        return False

    user_el.fill(IMPERIAL_USER)
    pass_el.fill(IMPERIAL_PASS)
    pass_el.press("Enter")
    page.wait_for_timeout(4500)
    page.remove_listener("response", _on_auth)

    if auth_status and auth_status[-1] == 200:
        logger.info("Imperial Brady authentication succeeded (HTTP 200).")
        return True

    logger.warning(
        "Imperial Brady auth failed (status=%s). Account may still be pending approval.",
        auth_status,
    )
    return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Imperial Brady Modal-Auth API Scraper (v3.6)")
    parser.add_argument("--max-items", type=int, default=15000)
    parser.add_argument("--max-pages", type=int, default=5)
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape/enqueue (skip matcher & sheet sync)")
    args = parser.parse_args()

    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ImperialBradyScraper instance is active; skipping.")
        lock_fp.close()
        return

    try:
        blocked = load_blocked_brands()
        categories = fetch_categories()
        records_by_key: Dict[str, Dict[str, Any]] = {}

        def _add(items: List[Dict[str, Any]]) -> int:
            added = 0
            for rec in items:
                if len(records_by_key) >= args.max_items:
                    break
                k = f"{rec['sku']}::{rec['title'][:60]}"
                if k not in records_by_key:
                    records_by_key[k] = rec
                    added += 1
            return added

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
            ctx = browser.new_context(
                user_agent=USER_AGENT,
                viewport={"width": 1366, "height": 900},
                ignore_https_errors=True,
            )
            page = ctx.new_page()

            if not authenticate_modal(page):
                logger.info("Holding scraper until Imperial Brady credentials are approved. Exiting cleanly.")
                browser.close()
                return

            def _on_response(resp) -> None:
                try:
                    if "api.imperialbrady.com" not in resp.url or resp.status != 200:
                        return
                    ct = (resp.headers.get("content-type") or "").lower()
                    if "json" not in ct:
                        return
                    added = _add(extract_records_from_json(resp.json(), blocked))
                    if added > 0:
                        logger.info(
                            "Intercepted +%d Imperial Brady SKUs from %s | total=%d",
                            added,
                            resp.url.split("?")[0],
                            len(records_by_key),
                        )
                except Exception:
                    pass

            page.on("response", _on_response)

            for cat in categories:
                if len(records_by_key) >= args.max_items:
                    break
                for pg in range(1, args.max_pages + 1):
                    if len(records_by_key) >= args.max_items:
                        break
                    url = urljoin(BASE_URL, cat["path"])
                    if pg > 1:
                        sep = "&" if "?" in url else "?"
                        url = f"{url}{sep}page={pg}"
                    try:
                        page.goto(url, timeout=30000, wait_until="domcontentloaded")
                        page.wait_for_timeout(2500)
                        logger.info(
                            "Visited '%s' (%s) p%d | total=%d",
                            cat["name"],
                            cat["id"],
                            pg,
                            len(records_by_key),
                        )
                    except Exception as exc:
                        logger.warning("Category '%s' p%d error: %s", cat["name"], pg, exc)
                        break

            browser.close()

        rows = list(records_by_key.values())[: args.max_items]
        save_catalog(rows)
        has_any_upc = any(bool(r.get("upc")) for r in rows)
        logger.info("Imperial Brady v3.6 complete: clean_portal_skus=%d, has_upcs=%s", len(rows), has_any_upc)

        if rows and not args.skip_pipeline:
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
                [
                    sys.executable,
                    str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"),
                    "--batch-size",
                    "75",
                    "--max-modeled",
                    "10500",
                ],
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
