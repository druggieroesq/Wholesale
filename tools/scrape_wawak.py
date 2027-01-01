#!/usr/bin/env python3
"""
tools/scrape_wawak.py (v2.2 — --match-only + JSON Interception + Real UPC/MPN/Brand Extraction)
------------------------------------------------------------------------------------------------
Upgrades in v2.2:
- Adds `--match-only` flag to run `match_catalog_against_candidate_cache()` against existing
  `wawak_normalized.parquet` without needing `RESIDENTIAL_PROXY`.
- Intercepts JSON API responses during Playwright crawl to capture real UPCs/GTINs, MPNs, and brands.
- Checks `data-upc`, `data-gtin`, `data-mpn`, and `data-brand` attributes on HTML cards and falls
  back to regex extraction from card text before using the URL slug/first word.
- Adds `upsert_verified_deal_safe()` preserving terminal/audit statuses.
- Preserves v2.1 Cloudflare proxy gate (`REQUIRES_RESIDENTIAL_PROXY = True`), WAL + 60s busy_timeout,
  word-boundary IP blocklist filtering, canonical parquet export, and SQLite enqueueing.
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

MIN_VERIFIED_VELOCITY = 30
MIN_VERIFIED_NET_PROFIT = 2.50
MIN_VERIFIED_PROFIT_POOL = 100.00
MIN_VERIFIED_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))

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


def extract_upc_from_text(text: str) -> str:
    m = re.search(r"\b(?:UPC|GTIN|EAN|Barcode)\s*[:#]?\s*([0-9][0-9\-\s]{10,16}[0-9])\b", str(text or ""), re.I)
    return normalize_upc(m.group(1)) if m else ""


def extract_mpn_from_text(text: str) -> str:
    m = re.search(r"\b(?:MFR\s*#|Mfr\s*Part\s*#|Part\s*#|MPN|Model\s*#)\s*[:#]?\s*([A-Za-z0-9\-/\.]{3,28})\b", str(text or ""), re.I)
    return m.group(1).strip().upper() if m else ""


def parse_price(text: Any) -> float:
    if isinstance(text, (int, float)):
        return float(text) if float(text) > 0 else 0.0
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


def title_signature(title: str) -> str:
    t = re.sub(r"[^A-Z0-9\s]", " ", clean_title(title).upper())
    stop = {"THE", "AND", "FOR", "WITH", "PACK", "UNIT", "COUNT", "BOX", "QTY", "NEW"}
    tokens = [w for w in t.split() if len(w) >= 3 and w not in stop]
    return " ".join(sorted(tokens[:5]))


def upsert_verified_deal_safe(conn: sqlite3.Connection, row: Dict[str, Any]) -> int:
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


def match_catalog_against_candidate_cache(
    records: List[Dict[str, Any]],
    blocked: Set[str],
) -> List[Dict[str, Any]]:
    if not records or not os.path.exists(DB_PATH):
        return []

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    try:
        cc_rows = cur.execute("""
            SELECT asin, title, brand, upc, mpn, sales_rank, drops_90, monthly_sold,
                   avg90_bb, current_bb, referral_pct, fba_fee, num_sellers, amazon_pack_qty
            FROM candidate_cache
            WHERE current_bb >= 13.5 AND monthly_sold >= ?
        """, (int(MIN_VERIFIED_VELOCITY),)).fetchall()
    except Exception:
        conn.close()
        return []

    by_upc: Dict[str, tuple] = {}
    by_mpn: Dict[str, tuple] = {}
    by_sig: Dict[str, tuple] = {}
    for row in cc_rows:
        u = normalize_upc(row[3])
        if u:
            by_upc[u] = row
        m = re.sub(r"[^A-Z0-9]", "", str(row[4] or "").upper())
        if len(m) >= 5:
            by_mpn[m] = row
        sig = title_signature(row[1])
        if len(sig) >= 12:
            by_sig[sig] = row

    matched_leads: List[Dict[str, Any]] = []
    seen_asins: Set[str] = set()
    now_iso = datetime.now(timezone.utc).isoformat()

    for rec in records:
        u = normalize_upc(rec.get("upc"))
        m = re.sub(r"[^A-Z0-9]", "", str(rec.get("mpn") or "").upper())
        sig = title_signature(rec.get("title", ""))
        cand = by_upc.get(u) or (by_mpn.get(m) if len(m) >= 5 else None) or by_sig.get(sig)
        if not cand:
            continue

        asin, amz_title, brand, amz_upc, amz_mpn, bsr, drops90, vel, a90_bb, curr_bb, ref_pct, fba_fee, sellers, amz_pack = cand
        if asin in seen_asins or is_blocked(brand, blocked):
            continue

        bb = min(float(curr_bb or 0), float(a90_bb or 0)) if float(a90_bb or 0) > 0 else float(curr_bb or 0)
        if bb < 13.5:
            continue

        pack_mult = max(1, int(amz_pack or 1))
        base_cost = float(rec.get("wholesale_cost") or rec.get("unit_cost") or rec.get("pack_price") or 0)
        landed_cogs = round(base_cost * pack_mult, 2)
        if landed_cogs <= 0.05:
            continue

        cogs_ratio = landed_cogs / bb if bb > 0 else 0.0
        r_pct = float(ref_pct or 0.15)
        f_fee = float(fba_fee or 4.50)
        net_profit = round(bb - (bb * r_pct) - f_fee - landed_cogs, 2)
        roi_pct = round((net_profit / max(0.01, landed_cogs)) * 100.0, 1)
        vel_i = int(vel or 0)
        our_share = round(vel_i / float(max(2, int(sellers or 2))), 1)
        your_pool = round(our_share * net_profit, 2)

        if vel_i < int(MIN_VERIFIED_VELOCITY) or net_profit < float(MIN_VERIFIED_NET_PROFIT) or your_pool < float(MIN_VERIFIED_PROFIT_POOL) or roi_pct < 25.0:
            continue

        seen_asins.add(asin)
        final_upc = u or normalize_upc(amz_upc)
        order_tag = "[HAS UPC]" if final_upc else "[ORDER BY MPN]"
        is_exact = bool(u and u in by_upc)

        if cogs_ratio < MIN_VERIFIED_COGS_RATIO:
            status = "QUARANTINED_PACK_CHECK"
            tier = "[QUARANTINED — SUB-15% COGS]"
        else:
            status = "ACTIVE" if (is_exact and roi_pct <= 150.0) else "MANUAL_REVIEW"
            tier = "[VERIFIED WHOLESALE]" if is_exact else "[CATALOG TITLE MATCH]"

        lead = {
            "asin": asin,
            "title": amz_title,
            "brand": norm_brand(brand),
            "vendor": VENDOR_NAME,
            "confidence_tier": tier,
            "mpn": str(rec.get("mpn") or ""),
            "upc": final_upc,
            "wholesale_cost": landed_cogs,
            "buy_box_price": bb,
            "net_profit": net_profit,
            "roi_pct": roi_pct,
            "monthly_velocity": vel_i,
            "monthly_profit_pool": round(vel_i * net_profit, 2),
            "sales_rank": int(bsr or 0),
            "direct_url": str(rec.get("direct_url") or BASE_URL),
            "status": status,
            "notes": f"{order_tag} WAWAK COGS ${landed_cogs:.2f} ({roi_pct:.1f}% ROI) | Your Pool ${your_pool:.2f}/mo | {rec.get('direct_url', BASE_URL)}",
        }
        matched_leads.append(lead)
        upsert_verified_deal_safe(conn, {
            **lead,
            "roi_percent": roi_pct,
            "created_at": now_iso,
            "updated_at": now_iso,
        })

    conn.commit()
    conn.close()
    logger.info("Matched %d WAWAK catalog SKUs directly against candidate_cache.", len(matched_leads))
    return matched_leads


def build_sku_record(
    brand: str,
    sku: str,
    title: str,
    price: float,
    mpn: str = "",
    upc: str = "",
    pack_qty: int = 1,
    direct_url: str = "",
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    mpn_clean_val = str(mpn or sku_clean).strip().upper()
    title_clean = clean_title(title)
    brand_clean = norm_brand(brand) or (norm_brand(title_clean.split()[0]) if title_clean else VENDOR_NAME)
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.25 <= price <= 1500.0):
        return None
    qty = max(1, pack_qty)
    unit_cost = round(price / qty, 4) if qty > 1 else round(price, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_clean_val)
    upc_norm = normalize_upc(upc)
    return {
        "vendor": VENDOR_NAME,
        "brand": brand_clean,
        "sku": sku_clean,
        "mpn": mpn_clean_val,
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


def extract_records_from_json(payload: Any, blocked: Set[str]) -> List[Dict[str, Any]]:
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

        sku_raw = node.get("sku") or node.get("itemNumber") or node.get("productId") or node.get("code")
        title_raw = node.get("name") or node.get("title") or node.get("description")
        price_raw = node.get("price") or node.get("unitPrice") or node.get("salePrice") or node.get("listPrice")
        if sku_raw and title_raw and price_raw is not None:
            price = parse_price(price_raw)
            brand = str(node.get("brand") or node.get("manufacturer") or node.get("brandName") or "").strip()
            mpn = str(node.get("mpn") or node.get("manufacturerPartNumber") or node.get("model") or sku_raw).strip()
            upc = normalize_upc(node.get("upc") or node.get("gtin") or node.get("gtin14") or node.get("ean") or node.get("barcode") or "")
            url_val = str(node.get("url") or node.get("seoUrl") or "").strip()
            direct_url = url_val if url_val.startswith("http") else (urljoin(BASE_URL, url_val) if url_val else "")
            if not is_blocked(brand or str(title_raw).split()[0], blocked):
                rec = build_sku_record(
                    brand=brand,
                    sku=str(sku_raw),
                    mpn=mpn,
                    title=str(title_raw),
                    price=price,
                    upc=upc,
                    direct_url=direct_url,
                )
                if rec:
                    found.append(rec)

        for v in node.values():
            if isinstance(v, (dict, list)):
                _walk(v, depth + 1)

    _walk(payload)
    return found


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
        card_text = card.get_text(" ", strip=True)
        a_el = card.select_one("a[href]")
        href = urljoin(BASE_URL, a_el["href"].split("?")[0]) if a_el and a_el.get("href") else ""
        sku = str(card.get("data-sku") or card.get("data-product-id") or "").strip()
        if not sku and href:
            m = re.search(r"/([A-Za-z0-9_-]{3,20})(?:\.html)?$", href)
            if m:
                sku = m.group(1)
        mpn = str(card.get("data-mpn") or extract_mpn_from_text(card_text) or sku).strip()
        upc = str(card.get("data-upc") or card.get("data-gtin") or extract_upc_from_text(card_text) or "").strip()
        brand_el = card.select_one(".brand, .product-brand, [data-brand]")
        brand = (
            str(card.get("data-brand") or (brand_el.get_text(" ", strip=True) if brand_el else "")).strip()
            or (title.split()[0] if title else "")
        )
        if sku and not is_blocked(brand, blocked):
            rec = build_sku_record(brand=brand, sku=sku, mpn=mpn, title=title, price=price, upc=upc, direct_url=href)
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
            round(float(r.get("wholesale_cost") or r.get("unit_cost") or 0), 4),
            max(1, int(r.get("pack_qty") or 1)),
            str(r.get("direct_url") or "").strip(),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount
    conn.commit()
    conn.close()
    return inserted


def run_scraper(
    max_items: int = 5000,
    max_pages: int = 5,
    run_pipeline: bool = False,
    skip_pipeline: bool = False,
    match_only: bool = False,
) -> int:
    blocked = load_blocked_brands()

    if match_only:
        if not NORM_PQ.exists():
            logger.warning("No existing parquet found at %s for --match-only.", NORM_PQ)
            return 0
        records = pd.read_parquet(NORM_PQ).to_dict(orient="records")
        logger.info("--match-only: Loaded %d existing WAWAK rows; running candidate_cache match...", len(records))
        return len(match_catalog_against_candidate_cache(records, blocked))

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
        records_by_key: Dict[str, Dict[str, Any]] = {}

        def _add_records(items: List[Dict[str, Any]]) -> int:
            added = 0
            for rec in items:
                if len(records_by_key) >= max_items:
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
                "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"],
            }
            if proxy_cfg:
                launch_kwargs["proxy"] = proxy_cfg
                logger.info("Routing WAWAK Chromium through RESIDENTIAL_PROXY (%s)", proxy_cfg["server"])

            browser = p.chromium.launch(**launch_kwargs)
            ctx = browser.new_context(user_agent=USER_AGENT, viewport={"width": 1366, "height": 900}, locale="en-US")
            ctx.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
            page = ctx.new_page()

            def _on_response(resp) -> None:
                try:
                    ct = (resp.headers.get("content-type") or "").lower()
                    if "json" not in ct or resp.status >= 400:
                        return
                    if any(k in resp.url.lower() for k in ("search", "product", "catalog", "sku", "api", "query")):
                        added = _add_records(extract_records_from_json(resp.json(), blocked))
                        if added > 0:
                            logger.info("Intercepted +%d SKUs from WAWAK JSON | total=%d", added, len(records_by_key))
                except Exception:
                    pass

            page.on("response", _on_response)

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
                        added = _add_records(harvest_html(page.content(), blocked))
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
    parser = argparse.ArgumentParser(description="WAWAK Scraper v2.2 (Cloudflare Proxy-Gated + --match-only)")
    parser.add_argument("--max-items", type=int, default=5000)
    parser.add_argument("--max-pages", type=int, default=5)
    parser.add_argument("--run-pipeline", action="store_true")
    parser.add_argument("--skip-pipeline", action="store_true")
    parser.add_argument("--match-only", action="store_true", help="Skip crawl and match existing parquet against candidate_cache")
    args = parser.parse_args()
    run_scraper(
        max_items=args.max_items,
        max_pages=args.max_pages,
        run_pipeline=args.run_pipeline,
        skip_pipeline=args.skip_pipeline,
        match_only=args.match_only,
    )
