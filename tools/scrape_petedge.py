#!/usr/bin/env python3
"""
tools/scrape_petedge.py (v4.4 — Full Empty-Search Magento 2 GraphQL Pagination)
-------------------------------------------------------------------------------
Upgrades in v4.4:
- Paginates `products(search: "")` directly (pageSize=100) to capture the full live
  PetEdge catalog (~2,122 SKUs) instead of stopping at the 24 hardcoded search terms.
- Automatically falls back to `FALLBACK_SEARCH_TERMS` if the empty-search query
  returns 0 items or fails.
- Preserves v4.3 safeguards: safe `ON CONFLICT(asin) DO UPDATE` on `verified_deals`,
  explicit `--run-pipeline` gate, word-boundary IP blocklist filtering, and
  per-unit cost storage in `unit_cost` & `wholesale_cost`.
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
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

VENDOR_NAME = "PETEDGE"
VENDOR_DISPLAY = "PetEdge"
VENDOR_PREFIX = "PETEDGE"
BASE_URL = "https://www.petedge.com"
GRAPHQL_URL = f"{BASE_URL}/graphql"
CATALOG_FILENAME = "PetEdge_Catalog.csv"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] PetEdgeScraper: %(message)s",
)
logger = logging.getLogger("PetEdgeScraper")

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
NORM_CSV = INDEXED_DIR / "petedge_normalized.csv"
NORM_PQ = INDEXED_DIR / "petedge_normalized.parquet"
IP_BLOCKLIST_FILE = DATA_DIR / "ip_blocklist.json"
SCRAPER_LOCK = Path("/tmp/scrape_petedge.lock")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Content-Type": "application/json",
    "Accept": "application/json",
}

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

FALLBACK_SEARCH_TERMS: List[str] = [
    "shampoo", "conditioner", "clipper", "blade", "shears", "brush", "comb",
    "collar", "leash", "toy", "crate", "grooming", "dryer", "table", "bowl",
    "treat", "bed", "flea", "ear", "nail", "dental", "wipes", "towel", "smock",
]


def clean_title(text: Any) -> str:
    t = html.unescape(str(text or ""))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def clean_mpn(mpn: str, title: str = "") -> str:
    if title:
        m_title = re.search(r"\(([A-Za-z0-9\-]{3,20})\)\s*$", str(title).strip())
        if m_title:
            extracted = re.sub(r"[^A-Za-z0-9]", "", m_title.group(1)).upper()
            is_size = re.fullmatch(
                r"(?:PACK|PK|SET|CASE|BOX)(?:OF)?\d+|\d+(?:PACK|PK|CT|COUNT|PCS|PC|OZ|LBS?|ML|MM|CM|IN|FT|GAL|V|W)",
                extracted,
            )
            if any(c.isdigit() for c in extracted) and not is_size:
                return extracted
    return str(mpn or "").strip().upper()


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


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
    b = norm_brand(brand)
    if not b or b in ("UNKNOWN", "GENERIC", "NA"):
        return False
    if b in blocked:
        return True
    return any(
        len(blk) >= 5 and (b == blk or re.search(rf"\b{re.escape(blk)}\b", b))
        for blk in blocked
    )


def guess_brand_from_title(title: str) -> str:
    words = clean_title(title).split()
    return norm_brand(" ".join(words[:2])) if len(words) >= 2 else (norm_brand(words[0]) if words else VENDOR_NAME)


def build_sku_record(
    brand: str,
    sku: str,
    mpn: str,
    title: str,
    raw_price: float,
    upc: str = "",
    pack_qty: int = 1,
    inbound_per_unit: float = 0.35,
    direct_url: str = "",
    in_stock: str = "YES",
    price_basis: str = "unit",
) -> Optional[Dict[str, Any]]:
    sku_clean = str(sku or "").strip().upper()
    title_clean = clean_title(title)
    mpn_clean_raw = clean_mpn(mpn or sku_clean, title=title_clean)
    brand_clean = norm_brand(brand) or guess_brand_from_title(title_clean)
    if len(sku_clean) < 2 or len(title_clean) < 4 or not (0.50 <= raw_price <= 1500.0):
        return None
    if price_basis == "case" and pack_qty < 2:
        return None
    qty = max(1, pack_qty)
    unit_cogs = round((raw_price / qty if price_basis == "case" else raw_price) + inbound_per_unit, 4)
    mpn_alnum = re.sub(r"[^A-Z0-9]", "", mpn_clean_raw)
    upc_norm = normalize_upc(upc)
    order_method = "HAS_UPC" if upc_norm else "ORDER_BY_MPN"

    return {
        "vendor": VENDOR_NAME,
        "brand": brand_clean,
        "sku": sku_clean,
        "mpn": mpn_clean_raw,
        "mpn_clean": mpn_alnum,
        "clean_mpn": mpn_alnum,
        "upc": upc_norm,
        "upc_gtin14": upc_norm.zfill(14) if upc_norm else "",
        "gtin14": upc_norm.zfill(14) if upc_norm else "",
        "order_method": order_method,
        "title": title_clean[:180],
        "unit_cost": unit_cogs,
        "wholesale_cost": unit_cogs,
        "case_cost": round(raw_price, 2),
        "pack_qty": qty,
        "case_qty": qty,
        "in_stock": in_stock,
        "direct_url": direct_url or BASE_URL,
    }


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
    for r in records:
        mpn = clean_mpn(str(r.get("mpn") or "").strip().upper(), title=str(r.get("title") or ""))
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


def _gql_post(session: requests.Session, query: str, variables: Optional[dict] = None) -> Optional[dict]:
    try:
        payload: Dict[str, Any] = {"query": query}
        if variables:
            payload["variables"] = variables
        resp = session.post(GRAPHQL_URL, json=payload, timeout=30)
        if resp.status_code != 200:
            logger.warning("GraphQL HTTP %d: %s", resp.status_code, resp.text[:200])
            return None
        data = resp.json()
        if data.get("errors"):
            logger.debug("GraphQL errors: %s", data["errors"][:1])
        return data.get("data")
    except Exception as exc:
        logger.warning("GraphQL request error: %s", exc)
        return None


def _parse_gql_item(item: dict, blocked: Set[str], inbound_per_unit: float) -> Optional[Dict[str, Any]]:
    sku = str(item.get("sku") or "").strip()
    name = str(item.get("name") or "").strip()
    url_key = str(item.get("url_key") or "").strip()
    url_suffix = str(item.get("url_suffix") or "").strip()
    direct_url = f"{BASE_URL}/{url_key}{url_suffix}" if url_key else BASE_URL

    price_range = (item.get("price_range") or {}).get("minimum_price") or {}
    final_price = (price_range.get("final_price") or {}).get("value")
    if final_price is None:
        return None
    try:
        price = float(final_price)
    except (TypeError, ValueError):
        return None

    stock_status = str(item.get("stock_status") or "").upper()
    in_stock = "YES" if stock_status in ("IN_STOCK", "") else "NO"

    brand = guess_brand_from_title(name)
    if is_blocked(brand, blocked):
        return None

    return build_sku_record(
        brand=brand,
        sku=sku,
        mpn=sku,
        title=name,
        raw_price=price,
        upc="",
        pack_qty=1,
        inbound_per_unit=inbound_per_unit,
        direct_url=direct_url,
        in_stock=in_stock,
        price_basis="unit",
    )


def harvest_magento_graphql(blocked: Set[str], max_items: int = 0, inbound_per_unit: float = 0.35) -> List[Dict[str, Any]]:
    session = requests.Session()
    session.headers.update(HEADERS)
    seen_skus: Set[str] = set()
    records: List[Dict[str, Any]] = []

    product_fields = """
      total_count
      page_info { current_page total_pages }
      items {
        sku
        name
        url_key
        url_suffix
        stock_status
        price_range { minimum_price { final_price { value currency } } }
      }
    """

    query_by_search = f"""
    query($search: String!, $page: Int!, $pageSize: Int!) {{
      products(search: $search, currentPage: $page, pageSize: $pageSize) {{
        {product_fields}
      }}
    }}
    """

    # Primary pass: empty-search full catalog pagination (captures all ~2,122 SKUs)
    def _run_search(term: str, page_size: int = 100) -> bool:
        page = 1
        got_any = False
        label = term if term else "<FULL_CATALOG>"
        while True:
            data = _gql_post(session, query_by_search, {"search": term, "page": page, "pageSize": page_size})
            prods = (data or {}).get("products") or {}
            items = prods.get("items") or []
            if not items:
                break
            got_any = True
            for item in items:
                sku = str(item.get("sku") or "").strip().upper()
                if not sku or sku in seen_skus:
                    continue
                rec = _parse_gql_item(item, blocked, inbound_per_unit)
                if rec:
                    seen_skus.add(sku)
                    records.append(rec)
                    if max_items > 0 and len(records) >= max_items:
                        logger.info("Reached --max-items=%d; stopping harvest.", max_items)
                        return True

            page_info = prods.get("page_info") or {}
            total_pages = int(page_info.get("total_pages") or 1)
            total_count = int(prods.get("total_count") or 0)
            logger.info(
                "Query '%s' p.%d/%d (total_count=%d) | harvested=%s",
                label, page, total_pages, total_count, f"{len(records):,}",
            )
            if page >= total_pages:
                break
            page += 1
            time.sleep(0.35)
        return got_any

    if _run_search("", page_size=100):
        return records

    logger.warning("Empty-search pagination returned 0 items; falling back to keyword search terms...")
    for term in FALLBACK_SEARCH_TERMS:
        _run_search(term, page_size=50)
        if max_items > 0 and len(records) >= max_items:
            break
        time.sleep(0.3)

    return records


def run_ingestion(
    max_items: int = 0,
    inbound_per_unit: float = 0.35,
    run_pipeline: bool = False,
    skip_pipeline: bool = False,
) -> int:
    lock_fp = open(SCRAPER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another PetEdgeScraper instance is already active; skipping.")
        lock_fp.close()
        return 0

    try:
        blocked = load_blocked_brands()
        records = harvest_magento_graphql(blocked=blocked, max_items=max_items, inbound_per_unit=inbound_per_unit)

        if not records:
            logger.warning("No valid IP-clean PetEdge SKUs harvested.")
            return 0

        df_new = pd.DataFrame(records)
        dfs = [df_new]
        if NORM_PQ.exists():
            try:
                old_df = pd.read_parquet(NORM_PQ)
                if "sku" in old_df.columns and "upc" in old_df.columns:
                    dfs.append(old_df)
            except Exception:
                pass

        df = pd.concat(dfs, ignore_index=True).drop_duplicates(subset=["mpn_clean", "title"], keep="first")
        df.to_csv(OUT_CSV, index=False)
        shutil.copy2(OUT_CSV, INDEXED_CSV)
        df.to_csv(NORM_CSV, index=False)
        try:
            df.to_parquet(NORM_PQ, index=False)
        except Exception as exc:
            logger.warning("Parquet write failed: %s", exc)

        enq = enqueue_to_sqlite(df.to_dict(orient="records"))
        has_any_upc = bool((df["upc"].astype(str).str.len() >= 11).any()) if "upc" in df.columns else False
        logger.info(
            "Saved %s PetEdge SKUs -> %s, %s, & %s (enqueued %s into SQLite queue | has_upcs=%s).",
            f"{len(df):,}", OUT_CSV, INDEXED_CSV, NORM_PQ, f"{enq:,}", has_any_upc,
        )

        if run_pipeline and not skip_pipeline:
            pipeline_cmds: List[List[str]] = []
            if has_any_upc:
                pipeline_cmds.append([
                    sys.executable,
                    str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"),
                    "--vendors", VENDOR_NAME,
                    "--max-rows", "8500",
                ])
            pipeline_cmds.append([
                sys.executable,
                str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"),
                "--run-once",
            ])
            pipeline_cmds.append([
                sys.executable,
                str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"),
                "--batch-size", "75",
                "--max-modeled", "10500",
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
    parser = argparse.ArgumentParser(description="PetEdge Catalog Scraper v4.4 (Full Magento 2 GraphQL)")
    parser.add_argument("--max-items", type=int, default=0, help="Max items to harvest (0 = full catalog)")
    parser.add_argument("--inbound-per-unit", type=float, default=0.35, help="Estimated inbound shipping/prep per unit")
    parser.add_argument("--run-pipeline", action="store_true", help="Explicitly run SP-API UPC matcher, daemon, and sheet sync")
    parser.add_argument("--skip-pipeline", action="store_true", help="Only scrape and enqueue to SQLite")
    args = parser.parse_args()

    count = run_ingestion(
        max_items=args.max_items,
        inbound_per_unit=args.inbound_per_unit,
        run_pipeline=args.run_pipeline,
        skip_pipeline=args.skip_pipeline,
    )
    sys.exit(0 if count else 1)
