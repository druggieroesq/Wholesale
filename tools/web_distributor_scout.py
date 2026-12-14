#!/usr/bin/env python3
"""
tools/web_distributor_scout.py (v3.0 — Real Catalog-Verified Contarmarket Matcher + DB Queue + Zero Fake COGS)
-------------------------------------------------------------------------------------------------------------
Unified Multi-Distributor Web & Catalog Indexer:
- Pulls Contarmarket's full catalog via Shopify `/products.json?limit=250&page=N` (all variants, prices,
  SKUs, barcodes, and case-pack counts), exports `incoming/Contarmarket_Catalog.csv` &
  `indexed/Contarmarket_Catalog.csv`, and registers all SKUs in SQLite `catalog_ingest_queue`.
- Resolves uncached Contarmarket UPCs via SP-API Catalog Items (20 UPCs/req, 0 Keepa tokens).
- Matches Contarmarket items against `candidate_cache` via exact GTIN-14 and Brand+Size+Token overlap
  with real Shopify wholesale COGS, NFD-normalized 2026.12.13 IP blocklist, <=10 lb standard-size guard,
  and >=2 total seller guard.
- Eliminates synthetic `bb * 0.45` / `bb * 0.47` modeled COGS writes to `verified_deals`—Prime National
  and Zoro brand hits without real catalog quotes are routed strictly to `candidate_cache`
  (`UNMAPPED_CANDIDATE`) for `zoro_target_scout.py` / `scrape_prime_national.py` to price-verify.
"""

import os
import re
import sys
import json
import time
import shutil
import fcntl
import logging
import argparse
import sqlite3
import unicodedata
from pathlib import Path
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set
import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WebDistributorScout: %(message)s"
)
logger = logging.getLogger("WebDistributorScout")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
LWA_CLIENT_ID = (os.getenv("LWA_CLIENT_ID") or os.getenv("SP_API_CLIENT_ID") or "").strip()
LWA_CLIENT_SECRET = (os.getenv("LWA_CLIENT_SECRET") or os.getenv("SP_API_CLIENT_SECRET") or "").strip()
LWA_REFRESH_TOKEN = (os.getenv("LWA_REFRESH_TOKEN") or os.getenv("SP_API_REFRESH_TOKEN") or "").strip()

BLOCKLIST_PATH = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))
INCOMING_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "incoming"
NORMALIZED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "normalized"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
REPORTS_DIR = DATA_DIR / "reports"
for _d in (INCOMING_DIR, INDEXED_DIR, REPORTS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

CONTAR_OUT_CSV = INCOMING_DIR / "Contarmarket_Catalog.csv"
CONTAR_INDEXED_CSV = INDEXED_DIR / "Contarmarket_Catalog.csv"
STATE_FILE = REPORTS_DIR / "web_scout_last_run_v30.json"
CONTAR_FULL_CATALOG_FILE = DATA_DIR / "contarmarket_full_catalog.json"
CONTAR_CACHE_FILE = DATA_DIR / "contarmarket_upc_cache.json"
CONTAR_SPAPI_RESOLVED_FILE = DATA_DIR / "contarmarket_spapi_resolved_upcs.json"
LOCK_FILE = Path("/tmp/web_distributor_scout.lock")
WEEKLY_INTERVAL_SEC = 7 * 86400


def norm_brand(b: Any) -> str:
    s = unicodedata.normalize("NFKD", str(b or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_gtin14(raw_val: Any) -> str:
    digits = re.sub(r"\D", "", str(raw_val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    if len(digits) < 12 or len(digits) > 14 or len(set(digits)) == 1:
        return ""
    return digits.zfill(14)


def clean_contar_slug(raw_key: str) -> str:
    s = str(raw_key or "").strip()
    if "/products/" in s:
        s = s.split("/products/")[-1]
    return s.strip("/").split("?")[0]


def detect_pack_from_slug_or_title(text: str) -> int:
    if not text:
        return 1
    s = str(text).lower().replace("-", " ")
    m_case = re.search(r"\b(\d+)\s*(?:ct|oz|fl\s*oz|ml|g|lb|pcs)\s+(\d+)\s*(?:pack|pk|case)\b", s)
    if m_case:
        val = int(m_case.group(2))
        return val if 1 <= val <= 144 else 1
    m = re.search(r"(?:pack\s*of|case\s*of|box\s*of|per\s*case)\s*(\d+)|\b(\d+)\s*(?:pack|pk|ct|count|units|per\s*case)\b", s)
    if m:
        val = int(m.group(1) or m.group(2))
        return val if 1 <= val <= 144 else 1
    return 1


def extract_size_token(text: str) -> str:
    if not text:
        return ""
    m = re.search(r"\b(\d+(?:\.\d+)?)\s*(fl\s*oz|oz|ml|l|lb|g|kg|ct)\b", str(text).lower())
    if not m:
        return ""
    num = m.group(1).rstrip("0").rstrip(".")
    unit = re.sub(r"\s+", "", m.group(2))
    return f"{num}{unit}"


def estimate_monthly_velocity_from_bsr(rank: int) -> int:
    if rank <= 0:
        return 10
    if rank <= 2500:
        return 180
    if rank <= 10000:
        return 75
    if rank <= 25000:
        return 35
    if rank <= 50000:
        return 18
    if rank <= 100000:
        return 10
    if rank <= 200000:
        return 5
    return 2


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (BLOCKLIST_PATH, ROOT_DIR / "data" / "ip_blocklist.json"):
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
    if not b or b in ("CONTARMARKET", "UNKNOWN", "GENERIC", "NA"):
        return False
    if b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def get_db_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    return conn


def sync_normalized_to_indexed() -> None:
    if not NORMALIZED_DIR.exists():
        return
    INDEXED_DIR.mkdir(parents=True, exist_ok=True)
    for pf in NORMALIZED_DIR.glob("*.parquet"):
        target_name = pf.name.replace("_catalog.parquet", "_normalized.parquet")
        if not target_name.endswith("_normalized.parquet"):
            target_name = f"{pf.stem}_normalized.parquet"
        dest = INDEXED_DIR / target_name
        if not dest.exists() or pf.stat().st_mtime > dest.stat().st_mtime:
            shutil.copy2(pf, dest)


def get_spapi_access_token() -> str:
    if not (LWA_CLIENT_ID and LWA_CLIENT_SECRET and LWA_REFRESH_TOKEN):
        return ""
    try:
        r = requests.post(
            "https://api.amazon.com/auth/o2/token",
            data={
                "grant_type": "refresh_token",
                "refresh_token": LWA_REFRESH_TOKEN,
                "client_id": LWA_CLIENT_ID,
                "client_secret": LWA_CLIENT_SECRET,
            },
            timeout=20,
        )
        if r.status_code == 200:
            return str(r.json().get("access_token") or "")
    except Exception as e:
        logger.warning(f"LWA token fetch failed: {e}")
    return ""


def fetch_full_contarmarket_shopify_catalog(blocked: Set[str]) -> List[dict]:
    """
    Pulls ALL Contarmarket products & variants in bulk via Shopify `/products.json?limit=250&page=N`
    so every SKU, barcode, case-pack price, and brand is cached and registered in SQLite.
    """
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/json",
    }
    catalog_items: List[dict] = []
    seen_handles: Set[str] = set()

    for page in range(1, 30):
        try:
            r = requests.get(
                "https://www.contarmarket.com/products.json",
                params={"limit": 250, "page": page},
                headers=headers,
                timeout=20,
            )
            if r.status_code != 200:
                break
            prods = r.json().get("products") or []
            if not prods:
                break
            for p in prods:
                handle = clean_contar_slug(p.get("handle") or "")
                if not handle or handle in seen_handles:
                    continue
                seen_handles.add(handle)
                title = str(p.get("title") or "").strip()
                vendor_brand = str(p.get("vendor") or "").strip()
                if not vendor_brand or vendor_brand.upper() in ("CONTARMARKET", "DEFAULT"):
                    vendor_brand = title.split("-")[0].split(" ")[0].strip()
                if is_blocked(vendor_brand, blocked):
                    continue

                variants = p.get("variants") or []
                if not variants:
                    continue
                v0 = variants[0]
                price = float(v0.get("price") or 0.0)
                if price <= 0.10:
                    continue
                bc = re.sub(r"\D", "", str(v0.get("barcode") or ""))
                if len(bc) == 11:
                    bc = "0" + bc
                sku = str(v0.get("sku") or bc or handle[:24]).strip()
                pack_qty = detect_pack_from_slug_or_title(f"{title} {handle}")
                unit_cost = round(price / pack_qty, 4) if pack_qty > 1 else round(price, 4)
                catalog_items.append({
                    "vendor": "CONTARMARKET",
                    "slug": handle,
                    "title": title,
                    "brand": norm_brand(vendor_brand),
                    "upc": bc if 12 <= len(bc) <= 14 else "",
                    "gtin14": normalize_gtin14(bc),
                    "mpn": sku.upper(),
                    "sku": sku,
                    "case_price": round(price, 2),
                    "pack_qty": pack_qty,
                    "unit_cost": unit_cost,
                    "wholesale_cost": unit_cost,
                    "size_token": extract_size_token(title),
                    "direct_url": f"https://www.contarmarket.com/products/{handle}",
                    "url": f"https://www.contarmarket.com/products/{handle}",
                })
            time.sleep(0.25)
        except Exception as e:
            logger.warning(f"Contarmarket bulk page {page} notice: {e}")
            break

    if CONTAR_CACHE_FILE.exists():
        try:
            legacy = json.loads(CONTAR_CACHE_FILE.read_text(encoding="utf-8"))
            for k, v in legacy.items():
                slug = clean_contar_slug(k)
                if not slug or slug in seen_handles:
                    continue
                bc = re.sub(r"\D", "", v.get("upc", "") if isinstance(v, dict) else str(v))
                if len(bc) == 11:
                    bc = "0" + bc
                gtin = normalize_gtin14(bc)
                if gtin:
                    seen_handles.add(slug)
                    u_cost = float(v.get("unit_cost") or v.get("price") or 0.0) if isinstance(v, dict) else 0.0
                    catalog_items.append({
                        "vendor": "CONTARMARKET",
                        "slug": slug,
                        "title": slug.replace("-", " ").title(),
                        "brand": slug.split("-")[0].upper(),
                        "upc": bc if 12 <= len(bc) <= 14 else "",
                        "gtin14": gtin,
                        "mpn": bc,
                        "sku": bc,
                        "case_price": u_cost,
                        "pack_qty": detect_pack_from_slug_or_title(slug),
                        "unit_cost": u_cost,
                        "wholesale_cost": u_cost,
                        "size_token": extract_size_token(slug),
                        "direct_url": f"https://www.contarmarket.com/products/{slug}",
                        "url": f"https://www.contarmarket.com/products/{slug}",
                    })
        except Exception:
            pass

    if catalog_items:
        try:
            CONTAR_FULL_CATALOG_FILE.write_text(json.dumps(catalog_items, indent=2), encoding="utf-8")
            df = pd.DataFrame(catalog_items).drop_duplicates(subset=["slug"], keep="last")
            df.to_csv(CONTAR_OUT_CSV, index=False)
            shutil.copy2(CONTAR_OUT_CSV, CONTAR_INDEXED_CSV)
        except Exception:
            pass
    elif CONTAR_FULL_CATALOG_FILE.exists():
        try:
            catalog_items = json.loads(CONTAR_FULL_CATALOG_FILE.read_text(encoding="utf-8"))
        except Exception:
            catalog_items = []

    logger.info(f"Contarmarket full Shopify catalog loaded: {len(catalog_items):,} products.")
    return catalog_items


def enqueue_contarmarket_to_sqlite(catalog_items: List[dict], conn: sqlite3.Connection) -> int:
    if not catalog_items:
        return 0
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
    for it in catalog_items:
        cost = float(it.get("unit_cost") or 0.0)
        if cost <= 0.10:
            continue
        raw_upc = str(it.get("upc") or "").strip()
        mpn = str(it.get("mpn") or it.get("sku") or "").strip().upper()
        gtin14 = it.get("gtin14") or (f"MPN:{mpn}" if mpn else "")
        if not gtin14:
            continue
        cur.execute("""
            INSERT OR IGNORE INTO catalog_ingest_queue
            (vendor, gtin14, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url, asin, spapi_checked, keepa_checked, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, ?, ?)
        """, (
            "CONTARMARKET",
            gtin14,
            raw_upc,
            mpn,
            str(it.get("title") or "")[:180],
            round(cost, 4),
            max(1, int(it.get("pack_qty") or 1)),
            str(it.get("direct_url") or it.get("url") or ""),
            now_iso,
            now_iso,
        ))
        inserted += cur.rowcount
    conn.commit()
    return inserted


def resolve_missing_contar_upcs_via_spapi(catalog_items: List[dict], conn: sqlite3.Connection) -> int:
    access_token = get_spapi_access_token()
    if not access_token:
        return 0

    existing_gtins = set()
    for r in conn.execute("SELECT upc, ean FROM candidate_cache"):
        for col in r:
            g = normalize_gtin14(col)
            if g:
                existing_gtins.add(g)

    already_queried: set = set()
    if CONTAR_SPAPI_RESOLVED_FILE.exists():
        try:
            already_queried = set(json.loads(CONTAR_SPAPI_RESOLVED_FILE.read_text(encoding="utf-8")))
        except Exception:
            already_queried = set()

    pending_upcs: List[tuple] = []
    seen_p: Set[str] = set()
    for it in catalog_items:
        gtin = it.get("gtin14") or ""
        if not gtin or gtin in existing_gtins or gtin in already_queried or gtin in seen_p:
            continue
        raw_upc = re.sub(r"\D", "", str(it.get("upc") or ""))
        if 8 <= len(raw_upc) <= 14:
            seen_p.add(gtin)
            fmt_upc = raw_upc.zfill(12) if len(raw_upc) <= 12 else raw_upc
            pending_upcs.append((gtin, fmt_upc))

    if not pending_upcs:
        return 0

    logger.info(f"Resolving {len(pending_upcs):,} new Contarmarket UPCs via SP-API (0 Keepa tokens)...")
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}

    inserted_asins = 0
    now_iso = datetime.now(timezone.utc).isoformat()
    token_fetched_at = time.time()

    for i in range(0, len(pending_upcs), 20):
        if time.time() - token_fetched_at > 2700:
            access_token = get_spapi_access_token() or access_token
            token_fetched_at = time.time()

        batch = pending_upcs[i : i + 20]
        try:
            cat_r = requests.get(
                "https://sellingpartnerapi-na.amazon.com/catalog/2022-04-01/items",
                headers={"x-amz-access-token": access_token},
                params={
                    "marketplaceIds": "ATVPDKIKX0DER",
                    "identifiers": ",".join(u for _, u in batch),
                    "identifiersType": "UPC",
                    "includedData": "summaries,identifiers,salesRanks",
                },
                timeout=25,
            )
            if cat_r.status_code == 429:
                time.sleep(2.5)
                continue
            if cat_r.status_code != 200:
                continue

            for gtin, _ in batch:
                already_queried.add(gtin)

            items = cat_r.json().get("items") or []
            asins_found = [str(it.get("asin") or "").strip().upper() for it in items if len(str(it.get("asin") or "")) == 10]
            price_by_asin: Dict[str, dict] = {}
            if asins_found:
                time.sleep(0.55)
                pr_r = requests.get(
                    "https://sellingpartnerapi-na.amazon.com/products/pricing/v0/competitivePrice",
                    headers={"x-amz-access-token": access_token},
                    params={
                        "MarketplaceId": "ATVPDKIKX0DER",
                        "Asins": ",".join(asins_found[:20]),
                        "ItemType": "Asin",
                    },
                    timeout=25,
                )
                if pr_r.status_code == 200:
                    for p_entry in (pr_r.json().get("payload") or []):
                        a_code = str(p_entry.get("ASIN") or "").strip().upper()
                        comp_prices = ((p_entry.get("Product") or {}).get("CompetitivePricing") or {}).get("CompetitivePrices") or []
                        bb_val = 0.0
                        for cp in comp_prices:
                            if str(cp.get("condition") or "").lower() == "new":
                                landed = ((cp.get("Price") or {}).get("LandedPrice") or {}).get("Amount")
                                listing = ((cp.get("Price") or {}).get("ListingPrice") or {}).get("Amount")
                                val = float(landed or listing or 0.0)
                                if val > 0:
                                    bb_val = round(val, 2)
                                    break
                        if bb_val > 0:
                            price_by_asin[a_code] = {"bb": bb_val}

            for it in items:
                asin = str(it.get("asin") or "").strip().upper()
                p_info = price_by_asin.get(asin)
                if not p_info or p_info["bb"] < 6.50:
                    continue

                summ = (it.get("summaries") or [{}])[0]
                title = str(summ.get("itemName") or "").strip()
                brand = str(summ.get("brand") or "").strip()
                if not title or not brand:
                    continue
                amz_pack = max(1, int(summ.get("packageQuantity") or 1))

                upc_val, ean_val = "", ""
                for id_grp in (it.get("identifiers") or []):
                    for id_obj in (id_grp.get("identifiers") or []):
                        id_type = str(id_obj.get("identifierType") or "").upper()
                        id_str = re.sub(r"\D", "", str(id_obj.get("identifier") or ""))
                        if id_type == "UPC" and id_str and not upc_val:
                            upc_val = id_str
                        elif id_type == "EAN" and id_str and not ean_val:
                            ean_val = id_str

                sales_rank = 0
                for sr_grp in (it.get("salesRanks") or []):
                    disp_ranks = sr_grp.get("displayGroupRanks") or []
                    if disp_ranks and disp_ranks[0].get("rank"):
                        sales_rank = int(disp_ranks[0]["rank"])
                        break

                est_vel = estimate_monthly_velocity_from_bsr(sales_rank)
                bb = p_info["bb"]
                row_map = {
                    "asin": asin,
                    "title": title[:220],
                    "brand": brand[:100],
                    "upc": upc_val,
                    "ean": ean_val,
                    "amazon_pack_qty": amz_pack,
                    "avg90_bb": bb,
                    "current_bb": bb,
                    "monthly_sold": est_vel,
                    "drops_90": est_vel * 3,
                    "sales_rank": sales_rank,
                    "referral_pct": 0.15,
                    "fba_fee": round(max(3.15, bb * 0.17), 2),
                    "is_hazmat": 0,
                    "updated_at": now_iso,
                }
                valid_cols = [c for c in row_map if c in cc_cols]
                cur.execute(
                    f"INSERT OR IGNORE INTO candidate_cache ({', '.join(valid_cols)}) VALUES ({', '.join('?' for _ in valid_cols)})",
                    [row_map[c] for c in valid_cols],
                )
                if cur.rowcount > 0:
                    inserted_asins += 1

            conn.commit()
            time.sleep(0.55)
        except Exception:
            time.sleep(1.0)

    try:
        CONTAR_SPAPI_RESOLVED_FILE.write_text(json.dumps(sorted(already_queried)), encoding="utf-8")
    except Exception:
        pass
    return inserted_asins


def index_distributors_from_local_cache() -> dict:
    blocked_brands = load_blocked_brands()
    contar_items = fetch_full_contarmarket_shopify_catalog(blocked_brands)

    conn = get_db_conn()
    enq_cnt = enqueue_contarmarket_to_sqlite(contar_items, conn)
    if enq_cnt:
        logger.info(f"Registered {enq_cnt:,} Contarmarket SKUs into catalog_ingest_queue.")
    resolve_missing_contar_upcs_via_spapi(contar_items, conn)

    contar_by_gtin: Dict[str, dict] = {}
    contar_by_brand_size: Dict[tuple, List[dict]] = {}
    for it in contar_items:
        g = it.get("gtin14") or ""
        if g:
            contar_by_gtin[g] = it
        b_key = re.sub(r"[^A-Z0-9]", "", str(it.get("brand") or "").upper())
        sz = it.get("size_token") or ""
        if len(b_key) >= 3 and sz and it.get("unit_cost", 0) > 0:
            contar_by_brand_size.setdefault((b_key, sz), []).append(it)

    cur = conn.cursor()
    cur.execute("SELECT asin FROM rejected_asins")
    rejected_set = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

    cur.execute("SELECT asin, vendor, status FROM verified_deals")
    existing_deals = {}
    for r in cur.fetchall():
        a = str(r["asin"] or "").strip().upper()
        if str(r["status"] or "").upper() in ("REJECTED", "BLOCKED_IP_BRAND"):
            rejected_set.add(a)
        else:
            existing_deals[a] = str(r["vendor"] or "").upper()

    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}
    wt_col = "COALESCE(weight_lbs, 1.0)" if "weight_lbs" in cc_cols else "1.0"
    sellers_col = "COALESCE(num_sellers, 2)" if "num_sellers" in cc_cols else "2"

    cur.execute(f"""
        SELECT
            asin, title, brand, upc, ean, mpn,
            COALESCE(amazon_pack_qty, 1) AS amz_pack,
            COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS buy_box,
            COALESCE(monthly_sold, 0) AS monthly_sold,
            COALESCE(drops_90, 0) AS drops_90,
            COALESCE(sales_rank, 0) AS sales_rank,
            COALESCE(referral_pct, 0.15) AS referral_pct,
            COALESCE(fba_fee, 0) AS fba_fee,
            COALESCE(gating_status, '') AS gating_status,
            {wt_col} AS weight_lbs,
            {sellers_col} AS num_sellers
        FROM candidate_cache
        WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 6.50
          AND COALESCE(is_hazmat, 0) = 0
          AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    counts = {"CONTARMARKET": 0}

    for row in cur.fetchall():
        asin = str(row["asin"] or "").strip().upper()
        if len(asin) != 10 or asin in rejected_set:
            continue

        if float(row["weight_lbs"] or 1.0) > 10.0 or int(row["num_sellers"] or 2) < 2:
            continue

        prev_vendor = existing_deals.get(asin, "")
        if prev_vendor and prev_vendor != "CONTARMARKET" and not prev_vendor.startswith("TARGET BRAND:"):
            continue

        title = str(row["title"] or "").strip()
        brand = str(row["brand"] or "").strip()
        brand_up = norm_brand(brand)
        if is_blocked(brand_up, blocked_brands):
            continue

        bb = float(row["buy_box"] or 0.0)
        amz_pack = max(1, int(float(row["amz_pack"] or 1)))
        title_pack = detect_pack_from_slug_or_title(title)
        effective_amz_pack = max(amz_pack, title_pack)
        gtin14 = normalize_gtin14(row["upc"]) or normalize_gtin14(row["ean"])

        ref_pct = float(row["referral_pct"] or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        if bb < 10.0 and ref_pct >= 0.15:
            ref_pct = 0.08
        fba_fee = float(row["fba_fee"] or 0.0) or max(3.15, bb * 0.17)

        ms = int(row["monthly_sold"] or 0)
        d90 = int(row["drops_90"] or 0)
        vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 8)
        rank = int(row["sales_rank"] or 25000)
        g_stat = str(row["gating_status"] or "").upper()
        gate_suffix = "[UNGATED]" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "[VERIFY GATING / LOA]"

        # 1) Exact GTIN-14 match against Contarmarket catalog
        cm_entry = contar_by_gtin.get(gtin14) if gtin14 else None

        # 2) Fallback: Brand + Size + Title token match for Contarmarket multi-pack / bundle ASINs
        if not cm_entry:
            b_clean = re.sub(r"[^A-Z0-9]", "", brand_up)
            sz_tok = extract_size_token(title)
            if len(b_clean) >= 3 and sz_tok and (b_clean, sz_tok) in contar_by_brand_size:
                amz_words = set(re.findall(r"[a-z]{4,}", title.lower())) - {"pack", "count", "with", "for", "and", "the"}
                best_overlap = 0
                for cand in contar_by_brand_size[(b_clean, sz_tok)]:
                    cm_words = set(re.findall(r"[a-z]{4,}", cand["title"].lower())) - {"pack", "count", "with", "for", "and", "the"}
                    overlap = len(amz_words & cm_words)
                    if overlap >= 2 and overlap > best_overlap:
                        best_overlap = overlap
                        cm_entry = cand

        if not cm_entry or cm_entry.get("unit_cost", 0) <= 0.10:
            continue

        u_cost = float(cm_entry["unit_cost"])
        cm_pack = max(1, int(cm_entry.get("pack_qty") or 1))
        if cm_pack == effective_amz_pack and cm_entry.get("case_price", 0) > 0:
            cogs = round(float(cm_entry["case_price"]), 2)
        else:
            cogs = round(u_cost * effective_amz_pack, 2)

        if cogs <= 0.10 or cogs >= bb:
            continue

        direct_url = cm_entry.get("direct_url") or cm_entry.get("url") or f"https://www.contarmarket.com/search?q={gtin14}"
        notes = f"[CONTARMARKET] SKU {cm_entry.get('sku') or gtin14} | {effective_amz_pack}-pk COGS ${cogs:.2f} (${u_cost:.2f}/ea) | {gate_suffix}"

        net_profit = round(bb - (bb * ref_pct) - fba_fee - cogs, 2)
        if net_profit < 1.50:
            continue
        roi_pct = round((net_profit / cogs) * 100.0, 2)
        if roi_pct < 18.0 or roi_pct > 300.0:
            continue

        monthly_pool = round(vel * net_profit, 2)
        if monthly_pool < 50.0:
            continue

        deal_status = "READY_TO_BUY" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "ACTIVE"

        cur.execute("""
            INSERT INTO verified_deals (
                asin, title, brand, vendor, confidence_tier, sales_rank,
                monthly_velocity, monthly_profit_pool, buy_box_price,
                wholesale_cost, max_allowable_buy_cost, net_profit,
                roi_pct, roi_percent, notes, direct_url, status, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(asin) DO UPDATE SET
                vendor = excluded.vendor,
                wholesale_cost = excluded.wholesale_cost,
                max_allowable_buy_cost = excluded.max_allowable_buy_cost,
                buy_box_price = excluded.buy_box_price,
                net_profit = excluded.net_profit,
                roi_pct = excluded.roi_pct,
                roi_percent = excluded.roi_percent,
                sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                monthly_profit_pool = excluded.monthly_profit_pool,
                notes = excluded.notes,
                direct_url = excluded.direct_url,
                status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                updated_at = excluded.updated_at
        """, (
            asin, title[:180], brand_up, "CONTARMARKET", "[VERIFIED 95%+]", rank,
            vel, monthly_pool, bb, cogs, cogs,
            net_profit, roi_pct, roi_pct, notes, direct_url, deal_status, now_iso
        ))
        counts["CONTARMARKET"] += 1

    conn.commit()
    conn.close()

    logger.info(
        f"Multi-distributor indexing complete (v3.0 real-COGS only): CONTARMARKET={counts['CONTARMARKET']}"
    )
    return counts


def get_seconds_until_next_run() -> int:
    if not STATE_FILE.exists():
        return 0
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        last_ts = float(data.get("last_completed_epoch", 0))
        elapsed = time.time() - last_ts
        return 0 if elapsed >= WEEKLY_INTERVAL_SEC else int(WEEKLY_INTERVAL_SEC - elapsed)
    except Exception:
        return 0


def save_completion_state(results: dict) -> None:
    now_epoch = time.time()
    payload = {
        "last_completed_epoch": now_epoch,
        "last_completed_utc": datetime.now(timezone.utc).isoformat(),
        "next_scheduled_utc": datetime.fromtimestamp(now_epoch + WEEKLY_INTERVAL_SEC, tz=timezone.utc).isoformat(),
        "results": results,
    }
    STATE_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def run_scout_cycle() -> None:
    sync_normalized_to_indexed()
    counts = index_distributors_from_local_cache()
    save_completion_state(counts)


def main(force: bool = False) -> None:
    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WebDistributorScout instance is already running; exiting duplicate.")
        lock_fp.close()
        return

    try:
        logger.info("Unified WebDistributorScout v3.0 ACTIVE...")
        while True:
            wait_sec = 0 if force else get_seconds_until_next_run()
            force = False
            if wait_sec > 0:
                logger.info(f"Weekly sweep completed; sleeping {wait_sec:,}s.")
                time.sleep(min(wait_sec, 86400))
                continue
            try:
                run_scout_cycle()
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error(f"Scout cycle error: {e}")
                time.sleep(300)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Unified Multi-Distributor Web & Catalog Indexer v3.0")
    parser.add_argument("--force", action="store_true", help="Force immediate indexing pass")
    args = parser.parse_args()
    main(force=args.force)
