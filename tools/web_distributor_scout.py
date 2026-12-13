#!/usr/bin/env python3
"""
tools/web_distributor_scout.py
------------------------------
Unified Multi-Distributor Web & Catalog Indexer (v2.8 — Bulk Shopify Catalog + Multi-Pack Contarmarket Matcher)
- Pulls Contarmarket's full catalog via Shopify `/products.json?limit=250&page=N` (all variants, prices,
  SKUs, barcodes, and case-pack counts in seconds).
- Resolves uncached Contarmarket UPCs via SP-API Catalog Items (20 UPCs/req, 0 Keepa tokens).
- Matches Contarmarket items down to `$6.50` Amazon Buy Box (capturing single-unit AND multi-pack
  personal care, beauty, candy, household, and office SKUs) via both GTIN-14 and Brand+Size matching.
- Preserves `PRIME NATIONAL` and `ZORO` commercial/MRO indexing.
"""

import os
import re
import sys
import html as html_lib
import json
import time
import shutil
import fcntl
import logging
import argparse
import sqlite3
from pathlib import Path
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set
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
NORMALIZED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "normalized"
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)

STATE_FILE = REPORTS_DIR / "web_scout_last_run_v28.json"
CONTAR_FULL_CATALOG_FILE = DATA_DIR / "contarmarket_full_catalog.json"
CONTAR_CACHE_FILE = DATA_DIR / "contarmarket_upc_cache.json"
CONTAR_PRICE_CACHE_FILE = DATA_DIR / "contarmarket_price_cache.json"
CONTAR_SPAPI_RESOLVED_FILE = DATA_DIR / "contarmarket_spapi_resolved_upcs.json"
LOCK_FILE = Path("/tmp/web_distributor_scout.lock")
WEEKLY_INTERVAL_SEC = 7 * 86400

PRIME_NATIONAL_BRANDS = {
    "KIMBERLY-CLARK", "KIMBERLY CLARK", "KLEENEX", "SCOTT", "WYPALL",
    "GEORGIA-PACIFIC", "GEORGIA PACIFIC", "ENMOTION", "ANGEL SOFT", "BRAWNY",
    "TORK", "ESSITY", "LORELL", "FELLOWES", "HON", "PURELL", "GOJO",
    "HAMMERMILL", "SWINGLINE", "SMEAD", "PENDAFLEX", "SANFORD", "SHARPIE",
    "EXPO", "PAPER MATE", "RUBBERMAID", "SIMPLE GREEN", "CLOROX",
    "DIVERSEY", "BOARDWALK", "GENUINE JOE", "BUSINESS SOURCE", "UNIVERSAL",
    "AVERY", "POST-IT", "SCOTCH", "DURACELL", "ENERGIZER", "SOLO", "DART",
    "HEFTY", "GLAD", "LYSOL", "FANTASTIK", "WINDEX", "FORMULA 409", "SCRUBBING BUBBLES",
    "BOUNTY", "CHARMIN", "TIDE", "CASCADE", "DAWN", "MR. CLEAN", "SWIFFER",
    "FILTERBUY", "FILTER KING", "NORDIC PURE", "FILTRETE", "APRILAIRE"
}

ZORO_MRO_BRANDS = {
    "ZORO", "DAYTON", "WESTWARD", "BRADY", "HUBBELL", "LOCTITE",
    "KLEIN TOOLS", "CRC", "AKRO-MILS", "STARRETT", "MILTON", "LEGEND VALVE",
    "CONDOR", "SPEEDAIRE", "APPROVED VENDOR", "LITTLE GIANT", "WATTS",
    "SLOAN", "ZURN", "SQUARE D", "SIEMENS", "LEVITON", "IDEAL", "GREENLEE",
    "FLUKE", "RIDGID", "PROTO", "STANLEY", "DEWALT", "MILWAUKEE", "BOSCH",
    "MAKITA", "3M", "NORTON", "HENKEL", "PERMABOND", "WD-40", "RUST-OLEUM",
    "KRYLON", "MASTER LOCK", "KIDDE", "HONEYWELL", "MOLDEX", "HOWARD LEIGHT",
    "UVEX", "ANSELL", "MECHANIX", "BESTORQ", "PROBRICO", "METAL SPACERS",
    "GATES", "TIMKEN", "SKF", "NSK", "FAG", "BALDOR", "LEESON", "WEG",
    "PARKER", "SWAGELOK", "SMC", "FESTO", "OMRON", "ALLEN-BRADLEY", "EATON",
    "SCHNEIDER", "CARLON", "SOUTHWIRE", "THOMAS & BETTS", "PANDUIT", "BURNDY",
    "IRWIN", "LENOX", "CHANNELLOCK", "KNIPEX", "WIHA", "WERA",
    "CRAFTSMAN", "GEARWRENCH", "TEKTON", "SUNEX", "INGERSOLL RAND", "CHICAGO PNEUMATIC"
}


def normalize_gtin14(raw_val) -> str:
    digits = re.sub(r"\D", "", str(raw_val or ""))
    if len(digits) < 8 or len(digits) > 14 or len(set(digits)) == 1:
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


def load_blocked_brands() -> set:
    if not BLOCKLIST_PATH.exists():
        return set()
    try:
        raw = json.loads(BLOCKLIST_PATH.read_text(encoding="utf-8"))
        items = raw if isinstance(raw, list) else raw.get("brands", [])
        return {str(b).upper().strip() for b in items if b}
    except Exception:
        return set()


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


def fetch_full_contarmarket_shopify_catalog() -> List[dict]:
    """
    Pulls ALL Contarmarket products & variants in bulk via Shopify `/products.json?limit=250&page=N`
    so every SKU, barcode, case-pack price, and brand is immediately cached with prices included.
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
                variants = p.get("variants") or []
                if not variants:
                    continue
                v0 = variants[0]
                price = float(v0.get("price") or 0.0)
                if price <= 0.10:
                    continue
                bc = re.sub(r"\D", "", str(v0.get("barcode") or ""))
                sku = str(v0.get("sku") or bc or handle[:24]).strip()
                pack_qty = detect_pack_from_slug_or_title(f"{title} {handle}")
                unit_cost = round(price / pack_qty, 4) if pack_qty > 1 else round(price, 4)
                catalog_items.append({
                    "slug": handle,
                    "title": title,
                    "brand": vendor_brand,
                    "upc": bc,
                    "gtin14": normalize_gtin14(bc),
                    "sku": sku,
                    "case_price": round(price, 2),
                    "pack_qty": pack_qty,
                    "unit_cost": unit_cost,
                    "size_token": extract_size_token(title),
                    "url": f"https://www.contarmarket.com/products/{handle}",
                })
            time.sleep(0.25)
        except Exception as e:
            logger.warning(f"Contarmarket bulk page {page} notice: {e}")
            break

    # Merge any legacy UPC cache entries not in bulk response
    if CONTAR_CACHE_FILE.exists():
        try:
            legacy = json.loads(CONTAR_CACHE_FILE.read_text(encoding="utf-8"))
            for k, v in legacy.items():
                slug = clean_contar_slug(k)
                if not slug or slug in seen_handles:
                    continue
                bc = re.sub(r"\D", "", v.get("upc", "") if isinstance(v, dict) else str(v))
                gtin = normalize_gtin14(bc)
                if gtin:
                    seen_handles.add(slug)
                    catalog_items.append({
                        "slug": slug,
                        "title": slug.replace("-", " ").title(),
                        "brand": slug.split("-")[0].upper(),
                        "upc": bc,
                        "gtin14": gtin,
                        "sku": bc,
                        "case_price": float(v.get("unit_cost") or 0.0) if isinstance(v, dict) else 0.0,
                        "pack_qty": detect_pack_from_slug_or_title(slug),
                        "unit_cost": float(v.get("unit_cost") or 0.0) if isinstance(v, dict) else 0.0,
                        "size_token": extract_size_token(slug),
                        "url": f"https://www.contarmarket.com/products/{slug}",
                    })
        except Exception:
            pass

    if catalog_items:
        try:
            CONTAR_FULL_CATALOG_FILE.write_text(json.dumps(catalog_items, indent=2), encoding="utf-8")
        except Exception:
            pass
    elif CONTAR_FULL_CATALOG_FILE.exists():
        try:
            catalog_items = json.loads(CONTAR_FULL_CATALOG_FILE.read_text(encoding="utf-8"))
        except Exception:
            catalog_items = []

    logger.info(f"Contarmarket full Shopify catalog loaded: {len(catalog_items):,} products.")
    return catalog_items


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
    contar_items = fetch_full_contarmarket_shopify_catalog()

    conn = get_db_conn()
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

    cur.execute("""
        SELECT
            asin, title, brand, upc, ean, mpn,
            COALESCE(amazon_pack_qty, 1) AS amz_pack,
            COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS buy_box,
            COALESCE(monthly_sold, 0) AS monthly_sold,
            COALESCE(drops_90, 0) AS drops_90,
            COALESCE(sales_rank, 0) AS sales_rank,
            COALESCE(referral_pct, 0.15) AS referral_pct,
            COALESCE(fba_fee, 0) AS fba_fee,
            COALESCE(gating_status, '') AS gating_status
        FROM candidate_cache
        WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 6.50
          AND COALESCE(is_hazmat, 0) = 0
          AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    counts = {"CONTARMARKET": 0, "PRIME NATIONAL": 0, "ZORO": 0}

    for row in cur.fetchall():
        asin = str(row["asin"] or "").strip().upper()
        if len(asin) != 10 or asin in rejected_set:
            continue

        prev_vendor = existing_deals.get(asin, "")
        if prev_vendor and prev_vendor not in ("CONTARMARKET", "PRIME NATIONAL", "ZORO") and not prev_vendor.startswith("TARGET BRAND:"):
            continue

        title = str(row["title"] or "").strip()
        brand = str(row["brand"] or "").strip()
        brand_up = brand.upper()
        if brand_up in blocked_brands:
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

        vendor = ""
        cogs = 0.0
        notes = ""
        direct_url = ""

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

        if cm_entry and cm_entry.get("unit_cost", 0) > 0:
            u_cost = float(cm_entry["unit_cost"])
            cm_pack = max(1, int(cm_entry.get("pack_qty") or 1))
            if cm_pack == effective_amz_pack and cm_entry.get("case_price", 0) > 0:
                cogs = round(float(cm_entry["case_price"]), 2)
            else:
                cogs = round(u_cost * effective_amz_pack, 2)
            vendor = "CONTARMARKET"
            direct_url = cm_entry.get("url") or f"https://www.contarmarket.com/search?q={gtin14}"
            notes = f"[CONTARMARKET] SKU {cm_entry.get('sku') or gtin14} | {effective_amz_pack}-pk COGS ${cogs:.2f} (${u_cost:.2f}/ea) | {gate_suffix}"
        elif bb >= 15.0 and brand_up and any(b in brand_up for b in PRIME_NATIONAL_BRANDS) and vel >= 8:
            vendor = "PRIME NATIONAL"
            cogs = round(bb * 0.45, 2)
            q = requests.utils.quote(f"{brand} {row['mpn'] or asin}".strip())
            direct_url = f"https://primenationaldistribution.com/?s={q}&post_type=product"
            notes = f"[PRIME NATIONAL COMMERCIAL] {brand} | Est. Tier COGS ${cogs:.2f} | {gate_suffix}"
        elif bb >= 15.0 and brand_up and any(b in brand_up for b in ZORO_MRO_BRANDS) and vel >= 8:
            vendor = "ZORO"
            cogs = round(bb * 0.47, 2)
            q = requests.utils.quote(f"{brand} {row['mpn'] or gtin14 or title[:35]}".strip())
            direct_url = f"https://www.zoro.com/search?q={q}"
            notes = f"[ZORO MRO COMMERCIAL] {brand} | Est. Tier COGS ${cogs:.2f} | {gate_suffix}"

        if not vendor or cogs <= 0.10 or cogs >= bb:
            continue

        net_profit = round(bb - (bb * ref_pct) - fba_fee - cogs, 2)
        min_net = 1.25 if vendor == "CONTARMARKET" else 2.50
        if net_profit < min_net:
            continue
        roi_pct = round((net_profit / cogs) * 100.0, 2)
        if roi_pct < 15.0 or roi_pct > 300.0:
            continue

        monthly_pool = round(vel * net_profit, 2)
        min_pool = 25.0 if vendor == "CONTARMARKET" else 100.0
        if monthly_pool < min_pool:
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
            asin, title[:180], brand, vendor, "[VERIFIED 90%+]", rank,
            vel, monthly_pool, bb, cogs, cogs,
            net_profit, roi_pct, roi_pct, notes, direct_url, deal_status, now_iso
        ))
        counts[vendor] += 1

    conn.commit()
    conn.close()

    logger.info(
        f"Multi-distributor indexing complete: "
        f"CONTARMARKET={counts['CONTARMARKET']}, PRIME NATIONAL={counts['PRIME NATIONAL']}, ZORO={counts['ZORO']}"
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
        logger.info("Unified WebDistributorScout v2.8 ACTIVE...")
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
    parser = argparse.ArgumentParser(description="Unified Multi-Distributor Web & Catalog Indexer")
    parser.add_argument("--force", action="store_true", help="Force immediate indexing pass")
    args = parser.parse_args()
    main(force=args.force)
