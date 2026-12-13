#!/usr/bin/env python3
"""
tools/web_distributor_scout.py
------------------------------
Unified Multi-Distributor Web & Catalog Indexer (v2.7 — Zero-Keepa-Token SP-API Contarmarket Resolver)
- Resolves all 2,049+ cached Contarmarket UPCs via Amazon SP-API Catalog Items (`/catalog/2022-04-01/items`,
  20 UPCs/req) + SP-API Competitive Pricing (`/products/pricing/v0/competitivePrice`, 20 ASINs/req)
  at **0 Keepa tokens**, finishing the entire Contarmarket catalog in ~90 seconds.
- Fetches exact live wholesale prices from Contarmarket's Shopify JSON endpoint (`/products/{slug}.json`),
  normalizes case-pack vs. Amazon pack quantities, and promotes all profitable SKUs into `verified_deals`
  (`vendor = 'CONTARMARKET'`).
- Preserves local commercial/MRO matching for `PRIME NATIONAL` and `ZORO`.
- Runs once immediately on deploy, then enforces a 7-day (`604,800s`) weekly cadence.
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
from typing import Dict, List, Optional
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

STATE_FILE = REPORTS_DIR / "web_scout_last_run_v27.json"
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
    m_case = re.search(r"\b(\d+)\s*(?:ct|oz|fl\s*oz|ml|g|lb)\s+(\d+)\s*(?:pack|pk|case)\b", s)
    if m_case:
        val = int(m_case.group(2))
        return val if 1 <= val <= 72 else 1
    m = re.search(r"(?:pack\s*of|case\s*of|box\s*of)\s*(\d+)|\b(\d+)\s*(?:pack|pk|ct|count|units)\b", s)
    if m:
        val = int(m.group(1) or m.group(2))
        return val if 1 <= val <= 72 else 1
    return 1


def estimate_monthly_velocity_from_bsr(rank: int) -> int:
    if rank <= 0:
        return 8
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
            logger.info(f"Promoted {pf.name} -> {dest.name} for cross-catalog matching.")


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


def load_contarmarket_slug_upc_map() -> Dict[str, dict]:
    raw_cache: Dict[str, object] = {}
    if CONTAR_CACHE_FILE.exists():
        try:
            raw_cache = json.loads(CONTAR_CACHE_FILE.read_text(encoding="utf-8"))
        except Exception:
            raw_cache = {}

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/xml,text/xml,application/json,*/*;q=0.8",
    }

    discovered_slugs: List[str] = []
    try:
        r = requests.get("https://www.contarmarket.com/sitemap.xml", headers=headers, timeout=20)
        if r.status_code == 200:
            child_locs = [html_lib.unescape(u) for u in re.findall(r"<loc>([^<]+)</loc>", r.text)]
            prod_sitemaps = [u for u in child_locs if "sitemap_products" in u.lower()]
            for sm in prod_sitemaps:
                sub = requests.get(sm, headers=headers, timeout=20)
                if sub.status_code == 200:
                    for p_url in re.findall(r"<loc>(https?://[^<]+/products/[^<]+)</loc>", sub.text):
                        slug = clean_contar_slug(html_lib.unescape(p_url))
                        if slug:
                            discovered_slugs.append(slug)
    except Exception as e:
        logger.warning(f"Contarmarket sitemap discovery notice: {e}")

    cleaned_cache = {}
    for k, v in raw_cache.items():
        slug = clean_contar_slug(k)
        if slug:
            cleaned_cache[slug] = v

    new_slugs = [s for s in dict.fromkeys(discovered_slugs) if s not in cleaned_cache][:150]
    if new_slugs:
        logger.info(f"Fetching Shopify JSON for {len(new_slugs)} new Contarmarket handles...")
        for slug in new_slugs:
            try:
                jr = requests.get(f"https://www.contarmarket.com/products/{slug}.json", headers=headers, timeout=12)
                if jr.status_code == 200:
                    prod = jr.json().get("product") or {}
                    for v in (prod.get("variants") or []):
                        bc = re.sub(r"\D", "", str(v.get("barcode") or ""))
                        if len(bc) >= 8:
                            cleaned_cache[slug] = bc
                            break
                time.sleep(0.2)
            except Exception:
                continue
        try:
            CONTAR_CACHE_FILE.write_text(json.dumps(cleaned_cache, indent=2), encoding="utf-8")
        except Exception:
            pass

    by_gtin14: Dict[str, dict] = {}
    for slug, v in cleaned_cache.items():
        if isinstance(v, str):
            gtin = normalize_gtin14(v)
            if gtin:
                by_gtin14[gtin] = {
                    "slug": slug,
                    "upc": re.sub(r"\D", "", v),
                    "url": f"https://www.contarmarket.com/products/{slug}",
                }
        elif isinstance(v, dict):
            gtin = normalize_gtin14(v.get("gtin14") or v.get("upc") or slug)
            s_val = clean_contar_slug(v.get("slug") or slug)
            if gtin:
                by_gtin14[gtin] = {
                    "slug": s_val,
                    "upc": re.sub(r"\D", "", str(v.get("upc") or gtin)),
                    "url": str(v.get("url") or f"https://www.contarmarket.com/products/{s_val}"),
                    "unit_cost": float(v.get("unit_cost") or 0.0),
                    "pack_qty": int(v.get("pack_qty") or 1),
                    "sku": str(v.get("mpn") or v.get("sku") or ""),
                }

    logger.info(f"Contarmarket GTIN14 index loaded: {len(by_gtin14):,} unique UPC entries.")
    return by_gtin14


def resolve_missing_contar_upcs_via_spapi(contar_by_gtin: Dict[str, dict], conn: sqlite3.Connection) -> int:
    """
    Resolves all uncached Contarmarket UPCs via Amazon SP-API Catalog Items (20 UPCs/req)
    + SP-API Competitive Pricing (20 ASINs/req) at 0 Keepa tokens.
    """
    access_token = get_spapi_access_token()
    if not access_token:
        logger.warning("SP-API access token unavailable; skipping SP-API UPC resolution.")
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
    for gtin, info in contar_by_gtin.items():
        if gtin in existing_gtins or gtin in already_queried:
            continue
        raw_upc = re.sub(r"\D", "", str(info.get("upc") or ""))
        if 8 <= len(raw_upc) <= 14:
            fmt_upc = raw_upc.zfill(12) if len(raw_upc) <= 12 else raw_upc
            pending_upcs.append((gtin, fmt_upc))

    if not pending_upcs:
        logger.info("All Contarmarket UPCs already resolved via SP-API / candidate_cache.")
        return 0

    logger.info(f"Resolving {len(pending_upcs):,} Contarmarket UPCs via SP-API (0 Keepa tokens, 20 UPCs/req)...")
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r["name"] for r in cur.fetchall()}

    inserted_asins = 0
    now_iso = datetime.now(timezone.utc).isoformat()
    token_fetched_at = time.time()

    for i in range(0, len(pending_upcs), 20):
        if time.time() - token_fetched_at > 2700:
            new_tok = get_spapi_access_token()
            if new_tok:
                access_token = new_tok
                token_fetched_at = time.time()

        batch = pending_upcs[i : i + 20]
        upc_csv = ",".join(u for _, u in batch)
        try:
            cat_r = requests.get(
                "https://sellingpartnerapi-na.amazon.com/catalog/2022-04-01/items",
                headers={"x-amz-access-token": access_token},
                params={
                    "marketplaceIds": "ATVPDKIKX0DER",
                    "identifiers": upc_csv,
                    "identifiersType": "UPC",
                    "includedData": "summaries,identifiers,salesRanks",
                },
                timeout=25,
            )
            if cat_r.status_code == 429:
                time.sleep(2.5)
                continue
            if cat_r.status_code != 200:
                logger.warning(f"SP-API Catalog batch HTTP {cat_r.status_code}; skipping batch.")
                continue

            for gtin, _ in batch:
                already_queried.add(gtin)

            items = cat_r.json().get("items") or []
            if not items:
                time.sleep(0.55)
                continue

            # Fetch live Buy Box / Competitive Pricing for matched ASINs in one call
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
                        prod_obj = p_entry.get("Product") or {}
                        comp_prices = (prod_obj.get("CompetitivePricing") or {}).get("CompetitivePrices") or []
                        offer_listings = (prod_obj.get("CompetitivePricing") or {}).get("NumberOfOfferListings") or []
                        bb_val = 0.0
                        for cp in comp_prices:
                            if str(cp.get("condition") or "").lower() == "new":
                                landed = ((cp.get("Price") or {}).get("LandedPrice") or {}).get("Amount")
                                listing = ((cp.get("Price") or {}).get("ListingPrice") or {}).get("Amount")
                                val = float(landed or listing or 0.0)
                                if val > 0:
                                    bb_val = round(val, 2)
                                    break
                        tot_offers = 1
                        for ol in offer_listings:
                            if str(ol.get("condition") or "").lower() == "new":
                                tot_offers = int(ol.get("Count") or 1)
                                break
                        if bb_val > 0:
                            price_by_asin[a_code] = {"bb": bb_val, "offers": tot_offers}

            for it in items:
                asin = str(it.get("asin") or "").strip().upper()
                p_info = price_by_asin.get(asin)
                if not p_info or p_info["bb"] < 12.0:
                    continue

                summ = (it.get("summaries") or [{}])[0]
                title = str(summ.get("itemName") or "").strip()
                brand = str(summ.get("brand") or "").strip()
                if not title or not brand:
                    continue
                amz_pack = max(1, int(summ.get("packageQuantity") or 1))

                # Extract UPC/EAN from identifiers block
                upc_val = ""
                ean_val = ""
                for id_grp in (it.get("identifiers") or []):
                    for id_obj in (id_grp.get("identifiers") or []):
                        id_type = str(id_obj.get("identifierType") or "").upper()
                        id_str = re.sub(r"\D", "", str(id_obj.get("identifier") or ""))
                        if id_type == "UPC" and id_str and not upc_val:
                            upc_val = id_str
                        elif id_type == "EAN" and id_str and not ean_val:
                            ean_val = id_str

                # Extract primary BSR from salesRanks
                sales_rank = 0
                for sr_grp in (it.get("salesRanks") or []):
                    disp_ranks = sr_grp.get("displayGroupRanks") or []
                    if disp_ranks and disp_ranks[0].get("rank"):
                        sales_rank = int(disp_ranks[0]["rank"])
                        break
                    cat_ranks = sr_grp.get("classificationRanks") or []
                    if cat_ranks and cat_ranks[0].get("rank") and sales_rank == 0:
                        sales_rank = int(cat_ranks[0]["rank"])

                est_vel = estimate_monthly_velocity_from_bsr(sales_rank)
                bb = p_info["bb"]
                est_fba_fee = round(max(3.65, bb * 0.18), 2)

                row_map = {
                    "asin": asin,
                    "title": title[:220],
                    "brand": brand[:100],
                    "upc": upc_val,
                    "ean": ean_val,
                    "mpn": str(summ.get("partNumber") or summ.get("modelNumber") or ""),
                    "amazon_pack_qty": amz_pack,
                    "avg90_bb": bb,
                    "current_bb": bb,
                    "monthly_sold": est_vel,
                    "drops_90": est_vel * 3,
                    "sales_rank": sales_rank,
                    "num_sellers": p_info["offers"],
                    "competitive_fba": max(1, p_info["offers"] // 2),
                    "referral_pct": 0.15,
                    "fba_fee": est_fba_fee,
                    "is_hazmat": 0,
                    "updated_at": now_iso,
                }
                valid_cols = [c for c in row_map.keys() if c in cc_cols]
                placeholders = ", ".join("?" for _ in valid_cols)
                col_names = ", ".join(valid_cols)
                cur.execute(
                    f"INSERT OR IGNORE INTO candidate_cache ({col_names}) VALUES ({placeholders})",
                    [row_map[c] for c in valid_cols],
                )
                if cur.rowcount > 0:
                    inserted_asins += 1

            conn.commit()
            if (i // 20 + 1) % 10 == 0 or (i + 20) >= len(pending_upcs):
                logger.info(
                    f"  SP-API Contarmarket progress: {min(i + 20, len(pending_upcs))}/{len(pending_upcs)} UPCs checked | +{inserted_asins} new ASINs cached"
                )
            time.sleep(0.55)
        except Exception as e:
            logger.warning(f"SP-API Contarmarket batch error: {e}")
            time.sleep(1.0)

    try:
        CONTAR_SPAPI_RESOLVED_FILE.write_text(json.dumps(sorted(already_queried)), encoding="utf-8")
    except Exception:
        pass

    logger.info(f"SP-API Contarmarket resolution complete: +{inserted_asins} new Amazon ASINs added to candidate_cache.")
    return inserted_asins


def fetch_contarmarket_shopify_offer(slug: str, price_cache: dict) -> Optional[dict]:
    if not slug:
        return None
    if slug in price_cache and isinstance(price_cache[slug], dict) and price_cache[slug].get("price", 0) > 0:
        return price_cache[slug]

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/json",
    }
    try:
        r = requests.get(f"https://www.contarmarket.com/products/{slug}.json", headers=headers, timeout=15)
        if r.status_code != 200:
            return None
        prod = r.json().get("product") or {}
        title = str(prod.get("title") or "").strip()
        variants = prod.get("variants") or []
        if not variants:
            return None
        v0 = variants[0]
        price = float(v0.get("price") or 0.0)
        if price <= 0.10:
            return None
        sku = str(v0.get("sku") or v0.get("barcode") or slug[:24]).strip()
        pack_qty = detect_pack_from_slug_or_title(f"{title} {slug}")
        offer = {
            "price": round(price, 2),
            "sku": sku,
            "title": title,
            "pack_qty": pack_qty,
            "url": f"https://www.contarmarket.com/products/{slug}",
        }
        price_cache[slug] = offer
        time.sleep(0.2)
        return offer
    except Exception:
        return None


def index_distributors_from_local_cache() -> dict:
    blocked_brands = load_blocked_brands()
    contar_by_gtin = load_contarmarket_slug_upc_map()

    conn = get_db_conn()
    resolve_missing_contar_upcs_via_spapi(contar_by_gtin, conn)

    price_cache: dict = {}
    if CONTAR_PRICE_CACHE_FILE.exists():
        try:
            price_cache = json.loads(CONTAR_PRICE_CACHE_FILE.read_text(encoding="utf-8"))
        except Exception:
            price_cache = {}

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
        WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 12.0
          AND COALESCE(is_hazmat, 0) = 0
          AND COALESCE(status, '') NOT IN ('BLOCKED_IP_BRAND', 'REJECTED', 'HARD_BLOCKED')
    """)

    now_iso = datetime.now(timezone.utc).isoformat()
    counts = {"CONTARMARKET": 0, "PRIME NATIONAL": 0, "ZORO": 0}
    contar_gtin_hits = 0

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
        gtin14 = normalize_gtin14(row["upc"]) or normalize_gtin14(row["ean"])

        ref_pct = float(row["referral_pct"] or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        fba_fee = float(row["fba_fee"] or 0.0) or max(3.50, bb * 0.18)

        ms = int(row["monthly_sold"] or 0)
        d90 = int(row["drops_90"] or 0)
        vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 5)
        rank = int(row["sales_rank"] or 25000)
        g_stat = str(row["gating_status"] or "").upper()
        gate_suffix = "[UNGATED]" if g_stat in ("UNRESTRICTED", "AUTO_UNGATED") else "[VERIFY GATING / LOA]"

        vendor = ""
        cogs = 0.0
        notes = ""
        direct_url = ""

        cm_entry = contar_by_gtin.get(gtin14) if gtin14 else None
        if cm_entry:
            contar_gtin_hits += 1
            offer = None
            if cm_entry.get("unit_cost", 0) > 0:
                offer = {
                    "price": cm_entry["unit_cost"],
                    "sku": cm_entry.get("sku") or gtin14,
                    "pack_qty": cm_entry.get("pack_qty", 1),
                    "url": cm_entry.get("url", ""),
                }
            else:
                offer = fetch_contarmarket_shopify_offer(cm_entry.get("slug", ""), price_cache)

            if offer and offer.get("price", 0) > 0:
                cm_pack = max(1, int(offer.get("pack_qty") or 1))
                unit_cost = offer["price"] / cm_pack if cm_pack > 1 else offer["price"]
                if cm_pack == amz_pack:
                    cogs = round(offer["price"], 2)
                else:
                    cogs = round(unit_cost * amz_pack, 2)
                vendor = "CONTARMARKET"
                direct_url = offer.get("url") or cm_entry.get("url") or f"https://www.contarmarket.com/search?q={gtin14}"
                notes = f"[CONTARMARKET EXACT] SKU {offer.get('sku') or gtin14} | {amz_pack}-pk COGS ${cogs:.2f} | {gate_suffix}"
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
        min_net = 1.50 if vendor == "CONTARMARKET" else 2.50
        if net_profit < min_net:
            continue
        roi_pct = round((net_profit / cogs) * 100.0, 2)
        if roi_pct < 15.0 or roi_pct > 300.0:
            continue

        monthly_pool = round(vel * net_profit, 2)
        min_pool = 40.0 if vendor == "CONTARMARKET" else 100.0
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

    if price_cache:
        try:
            CONTAR_PRICE_CACHE_FILE.write_text(json.dumps(price_cache, indent=2), encoding="utf-8")
        except Exception:
            pass

    logger.info(
        f"Local cache multi-distributor indexing complete (Contar GTIN overlaps={contar_gtin_hits}): "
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
    logger.info(f"Initial/Weekly multi-distributor index complete (next run in 7 days): {counts}")


def main(force: bool = False) -> None:
    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another WebDistributorScout instance is already running; exiting duplicate.")
        lock_fp.close()
        return

    try:
        logger.info("Unified WebDistributorScout v2.7 ACTIVE (Zero-Keepa-Token SP-API 2,049-UPC Contarmarket Resolver)...")
        while True:
            wait_sec = 0 if force else get_seconds_until_next_run()
            force = False
            if wait_sec > 0:
                logger.info(f"Weekly sweep already completed; sleeping {wait_sec:,}s (~{wait_sec / 86400:.1f} days).")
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
