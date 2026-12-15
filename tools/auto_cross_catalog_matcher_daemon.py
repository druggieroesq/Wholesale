#!/usr/bin/env python3
"""
tools/auto_cross_catalog_matcher_daemon.py (v2.9 — Protected NEEDS_KEEPA_HYDRATION Staging)
------------------------------------------------------------------------------------------
Universal Cross-Catalog Matcher Daemon:
- Dynamically loads all normalized distributor & manufacturer catalogs from
  data/catalogs/wholesale_catalogs/indexed/ (*.parquet / *.csv).
- Falls back across `unit_cost` / `wholesale_cost` / `price` and `mpn_clean` / `mpn` / `sku` / `item_code`
  so zero normalized catalogs load 0 SKUs due to column naming differences.
- Extracts MPNs from both `candidate_cache.mpn` AND alphanumeric part tokens inside `title`.
- Stages unhydrated catalog hits with protected status `NEEDS_KEEPA_HYDRATION` so startup
  and sheet-push hygiene never prune them before Keepa hydration runs.
"""

import argparse
import fcntl
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

try:
    from config import MIN_MONTHLY_VELOCITY, MIN_MONTHLY_PROFIT_POOL, MIN_UNIT_NET_PROFIT
except Exception:
    MIN_MONTHLY_VELOCITY = 60
    MIN_MONTHLY_PROFIT_POOL = 500.00
    MIN_UNIT_NET_PROFIT = 3.00

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CrossCatalogMatcher: %(message)s"
)
logger = logging.getLogger("CrossCatalogMatcher")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
WHOLESALE_INDEXED = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
WHOLESALE_INDEXED.mkdir(parents=True, exist_ok=True)
LOCK_FILE = Path("/tmp/cross_catalog_matcher.lock")

NOISE_MPN_TOKENS: Set[str] = {
    "PACK", "CASE", "COUNT", "SIZE", "INCH", "FEET", "OZ", "LB", "LBS",
    "10PK", "12PK", "24PK", "50PK", "100PK", "16OZ", "32OZ", "12OZ", "24OZ",
    "BLACK", "WHITE", "BLUE", "RED", "GREEN", "STEEL", "HEAVY", "DUTY",
}


def normalize_gtin14(raw_val: Optional[object]) -> str:
    if raw_val is None:
        return ""
    s = str(raw_val).strip()
    if not s or s.lower() in ("nan", "none", "n/a", "null", "0"):
        return ""
    if "e+" in s.lower():
        try:
            s = f"{int(float(s))}"
        except Exception:
            pass
    if s.endswith(".0"):
        s = s[:-2]
    digits = re.sub(r"\D", "", s)
    if len(digits) < 8 or len(digits) > 14 or len(set(digits)) == 1:
        return ""
    return digits.zfill(14)


def clean_token(raw_val: Optional[object]) -> str:
    if raw_val is None:
        return ""
    s = str(raw_val).strip().upper()
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    return re.sub(r"[^A-Z0-9]", "", s)


def extract_title_mpns(title: str) -> List[str]:
    out: List[str] = []
    for tok in re.findall(r"\b[A-Za-z0-9-]{4,22}\b", title or ""):
        c = clean_token(tok)
        if len(c) < 4 or c in NOISE_MPN_TOKENS:
            continue
        if any(ch.isdigit() for ch in c) and (any(ch.isalpha() for ch in c) or len(c) >= 6):
            if c not in out:
                out.append(c)
    return out


def ensure_schema_and_backfill(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS rejected_asins (
            asin TEXT PRIMARY KEY,
            reason TEXT,
            rejected_at TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS verified_deals (
            asin TEXT PRIMARY KEY,
            title TEXT,
            brand TEXT,
            vendor TEXT,
            wholesale_cost REAL,
            buy_box_price REAL,
            net_profit REAL,
            roi_pct REAL,
            roi_percent REAL,
            sales_rank INTEGER,
            monthly_velocity INTEGER,
            monthly_profit_pool REAL,
            notes TEXT,
            direct_url TEXT,
            status TEXT DEFAULT 'ACTIVE',
            updated_at TEXT
        )
    """)
    for col_name, col_type in (
        ("roi_pct", "REAL"),
        ("roi_percent", "REAL"),
        ("sales_rank", "INTEGER"),
        ("monthly_velocity", "INTEGER"),
        ("monthly_profit_pool", "REAL"),
        ("direct_url", "TEXT"),
        ("status", "TEXT DEFAULT 'ACTIVE'"),
        ("updated_at", "TEXT"),
        ("notes", "TEXT"),
    ):
        try:
            cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} {col_type}")
        except sqlite3.OperationalError:
            pass

    cur.execute("PRAGMA table_info(candidate_cache)")
    cc_cols = {r[1] for r in cur.fetchall()}
    if cc_cols:
        vel_expr = (
            "COALESCE(NULLIF(c.monthly_sold, 0), ROUND((c.drops_90 / 3.0) * 1.15), 0)"
            if ("monthly_sold" in cc_cols and "drops_90" in cc_cols)
            else ("COALESCE(NULLIF(c.monthly_sold, 0), 0)" if "monthly_sold" in cc_cols else "0")
        )
        cur.execute(f"""
            UPDATE verified_deals
            SET
                monthly_velocity = COALESCE(
                    NULLIF(monthly_velocity, 0),
                    (SELECT {vel_expr} FROM candidate_cache c WHERE UPPER(TRIM(c.asin)) = UPPER(TRIM(verified_deals.asin))),
                    0
                ),
                monthly_profit_pool = ROUND(
                    COALESCE(
                        NULLIF(monthly_velocity, 0),
                        (SELECT {vel_expr} FROM candidate_cache c WHERE UPPER(TRIM(c.asin)) = UPPER(TRIM(verified_deals.asin))),
                        0
                    ) * COALESCE(net_profit, 0),
                    2
                ),
                roi_pct = COALESCE(roi_pct, roi_percent),
                roi_percent = COALESCE(roi_percent, roi_pct)
            WHERE (COALESCE(monthly_profit_pool, 0) <= 0 OR COALESCE(monthly_velocity, 0) <= 0)
              AND COALESCE(net_profit, 0) > 0
        """)
        if cur.rowcount > 0:
            logger.info(f"Backfilled monthly_velocity & monthly_profit_pool on {cur.rowcount:,} legacy verified_deals rows.")

    conn.commit()


def load_all_indexed_catalogs() -> Tuple[Dict[str, List[dict]], Dict[str, List[dict]]]:
    upc_index: Dict[str, List[dict]] = {}
    mpn_index: Dict[str, List[dict]] = {}

    files_by_stem: Dict[str, Path] = {}
    for f in sorted(WHOLESALE_INDEXED.glob("*_normalized.*")):
        if f.suffix.lower() in (".parquet", ".csv"):
            stem = f.stem
            if stem not in files_by_stem or f.suffix.lower() == ".parquet":
                files_by_stem[stem] = f

    total_skus = 0
    for stem, fpath in sorted(files_by_stem.items()):
        try:
            if fpath.suffix.lower() == ".parquet":
                df = pd.read_parquet(fpath)
            else:
                df = pd.read_csv(fpath, dtype=str, on_bad_lines="skip")
        except Exception as e:
            logger.warning(f"Skipping unreadable catalog {fpath.name}: {e}")
            continue

        if df is None or df.empty:
            continue

        file_skus = 0
        for _, r in df.iterrows():
            cost = 0.0
            for c_col in ("unit_cost", "wholesale_cost", "promo_unit_cost", "cost", "price"):
                if c_col in r and r[c_col] is not None:
                    try:
                        v = float(str(r[c_col]).replace("$", "").replace(",", "").strip())
                        if v > 0.01:
                            cost = v
                            break
                    except Exception:
                        continue
            if cost <= 0.01:
                continue

            vendor = str(r.get("vendor") or stem.replace("_normalized", "")).strip().upper()
            brand = str(r.get("brand") or vendor).strip()
            brand_clean = clean_token(brand)
            mpn_raw = str(r.get("mpn") or r.get("sku") or r.get("item_code") or "").strip()
            mpn_c = clean_token(r.get("mpn_clean") or r.get("clean_mpn") or mpn_raw)
            gtin14 = normalize_gtin14(r.get("upc_gtin14") or r.get("gtin14") or r.get("upc") or "")
            try:
                pack_qty = max(1, int(float(r.get("pack_qty") or r.get("case_qty") or 1)))
            except Exception:
                pack_qty = 1

            sku_rec = {
                "vendor": vendor,
                "brand": brand,
                "brand_clean": brand_clean,
                "mpn": mpn_raw or mpn_c,
                "mpn_clean": mpn_c,
                "gtin14": gtin14,
                "title": str(r.get("title") or "").strip(),
                "unit_cost": round(cost, 4),
                "pack_qty": pack_qty,
                "in_stock": str(r.get("in_stock") or "YES").strip().upper(),
                "direct_url": str(r.get("direct_url") or r.get("source_url") or "").strip(),
            }

            if gtin14:
                upc_index.setdefault(gtin14, []).append(sku_rec)
            if mpn_c and len(mpn_c) >= 4 and not mpn_c.startswith("ASP"):
                mpn_index.setdefault(mpn_c, []).append(sku_rec)
            file_skus += 1

        total_skus += file_skus
        logger.info(f"Loaded {file_skus:,} SKUs from {fpath.name}")

    logger.info(f"Catalog index ready: {total_skus:,} SKUs across {len(files_by_stem)} normalized catalogs.")
    return upc_index, mpn_index


def _brands_compatible(amz_brand: str, cat_brand: str, vendor: str) -> bool:
    ab = clean_token(amz_brand)
    cb = clean_token(cat_brand)
    vb = clean_token(vendor)
    if not ab or len(ab) < 2:
        return False
    if cb and cb != vb:
        return (ab in cb) or (cb in ab)
    return True


def _build_verification_notes(
    sku: dict,
    match_type: str,
    amz_pack: int,
    cat_pack: int,
    effective_unit_cost: float,
    bundle_cogs: float,
    net_profit: float,
    roi_pct: float,
    sales_rank: int,
    gating_status: str,
    unhydrated: bool = False,
) -> str:
    tags: List[str] = []
    if unhydrated:
        tags.append("[NEEDS KEEPA VELOCITY CHECK]")
    if amz_pack != cat_pack:
        tags.append(f"[VERIFY PACK SIZE: Amz {amz_pack}-pk vs Cat {cat_pack}-pk]")
    if match_type != "EXACT_UPC":
        tags.append("[VERIFY MPN / CROSS-REF]")
    if sku.get("in_stock") != "YES":
        tags.append("[VERIFY STOCK / MOQ]")
    if str(gating_status or "").upper() not in ("UNGATED", "APPROVED", "YES"):
        tags.append("[VERIFY GATING / LOA]")

    prefix = " ".join(tags) + " " if tags else "[EXACT UPC VERIFIED] "
    sku_label = f"SKU #{sku['mpn']}" if sku.get("mpn") else (f"GTIN {sku['gtin14']}" if sku.get("gtin14") else "Catalog Match")
    if amz_pack >= 2 and cat_pack == 1:
        math_str = (
            f"MATCHED ({match_type}) -> {sku['vendor']} ({sku_label}) | "
            f"{amz_pack}x ${effective_unit_cost:.2f}/ea = ${bundle_cogs:.2f} bundle COGS "
            f"(${net_profit:.2f} net | {roi_pct:.1f}% ROI)"
        )
    else:
        math_str = (
            f"MATCHED ({match_type}) -> {sku['vendor']} ({sku_label}) | "
            f"COGS ${bundle_cogs:.2f} (${net_profit:.2f} net | {roi_pct:.1f}% ROI)"
        )
    if sales_rank <= 0 or sales_rank > 900000:
        math_str += " | [VERIFY BSR]"
    return (prefix + math_str).strip()


def run_cross_catalog_match() -> int:
    if not os.path.exists(DB_PATH):
        logger.error(f"Database not found at {DB_PATH}")
        return 0

    lock_fp = open(LOCK_FILE, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another cross-catalog match pass is already running; skipping overlapping run.")
        lock_fp.close()
        return 0

    try:
        conn = sqlite3.connect(DB_PATH, timeout=60.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 60000")
        ensure_schema_and_backfill(conn)

        upc_index, mpn_index = load_all_indexed_catalogs()
        if not upc_index and not mpn_index:
            conn.close()
            logger.info("No indexed catalogs available yet; skipping match cycle.")
            return 0

        cur = conn.cursor()

        cur.execute("SELECT asin FROM rejected_asins")
        rejected_set = {str(r["asin"]).strip().upper() for r in cur.fetchall() if r["asin"]}

        cur.execute("SELECT asin, status FROM verified_deals")
        for r in cur.fetchall():
            a = str(r["asin"] or "").strip().upper()
            if str(r["status"] or "").upper() in ("REJECTED", "BLOCKED_IP_BRAND"):
                rejected_set.add(a)

        cur.execute("PRAGMA table_info(candidate_cache)")
        cand_cols = {row["name"] for row in cur.fetchall()}

        upc_col = "upc" if "upc" in cand_cols else ("ean" if "ean" in cand_cols else "''")
        mpn_col = "mpn" if "mpn" in cand_cols else ("part_number" if "part_number" in cand_cols else "''")
        pack_col = "amazon_pack_qty" if "amazon_pack_qty" in cand_cols else ("pack_count" if "pack_count" in cand_cols else "1")
        bb_col = "COALESCE(NULLIF(avg90_bb, 0), current_bb, 0)" if "avg90_bb" in cand_cols else "COALESCE(current_bb, 0)"
        vel_col = "COALESCE(monthly_sold, 0)" if "monthly_sold" in cand_cols else "0"
        d90_col = "COALESCE(drops_90, 0)" if "drops_90" in cand_cols else "0"
        rank_col = "COALESCE(sales_rank, 0)" if "sales_rank" in cand_cols else "0"
        ref_col = "COALESCE(referral_pct, 0.15)" if "referral_pct" in cand_cols else "0.15"
        fba_col = "COALESCE(fba_fee, 0)" if "fba_fee" in cand_cols else "0"
        gate_col = "COALESCE(gating_status, 'NO')" if "gating_status" in cand_cols else "'NO'"
        sel_col = "COALESCE(num_sellers, 2)" if "num_sellers" in cand_cols else "2"
        stat_col = "COALESCE(status, '')" if "status" in cand_cols else "''"

        cur.execute(f"""
            SELECT
                asin,
                title,
                brand,
                {stat_col} AS cand_status,
                {upc_col} AS raw_upc,
                {mpn_col} AS raw_mpn,
                {pack_col} AS amz_pack,
                {bb_col} AS buy_box,
                {vel_col} AS monthly_sold,
                {d90_col} AS drops_90,
                {rank_col} AS sales_rank,
                {ref_col} AS referral_pct,
                {fba_col} AS fba_fee,
                {gate_col} AS gating_status,
                {sel_col} AS num_sellers
            FROM candidate_cache
            WHERE COALESCE({stat_col}, '') NOT IN ('PRIVATE_LABEL_TRAP', 'BLOCKED_IP_BRAND', 'REJECTED_IP', 'OVERWEIGHT', 'HIGH_RETURN_CATEGORY')
        """)

        now_iso = datetime.now(timezone.utc).isoformat()
        matched_updates = 0
        unhydrated_queued = 0
        skipped_low_velocity = 0

        for row in cur.fetchall():
            asin = str(row["asin"] or "").strip().upper()
            if len(asin) != 10 or asin in rejected_set:
                continue

            title = str(row["title"] or "").strip()
            brand = str(row["brand"] or "").strip()
            bb = float(row["buy_box"] or 0.0)
            if not brand:
                continue

            ms = int(row["monthly_sold"] or 0)
            d90 = int(row["drops_90"] or 0)
            is_unhydrated = (ms == 0 and d90 == 0 and bb <= 0.0)
            vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)

            if not is_unhydrated and vel > 0 and vel < int(MIN_MONTHLY_VELOCITY):
                skipped_low_velocity += 1
                continue

            amz_pack = max(1, int(float(row["amz_pack"] or 1)))
            gtin14 = normalize_gtin14(row["raw_upc"])
            mpn_candidates: List[str] = []
            mpn_c = clean_token(row["raw_mpn"])
            if mpn_c and len(mpn_c) >= 4:
                mpn_candidates.append(mpn_c)
            for t_mpn in extract_title_mpns(title):
                if t_mpn not in mpn_candidates:
                    mpn_candidates.append(t_mpn)

            candidates: List[Tuple[str, dict]] = []
            if gtin14 and gtin14 in upc_index:
                for s in upc_index[gtin14]:
                    candidates.append(("EXACT_UPC", s))
            if not candidates:
                for mc in mpn_candidates:
                    if mc in mpn_index:
                        for s in mpn_index[mc]:
                            if _brands_compatible(brand, s["brand"], s["vendor"]):
                                candidates.append(("BRAND_MPN", s))
                        if candidates:
                            break

            if not candidates:
                continue

            best_offer = None
            for match_type, sku in candidates:
                cat_pack = max(1, int(sku.get("pack_qty") or 1))
                raw_unit_cost = float(sku["unit_cost"])

                if amz_pack > cat_pack and (amz_pack % cat_pack == 0):
                    multiplier = amz_pack // cat_pack
                    bundle_cogs = round(raw_unit_cost * multiplier, 2)
                    eff_unit = round(raw_unit_cost / cat_pack, 2)
                elif cat_pack > amz_pack and (cat_pack % amz_pack == 0):
                    divisor = cat_pack // amz_pack
                    bundle_cogs = round(raw_unit_cost / divisor, 2)
                    eff_unit = round(bundle_cogs / amz_pack, 2)
                else:
                    bundle_cogs = round(raw_unit_cost * amz_pack, 2) if (amz_pack > 1 and cat_pack == 1) else round(raw_unit_cost, 2)
                    eff_unit = round(bundle_cogs / amz_pack, 2)

                if bundle_cogs <= 0.05:
                    continue

                if bb > 0:
                    if bb < 12.0 or bundle_cogs >= bb:
                        continue
                    ref_pct = float(row["referral_pct"] or 0.15)
                    if ref_pct > 1.0:
                        ref_pct /= 100.0
                    fba_fee = float(row["fba_fee"] or 0.0) or max(3.50, bb * 0.18)
                    net_profit = round(bb - (bb * ref_pct) - fba_fee - bundle_cogs, 2)
                    if net_profit < float(MIN_UNIT_NET_PROFIT):
                        continue
                    roi_pct = round((net_profit / bundle_cogs) * 100.0, 2)
                    if roi_pct < 15.0 or roi_pct > 350.0:
                        continue
                else:
                    net_profit = round(float(MIN_UNIT_NET_PROFIT), 2)
                    roi_pct = 30.0

                if best_offer is None or net_profit > best_offer["net_profit"]:
                    best_offer = {
                        "match_type": match_type,
                        "sku": sku,
                        "cat_pack": cat_pack,
                        "eff_unit": eff_unit,
                        "bundle_cogs": bundle_cogs,
                        "net_profit": net_profit,
                        "roi_pct": roi_pct,
                    }

            if not best_offer:
                continue

            monthly_pool = round(vel * best_offer["net_profit"], 2) if vel > 0 else 0.0
            if vel > 0 and monthly_pool < float(MIN_MONTHLY_PROFIT_POOL):
                skipped_low_velocity += 1
                continue

            rank = int(row["sales_rank"] or 0)
            target_status = "ACTIVE" if (vel >= int(MIN_MONTHLY_VELOCITY) and bb >= 12.0) else "NEEDS_KEEPA_HYDRATION"
            if target_status == "NEEDS_KEEPA_HYDRATION":
                unhydrated_queued += 1

            notes = _build_verification_notes(
                sku=best_offer["sku"],
                match_type=best_offer["match_type"],
                amz_pack=amz_pack,
                cat_pack=best_offer["cat_pack"],
                effective_unit_cost=best_offer["eff_unit"],
                bundle_cogs=best_offer["bundle_cogs"],
                net_profit=best_offer["net_profit"],
                roi_pct=best_offer["roi_pct"],
                sales_rank=rank,
                gating_status=row["gating_status"],
                unhydrated=(target_status == "NEEDS_KEEPA_HYDRATION"),
            )

            cur.execute("""
                INSERT INTO verified_deals (
                    asin, title, brand, vendor, wholesale_cost, buy_box_price,
                    net_profit, roi_pct, roi_percent, sales_rank, monthly_velocity,
                    monthly_profit_pool, notes, direct_url, status, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(asin) DO UPDATE SET
                    title = COALESCE(NULLIF(excluded.title, ''), verified_deals.title),
                    brand = excluded.brand,
                    vendor = excluded.vendor,
                    wholesale_cost = excluded.wholesale_cost,
                    buy_box_price = COALESCE(NULLIF(excluded.buy_box_price, 0), verified_deals.buy_box_price),
                    net_profit = excluded.net_profit,
                    roi_pct = excluded.roi_pct,
                    roi_percent = excluded.roi_percent,
                    sales_rank = COALESCE(NULLIF(excluded.sales_rank, 0), verified_deals.sales_rank),
                    monthly_velocity = MAX(excluded.monthly_velocity, COALESCE(verified_deals.monthly_velocity, 0)),
                    monthly_profit_pool = MAX(excluded.monthly_profit_pool, COALESCE(verified_deals.monthly_profit_pool, 0)),
                    notes = excluded.notes,
                    direct_url = COALESCE(NULLIF(excluded.direct_url, ''), verified_deals.direct_url),
                    status = CASE WHEN verified_deals.status = 'REJECTED' THEN 'REJECTED' ELSE excluded.status END,
                    updated_at = excluded.updated_at
            """, (
                asin,
                title or best_offer["sku"]["title"][:180],
                brand,
                best_offer["sku"]["vendor"],
                best_offer["bundle_cogs"],
                bb,
                best_offer["net_profit"],
                best_offer["roi_pct"],
                best_offer["roi_pct"],
                rank,
                vel,
                monthly_pool,
                notes,
                best_offer["sku"]["direct_url"],
                target_status,
                now_iso,
            ))

            if "matched_vendor" in cand_cols and "wholesale_cost" in cand_cols:
                cur.execute("""
                    UPDATE candidate_cache
                    SET matched_vendor = ?, wholesale_cost = ?
                    WHERE asin = ?
                """, (best_offer["sku"]["vendor"], best_offer["bundle_cogs"], asin))

            matched_updates += 1

        conn.commit()
        conn.close()
        logger.info(
            f"Cross-catalog match pass complete: {matched_updates:,} matches upserted "
            f"({unhydrated_queued:,} staged in NEEDS_KEEPA_HYDRATION | skipped {skipped_low_velocity:,} low-velocity)."
        )
        return matched_updates
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


def run_daemon(interval_seconds: int = 1800) -> None:
    logger.info(f"Auto Cross-Catalog Matcher Daemon v2.9 ACTIVE (interval: {interval_seconds}s)...")
    while True:
        try:
            run_cross_catalog_match()
            time.sleep(interval_seconds)
        except KeyboardInterrupt:
            break
        except Exception as e:
            logger.error(f"Cross-catalog matcher error: {e}")
            time.sleep(30)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Universal Cross-Catalog Matcher Daemon v2.9")
    parser.add_argument("--run-once", action="store_true", help="Run a single match pass and exit")
    parser.add_argument("--interval", type=int, default=1800, help="Loop interval in seconds")
    args = parser.parse_args()

    if args.run_once:
        run_cross_catalog_match()
    else:
        run_daemon(interval_seconds=args.interval)
