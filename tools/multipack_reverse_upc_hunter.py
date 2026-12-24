#!/usr/bin/env python3
"""
tools/multipack_reverse_upc_hunter.py (v3.9 — Free /token Pre-Flight Gate + Smaller Batch Size + 2-Stage Funnel)
-----------------------------------------------------------------------------------------------------------------
Reverse-maps wholesale distributor catalogs against Amazon US using Keepa API in a 2-stage funnel:
  - Pass 1 (Catalog Sweep): `stats=90` WITHOUT `buybox=1` (1 token/SKU -> 3x throughput).
    Still receives full offerCountFBA, offerCountFBM, totalOfferCount, Amazon retail presence,
    monthlySold, BSR drops, avg90 pricing, and FBA fees.
  - Pass 2 (Optional Finalists Only, `--verify-buybox-finalists`): `stats=90&buybox=1` (3 tokens/SKU)
    only on SKUs that pass all profit, velocity, low-competition, and 15% COGS gates.

v3.9 Upgrades:
- Adds `wait_for_keepa_tokens()` pre-flight check against `https://api.keepa.com/token` (free call).
  Calculates exact sleep seconds from `refillIn` / `refillRate` so the script waits cleanly for
  refills instead of triggering HTTP 429 rate-limit bounces.
- Lowers default `--batch-size` from 100 to 25 (max 100) so batches clear quickly on 20 tok/min plans.
- Preserves v3.8 `upc_gtin14` support, duplicate Parquet skipping, and 15% COGS floor.
"""

import argparse
import fcntl
import json
import logging
import math
import os
import re
import sqlite3
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] ReverseUPCHunter: %(message)s",
)
logger = logging.getLogger("ReverseUPCHunter")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
BLOCKLIST_PATH = DATA_DIR / "ip_blocklist.json"
HUNTER_LOCK = Path("/tmp/multipack_reverse_upc_hunter.lock")

KEEPA_API_KEY = (os.getenv("KEEPA_API_KEY") or "").strip()
KEEPA_PRODUCT_URL = "https://api.keepa.com/product"
KEEPA_TOKEN_URL = "https://api.keepa.com/token"
KEEPA_DOMAIN_US = 1

MIN_VELOCITY = int(os.getenv("MIN_MONTHLY_VELOCITY", "30"))
MIN_NET_PROFIT = float(os.getenv("MIN_UNIT_NET_PROFIT", "2.50"))
MIN_PROFIT_POOL = float(os.getenv("MIN_MONTHLY_PROFIT_POOL", "100.00"))
MIN_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))
MAX_FBA_SELLERS = int(os.getenv("MAX_FBA_SELLERS", "6"))
MIN_TOKEN_FLOOR = int(os.getenv("KEEPA_MIN_TOKEN_FLOOR", "5"))
MAX_TOKEN_WAIT_SECONDS = int(os.getenv("KEEPA_MAX_TOKEN_WAIT_SECONDS", "900"))

EXCLUDED_VENDORS = {"ZORO", "MIDLAND", "MIDLAND METAL"}
SKIP_DUPLICATE_PARQUETS = {
    "atlantic_normalized.parquet",
    "jb_normalized.parquet",
    "global_normalized.parquet",
    "lollicup_normalized.parquet",
    "motion_normalized.parquet",
    "midland_normalized.parquet",
    "midland_metal_normalized.parquet",
}


def norm_brand(text: Any) -> str:
    s = unicodedata.normalize("NFKD", str(text or ""))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = s.upper().replace("'", "").replace("’", "").replace(".", "")
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def normalize_upc(val: Any) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if not digits or len(set(digits)) <= 1:
        return ""
    if len(digits) == 14 and digits.startswith("00"):
        digits = digits[2:]
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    elif len(digits) == 11:
        digits = "0" + digits
    return digits if len(digits) in (12, 13, 14) else ""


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
    return {b for b in blocked if b}


def is_brand_blocked(brand: str, blocked: Set[str]) -> bool:
    b = norm_brand(brand)
    if not b or len(b) < 2:
        return True
    if b in blocked:
        return True
    for blk in blocked:
        if len(blk) >= 5 and (b == blk or b.startswith(blk + " ") or (" " + blk) in b):
            return True
    return False


def wait_for_keepa_tokens(needed: int) -> int:
    """
    Free pre-flight check against Keepa `/token`.
    Sleeps cleanly until `tokensLeft >= needed + MIN_TOKEN_FLOOR` instead of hitting HTTP 429.
    Returns the last observed `tokensLeft` (or -1 if timeout/unreachable).
    """
    if not KEEPA_API_KEY:
        return -1

    target = max(1, needed + MIN_TOKEN_FLOOR)
    waited = 0.0

    while waited <= MAX_TOKEN_WAIT_SECONDS:
        try:
            resp = requests.get(KEEPA_TOKEN_URL, params={"key": KEEPA_API_KEY}, timeout=15)
            resp.raise_for_status()
            data = resp.json()
            tokens_left = int(data.get("tokensLeft", 0))
            refill_in_ms = int(data.get("refillIn", 60000))
            refill_rate = max(1, int(data.get("refillRate", 20)))

            if tokens_left >= target:
                return tokens_left

            deficit = target - tokens_left
            refill_in_s = max(2.0, refill_in_ms / 1000.0)
            # Each minute refills `refill_rate` tokens
            est_wait_s = refill_in_s if deficit <= refill_rate else (refill_in_s + math.ceil((deficit - refill_rate) / refill_rate) * 60.0)
            sleep_s = min(90.0, max(5.0, est_wait_s))

            logger.info(
                f"Keepa token gate: tokensLeft={tokens_left} < target={target} "
                f"(refillRate={refill_rate}/min, refillIn={refill_in_s:.0f}s) — sleeping {sleep_s:.0f}s..."
            )
            time.sleep(sleep_s)
            waited += sleep_s
        except Exception as exc:
            logger.warning(f"Keepa /token check failed ({exc}); sleeping 15s...")
            time.sleep(15)
            waited += 15

    logger.warning(f"Timed out waiting {MAX_TOKEN_WAIT_SECONDS}s for Keepa tokens.")
    return -1


def keepa_get_products(
    codes: List[str],
    code_type: str = "code",
    use_buybox: bool = False,
) -> Tuple[List[Dict[str, Any]], int]:
    """
    Queries Keepa /product in batches up to 100 codes with a free `/token` pre-flight gate.
    - Pass 1 (`use_buybox=False`): `stats=90` -> 1 token/SKU (3x faster scanning).
    - Pass 2 (`use_buybox=True`):  `stats=90&buybox=1` -> 3 tokens/SKU (finalists only).
    """
    if not KEEPA_API_KEY or not codes:
        return [], 0

    batch = codes[:100]
    est_cost = len(batch) * (3 if use_buybox else 1)

    tokens_ready = wait_for_keepa_tokens(est_cost)
    if tokens_ready == -1:
        return [], -1

    params: Dict[str, Any] = {
        "key": KEEPA_API_KEY,
        "domain": KEEPA_DOMAIN_US,
        code_type: ",".join(batch),
        "stats": 90,
        "history": 0,
    }
    if use_buybox:
        params["buybox"] = 1

    for attempt in range(1, 4):
        try:
            resp = requests.get(KEEPA_PRODUCT_URL, params=params, timeout=45)
            if resp.status_code == 429:
                wait_s = 20 * attempt
                logger.warning(f"Keepa HTTP 429 (unexpected after gate) — sleeping {wait_s}s (attempt {attempt}/3)...")
                time.sleep(wait_s)
                wait_for_keepa_tokens(est_cost)
                continue
            resp.raise_for_status()
            data = resp.json()
            tokens_left = int(data.get("tokensLeft", 0))
            return data.get("products") or [], tokens_left
        except Exception as exc:
            logger.warning(f"Keepa request error (attempt {attempt}/3): {exc}")
            time.sleep(3 * attempt)

    return [], -1


def extract_keepa_metrics(prod: Dict[str, Any]) -> Dict[str, Any]:
    """Extracts pricing, competition, and velocity cleanly without requiring buybox=1."""
    stats = prod.get("stats") or {}
    current = stats.get("current") or []
    avg90 = stats.get("avg90") or []

    def _cents(arr: List[Any], idx: int) -> float:
        if idx < len(arr) and arr[idx] is not None and arr[idx] > 0:
            return round(float(arr[idx]) / 100.0, 2)
        return 0.0

    amz_price = _cents(current, 0)
    new_price = _cents(current, 1)
    bb_price = _cents(current, 18)
    avg90_bb = _cents(avg90, 18) or _cents(avg90, 1)

    active_prices = [p for p in (bb_price, new_price) if p > 0]
    effective_price = min(active_prices) if active_prices else (avg90_bb or 0.0)
    if avg90_bb > 0 and effective_price > 0:
        effective_price = min(effective_price, avg90_bb)

    fba_sellers = int(prod.get("offerCountFBA") or stats.get("offerCountFBA") or 0)
    fbm_sellers = int(prod.get("offerCountFBM") or stats.get("offerCountFBM") or 0)
    total_offers = int(prod.get("totalOfferCount") or stats.get("totalOfferCount") or (fba_sellers + fbm_sellers))

    monthly_sold = int(prod.get("monthlySold") or 0)
    drops90 = int(stats.get("salesRankDrops90") or 0)
    velocity = monthly_sold if monthly_sold > 0 else (max(1, round((drops90 / 3.0) * 1.15)) if drops90 > 0 else 0)

    fba_fees_raw = prod.get("fbaFees") or {}
    pick_pack = float(fba_fees_raw.get("pickAndPackFee") or 0) / 100.0 if isinstance(fba_fees_raw, dict) else 0.0
    fba_fee = round(pick_pack, 2) if pick_pack > 0 else round(max(3.50, effective_price * 0.17), 2)

    bb_seller = str(stats.get("buyBoxSellerId") or prod.get("buyBoxSellerId") or "")
    amazon_has_bb = (bb_seller == "ATVPDKIKX0DER") or (amz_price > 0 and bb_price > 0 and abs(amz_price - bb_price) <= 0.10)

    return {
        "asin": str(prod.get("asin") or "").strip().upper(),
        "title": str(prod.get("title") or "").strip()[:180],
        "brand": str(prod.get("brand") or "").strip(),
        "effective_price": effective_price,
        "amz_price": amz_price,
        "fba_sellers": max(0, fba_sellers),
        "fbm_sellers": max(0, fbm_sellers),
        "total_offers": max(0, total_offers),
        "velocity": velocity,
        "bsr": int(current[3]) if len(current) > 3 and current[3] and current[3] > 0 else 0,
        "fba_fee": fba_fee,
        "amazon_has_bb": amazon_has_bb,
        "upc_list": [normalize_upc(u) for u in (prod.get("upcList") or []) if normalize_upc(u)],
    }


def load_candidate_rows(vendors: List[str], max_per_vendor: int) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    allowed = {v.strip().upper() for v in vendors if v.strip() and v.strip().upper() not in EXCLUDED_VENDORS}

    if not INDEXED_DIR.exists():
        return rows

    for pq in sorted(INDEXED_DIR.glob("*_normalized.parquet")):
        if pq.name in SKIP_DUPLICATE_PARQUETS:
            continue
        try:
            df = pd.read_parquet(pq)
        except Exception:
            continue
        if df.empty or "vendor" not in df.columns:
            continue
        vendor_val = str(df["vendor"].iloc[0] or "").strip().upper()
        if any(bad in vendor_val for bad in EXCLUDED_VENDORS):
            continue
        if allowed and not any(a in vendor_val or vendor_val in a for a in allowed):
            continue

        upc_cols = [c for c in ("upc", "upc_raw", "upc_gtin14", "gtin14") if c in df.columns]
        if not upc_cols:
            continue

        def _best_upc(row: pd.Series) -> str:
            for c in upc_cols:
                u = normalize_upc(row.get(c))
                if u:
                    return u
            return ""

        df["_norm_upc"] = df[upc_cols].apply(_best_upc, axis=1)
        valid = df[df["_norm_upc"] != ""].drop_duplicates(subset=["_norm_upc"]).head(max_per_vendor)
        if not valid.empty:
            logger.info(f"  -> {pq.name}: loaded {len(valid):,} unique UPC rows ({vendor_val})")
        for rec in valid.to_dict(orient="records"):
            cost = float(rec.get("wholesale_cost") or rec.get("unit_cost") or 0.0)
            if cost <= 0.05:
                continue
            rows.append({
                "vendor": vendor_val,
                "brand": str(rec.get("brand") or ""),
                "upc": rec["_norm_upc"],
                "mpn": str(rec.get("mpn") or rec.get("sku") or ""),
                "title": str(rec.get("title") or ""),
                "wholesale_cost": cost,
                "pack_qty": max(1, int(float(rec.get("pack_qty") or 1))),
                "direct_url": str(rec.get("direct_url") or ""),
            })
    return rows


def upsert_verified_deal(conn: sqlite3.Connection, row: Dict[str, Any]) -> None:
    cols = {r[1] for r in conn.execute("PRAGMA table_info(verified_deals)").fetchall()}
    if not cols:
        return
    now_iso = datetime.now(timezone.utc).isoformat()
    row["created_at"] = now_iso
    row["updated_at"] = now_iso
    use_cols = [c for c in cols if c in row]
    conn.execute(
        f"INSERT OR REPLACE INTO verified_deals ({','.join(use_cols)}) VALUES ({','.join('?' for _ in use_cols)})",
        [row[c] for c in use_cols],
    )


def run_hunter(
    vendors: List[str],
    max_per_vendor: int = 500,
    batch_size: int = 25,
    verify_buybox_finalists: bool = False,
) -> None:
    if not KEEPA_API_KEY:
        logger.error("KEEPA_API_KEY missing; aborting.")
        return

    batch_size = max(1, min(100, int(batch_size)))
    blocked = load_blocked_brands()
    candidates = load_candidate_rows(vendors, max_per_vendor=max_per_vendor)
    logger.info(
        f"Loaded {len(candidates):,} unique-UPC catalog rows for Pass 1 "
        f"(batch_size={batch_size} | stats=90, NO buybox=1 -> 1 token/SKU | "
        f"verify_buybox_finalists={verify_buybox_finalists})."
    )
    if not candidates:
        return

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")

    promoted = 0
    quarantined = 0
    finalists: List[Dict[str, Any]] = []

    for i in range(0, len(candidates), batch_size):
        chunk = candidates[i : i + batch_size]
        upc_map = {c["upc"]: c for c in chunk}
        products, tokens_left = keepa_get_products(list(upc_map.keys()), code_type="code", use_buybox=False)

        for prod in products:
            m = extract_keepa_metrics(prod)
            if not m["asin"] or m["effective_price"] < 8.50:
                continue
            if is_brand_blocked(m["brand"], blocked):
                continue
            if m["velocity"] < MIN_VELOCITY:
                continue
            if m["fba_sellers"] > MAX_FBA_SELLERS:
                continue

            matched_cand = None
            for u in m["upc_list"]:
                if u in upc_map:
                    matched_cand = upc_map[u]
                    break
            if not matched_cand:
                continue

            ws_cost = matched_cand["wholesale_cost"]
            if ws_cost >= m["effective_price"]:
                continue

            cogs_ratio = ws_cost / m["effective_price"]
            ref_fee = m["effective_price"] * (0.08 if m["effective_price"] < 10.0 else 0.15)
            net_profit = round(m["effective_price"] - ref_fee - m["fba_fee"] - ws_cost, 2)
            roi_pct = round((net_profit / max(0.01, ws_cost)) * 100.0, 1)
            our_share = max(1.0, m["velocity"] / float(m["fba_sellers"] + 1))
            your_pool = round(our_share * net_profit, 2)

            if net_profit < MIN_NET_PROFIT or roi_pct < 20.0 or your_pool < MIN_PROFIT_POOL:
                continue

            status = "QUARANTINED_PACK_CHECK" if cogs_ratio < MIN_COGS_RATIO else "ACTIVE"
            if status == "QUARANTINED_PACK_CHECK":
                quarantined += 1
            else:
                promoted += 1

            deal = {
                "asin": m["asin"],
                "title": m["title"] or matched_cand["title"][:180],
                "brand": norm_brand(m["brand"] or matched_cand["brand"]),
                "vendor": matched_cand["vendor"],
                "mpn": matched_cand["mpn"],
                "upc": matched_cand["upc"],
                "wholesale_cost": ws_cost,
                "buy_box_price": m["effective_price"],
                "net_profit": net_profit,
                "roi_pct": roi_pct,
                "roi_percent": roi_pct,
                "monthly_velocity": m["velocity"],
                "monthly_profit_pool": round(m["velocity"] * net_profit, 2),
                "competitive_fba": m["fba_sellers"],
                "fbm_sellers": m["fbm_sellers"],
                "sales_rank": m["bsr"],
                "direct_url": matched_cand["direct_url"],
                "confidence_tier": "[0-FBA CATALOG LEAD]" if m["fba_sellers"] == 0 else "[VERIFIED WHOLESALE]",
                "notes": (
                    f"[HAS UPC] Pass 1 (1 tok/SKU) | {m['fba_sellers']} FBA / {m['fbm_sellers']} FBM | "
                    f"COGS {cogs_ratio * 100:.1f}% | Pool ${your_pool:.2f}/mo"
                ),
                "status": status,
            }
            if verify_buybox_finalists and status == "ACTIVE":
                finalists.append(deal)
            else:
                upsert_verified_deal(conn, deal)

        conn.commit()
        logger.info(
            f"Pass 1 progress: {min(i + batch_size, len(candidates))}/{len(candidates)} | "
            f"promoted={promoted} | quarantined={quarantined} | tokensLeft={tokens_left}"
        )

    # Pass 2: Finalists Only with buybox=1 (3 tokens/SKU)
    if verify_buybox_finalists and finalists:
        p2_batch = max(1, min(batch_size, 30))
        logger.info(
            f"Running Pass 2 (buybox=1, 3 tok/SKU, batch_size={p2_batch}) on {len(finalists)} finalist ASINs..."
        )
        for j in range(0, len(finalists), p2_batch):
            f_chunk = finalists[j : j + p2_batch]
            f_map = {d["asin"]: d for d in f_chunk}
            products, tokens_left = keepa_get_products(list(f_map.keys()), code_type="asin", use_buybox=True)
            for prod in products:
                m = extract_keepa_metrics(prod)
                deal = f_map.get(m["asin"])
                if not deal:
                    continue
                if m["amazon_has_bb"]:
                    deal["notes"] = f"[AMZ ON BUYBOX] | {deal['notes']}"
                    deal["status"] = "MANUAL_REVIEW"
                else:
                    deal["notes"] = f"[PASS 2 BB VERIFIED] | {deal['notes']}"
                upsert_verified_deal(conn, deal)
            conn.commit()
            logger.info(
                f"Pass 2 progress: {min(j + p2_batch, len(finalists))}/{len(finalists)} | tokensLeft={tokens_left}"
            )

    conn.close()
    logger.info(f"DONE: promoted={promoted} | quarantined={quarantined} | pass2_finalists={len(finalists)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Multipack Reverse UPC Hunter v3.9 (Free /token Gate + 2-Stage Funnel)")
    parser.add_argument(
        "--vendors",
        type=str,
        default="PetEdge,Fastenal,Ferguson,Marlo Beauty Supply,Atlantic Spice,JB Tools,Prime National,Contarmarket,BCI,Affirma,Frontier Co-op,EE Distribution,Global Industrial,MSC Direct,Motion Industries,Imperial Dade,Clearbrand,LollicupStore,Wawak,WeinersLtd",
        help="Comma-separated list of vendors to scan",
    )
    parser.add_argument("--max-per-vendor", type=int, default=500, help="Max unique UPCs per vendor per run")
    parser.add_argument("--batch-size", type=int, default=25, help="UPCs per Keepa batch (default 25, max 100)")
    parser.add_argument(
        "--verify-buybox-finalists",
        action="store_true",
        help="Run Pass 2 (buybox=1, 3 tokens/SKU) on Pass 1 winners only",
    )
    args = parser.parse_args()

    lock_fp = open(HUNTER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.info("Another ReverseUPCHunter instance is already running; exiting.")
        lock_fp.close()
        return

    try:
        vendor_list = [v.strip() for v in args.vendors.split(",") if v.strip()]
        run_hunter(
            vendors=vendor_list,
            max_per_vendor=args.max_per_vendor,
            batch_size=args.batch_size,
            verify_buybox_finalists=args.verify_buybox_finalists,
        )
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
