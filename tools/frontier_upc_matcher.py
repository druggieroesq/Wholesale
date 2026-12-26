#!/usr/bin/env python3
"""
Frontier Co-op Direct SP-API UPC Batch Matcher (v1.2)
GitHub path: tools/frontier_upc_matcher.py

Zero Gemini API calls — batches up to 20 normalized 12-digit UPCs per
SP-API Catalog Items v2022-04-01 request, applies a title-token sanity
guardrail to block cross-brand UPC collisions, and writes verified ASINs
straight to catalog_ingest_queue.

v1.2 Fixes:
- Maps each UPC to a list of `(rid, title)` tuples so duplicate UPCs in
  the same batch all receive the matched ASIN instead of dropping earlier rows.
- Loads `.env` automatically for CLI/cron runs.
- Aligns DB_PATH resolution with the rest of the pipeline.
"""

import argparse
import html
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Set, Tuple

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] FrontierUPC: %(message)s",
)
logger = logging.getLogger("FrontierUPC")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or str(DATA_DIR / "hunter_engine.db")
SPAPI_HOST = os.getenv("SPAPI_ENDPOINT", "https://sellingpartnerapi-na.amazon.com")
MARKETPLACE_ID = os.getenv("SPAPI_MARKETPLACE_ID", "ATVPDKIKX0DER")


def get_spapi_access_token() -> str:
    client_id = (
        os.getenv("SP_API_CLIENT_ID")
        or os.getenv("LWA_CLIENT_ID")
        or os.getenv("SELLING_PARTNER_APP_CLIENT_ID")
    )
    client_secret = (
        os.getenv("SP_API_CLIENT_SECRET")
        or os.getenv("LWA_CLIENT_SECRET")
        or os.getenv("SELLING_PARTNER_APP_CLIENT_SECRET")
    )
    refresh_token = (
        os.getenv("SP_API_REFRESH_TOKEN")
        or os.getenv("LWA_REFRESH_TOKEN")
        or os.getenv("SPAPI_REFRESH_TOKEN")
    )
    if not (client_id and client_secret and refresh_token):
        raise RuntimeError("Missing SP-API LWA credentials in environment variables.")
    resp = requests.post(
        "https://api.amazon.com/auth/o2/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        },
        timeout=20,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def normalize_upc12(val: str) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    elif len(digits) == 14 and digits.startswith("00"):
        digits = digits[2:]
    return digits if len(digits) == 12 and len(set(digits)) > 1 else ""


def title_tokens(text: str) -> Set[str]:
    clean = html.unescape(text or "").lower()
    words = re.findall(r"[a-z0-9]{3,}", clean)
    stop = {
        "the", "and", "for", "with", "organic", "natural",
        "pack", "case", "size", "oz", "lb", "lbs", "count", "box", "bag",
    }
    return {w for w in words if w not in stop}


def run_upc_matcher(vendors: str = "FRONTIER", max_rows: int = 8500, batch_size: int = 20) -> None:
    token = get_spapi_access_token()
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA busy_timeout=60000;")

    vendor_list = [v.strip().upper() for v in vendors.split(",") if v.strip()]
    like_clauses = " OR ".join("UPPER(vendor) LIKE ?" for _ in vendor_list)
    like_params: List[object] = [f"%{v}%" for v in vendor_list]
    like_params.append(max_rows)

    rows = conn.execute(
        f"""
        SELECT id, raw_upc, gtin14, COALESCE(title, '')
        FROM catalog_ingest_queue
        WHERE ({like_clauses})
          AND (asin IS NULL OR TRIM(asin) = '')
          AND spapi_checked = 0
          AND (
                (raw_upc IS NOT NULL AND LENGTH(TRIM(raw_upc)) >= 11)
             OR (gtin14 IS NOT NULL AND gtin14 NOT LIKE 'MPN:%' AND LENGTH(TRIM(gtin14)) >= 11)
          )
        ORDER BY id ASC
        LIMIT ?
        """,
        like_params,
    ).fetchall()

    logger.info(f"Loaded {len(rows)} unchecked UPCs for vendors={vendor_list}.")
    if not rows:
        conn.close()
        return

    matched = 0
    checked = 0
    headers = {"x-amz-access-token": token, "User-Agent": "FrontierUPCMatcher/1.2"}

    for i in range(0, len(rows), batch_size):
        chunk = rows[i : i + batch_size]
        upc_map: Dict[str, List[Tuple[int, str]]] = {}
        identifiers: List[str] = []
        for rid, raw_upc, gtin14, title in chunk:
            upc = normalize_upc12(raw_upc) or normalize_upc12(gtin14)
            if upc:
                upc_map.setdefault(upc, []).append((rid, title))
                identifiers.append(upc)

        if not identifiers:
            now_iso = datetime.now(timezone.utc).isoformat()
            for rid, _, _, _ in chunk:
                conn.execute(
                    "UPDATE catalog_ingest_queue SET spapi_checked = 1, updated_at = ? WHERE id = ?",
                    (now_iso, rid),
                )
            conn.commit()
            checked += len(chunk)
            continue

        params = {
            "marketplaceIds": MARKETPLACE_ID,
            "identifiers": ",".join(dict.fromkeys(identifiers)),
            "identifiersType": "UPC",
            "includedData": "summaries,identifiers",
            "pageSize": 20,
        }

        resp = None
        for attempt in range(1, 5):
            try:
                r = requests.get(
                    f"{SPAPI_HOST}/catalog/2022-04-01/items",
                    headers=headers,
                    params=params,
                    timeout=25,
                )
                if r.status_code == 429:
                    wait_s = 2.5 * attempt
                    logger.warning(f"SP-API 429 rate limit (attempt {attempt}/4); sleeping {wait_s:.1f}s...")
                    time.sleep(wait_s)
                    continue
                if r.status_code == 403:
                    logger.warning("SP-API 403; refreshing LWA token...")
                    token = get_spapi_access_token()
                    headers["x-amz-access-token"] = token
                    time.sleep(1.0)
                    continue
                resp = r
                break
            except Exception as exc:
                logger.warning(f"Batch request error (attempt {attempt}/4): {exc}")
                time.sleep(2.0 * attempt)

        if resp is None or resp.status_code != 200:
            code = resp.status_code if resp is not None else "NO_RESPONSE"
            logger.warning(f"Skipping batch after retries (HTTP {code}).")
            time.sleep(1.0)
            continue

        now_iso = datetime.now(timezone.utc).isoformat()
        items = resp.json().get("items", [])
        hit_rids: Set[int] = set()

        for item in items:
            asin = item.get("asin")
            summaries = item.get("summaries") or [{}]
            amz_title = (summaries[0] or {}).get("itemName", "") if summaries else ""
            amz_tokens = title_tokens(amz_title)

            item_ids: List[str] = []
            for id_block in item.get("identifiers", []):
                for ident in id_block.get("identifiers", []):
                    val = normalize_upc12(ident.get("identifier", ""))
                    if val:
                        item_ids.append(val)

            for upc in set(item_ids):
                for rid, dist_title in upc_map.get(upc, []):
                    if rid in hit_rids:
                        continue
                    dist_tokens = title_tokens(dist_title)
                    if dist_tokens and amz_tokens and not (dist_tokens & amz_tokens):
                        continue
                    conn.execute(
                        """
                        UPDATE catalog_ingest_queue
                        SET asin = ?, spapi_checked = 1, keepa_checked = 0, updated_at = ?
                        WHERE id = ?
                        """,
                        (asin, now_iso, rid),
                    )
                    hit_rids.add(rid)
                    matched += 1

        # Mark misses as spapi_checked=1 so they aren't re-queried
        for rid, _, _, _ in chunk:
            if rid not in hit_rids:
                conn.execute(
                    "UPDATE catalog_ingest_queue SET spapi_checked = 1, updated_at = ? WHERE id = ?",
                    (now_iso, rid),
                )
        conn.commit()
        checked += len(chunk)
        if (i // batch_size + 1) % 5 == 0 or checked == len(rows):
            logger.info(f"Progress: checked={checked}/{len(rows)} | matched={matched}")
        time.sleep(0.55)

    conn.close()
    logger.info(f"DONE: checked={checked} | matched={matched} ASINs for {vendor_list}.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Direct SP-API UPC batch matcher (v1.2)")
    parser.add_argument("--vendors", type=str, default="FRONTIER", help="Comma-separated vendor filter")
    parser.add_argument("--max-rows", type=int, default=8500, help="Max unchecked rows to scan (default: 8500)")
    parser.add_argument("--batch-size", type=int, default=20, help="UPCs per SP-API request (max 20)")
    args = parser.parse_args()
    run_upc_matcher(vendors=args.vendors, max_rows=args.max_rows, batch_size=min(args.batch_size, 20))
