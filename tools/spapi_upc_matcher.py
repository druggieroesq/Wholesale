#!/usr/bin/env python3
"""
Universal Direct SP-API UPC Batch Matcher (v1.2)
GitHub path: tools/spapi_upc_matcher.py

Zero Gemini API calls — bypasses the 500/day Free Tier quota completely by
batching up to 20 normalized 12-digit UPCs per SP-API Catalog Items v2022-04-01
request, applying a title-token sanity guardrail to block cross-brand UPC
collisions, and writing verified ASINs straight to catalog_ingest_queue.

v1.2 Fixes:
- Makes --vendors / --all-vendors optional (defaults to all vendors when omitted),
  so orchestrated calls like `spapi_upc_matcher.py --max-rows 15000` succeed cleanly.
- Retries HTTP 429 / 403 on the same batch (up to 4 attempts) instead of skipping 20 UPCs.
- Keeps Zoro permanently excluded and supports space- or comma-separated --vendors.
"""

import argparse
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Sequence, Set, Tuple

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] SpapiUPC: %(message)s",
)
logger = logging.getLogger("SpapiUPC")

DB_PATH = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or "/app/data/hunter_engine.db"
SPAPI_HOST = os.getenv("SPAPI_ENDPOINT", "https://sellingpartnerapi-na.amazon.com")
MARKETPLACE_ID = os.getenv("SPAPI_MARKETPLACE_ID", "ATVPDKIKX0DER")

STOP_WORDS: Set[str] = {
    "the", "and", "for", "with", "organic", "natural", "pack", "case",
    "size", "oz", "lb", "lbs", "fl", "ct", "count", "pkg", "ea", "each",
    "new", "box", "set", "unit", "units", "per",
}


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


def normalize_upc_12(raw: Optional[str], gtin14: Optional[str] = None) -> str:
    """Normalize raw_upc / gtin14 into a valid 12-digit UPC string (or '')."""
    for candidate in (raw, gtin14):
        digits = re.sub(r"\D", "", str(candidate or ""))
        if not digits or len(set(digits)) == 1:
            continue
        if len(digits) == 14 and digits.startswith("00"):
            digits = digits[2:]
        elif len(digits) == 13 and digits.startswith("0"):
            digits = digits[1:]
        elif len(digits) == 11:
            digits = "0" + digits
        if len(digits) == 12:
            return digits
    return ""


def title_tokens(text: str) -> Set[str]:
    words = re.findall(r"[a-z0-9]{3,}", (text or "").lower())
    return {w for w in words if w not in STOP_WORDS}


def expand_vendors(vendors: Optional[Sequence[str]]) -> Optional[List[str]]:
    """Support both space-separated and comma-separated vendor arguments; drop Zoro."""
    if not vendors:
        return None
    expanded = [
        item.strip().upper()
        for v in vendors
        for item in str(v).split(",")
        if item.strip() and "ZORO" not in item.upper()
    ]
    return list(dict.fromkeys(expanded)) if expanded else None


def load_unchecked_rows(
    conn: sqlite3.Connection,
    vendors: Optional[Sequence[str]],
    max_rows: int,
) -> List[Tuple[int, str, str, str, str]]:
    base_sql = """
        SELECT id, vendor, raw_upc, gtin14, COALESCE(title, '')
        FROM catalog_ingest_queue
        WHERE (asin IS NULL OR TRIM(asin) = '')
          AND COALESCE(spapi_checked, 0) = 0
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND (
              (raw_upc IS NOT NULL AND LENGTH(TRIM(raw_upc)) >= 11)
              OR (gtin14 IS NOT NULL AND gtin14 NOT LIKE 'MPN:%' AND LENGTH(TRIM(gtin14)) >= 12)
          )
    """
    params: List[object] = []
    expanded = expand_vendors(vendors)
    if expanded:
        placeholders = ",".join("?" for _ in expanded)
        base_sql += f" AND UPPER(vendor) IN ({placeholders})"
        params.extend(expanded)

    base_sql += " ORDER BY id ASC LIMIT ?"
    params.append(max_rows)
    return conn.execute(base_sql, params).fetchall()


def run_upc_matcher(
    vendors: Optional[Sequence[str]] = None,
    max_rows: int = 8500,
    batch_size: int = 20,
    sleep_sec: float = 0.55,
    dry_run: bool = False,
) -> Tuple[int, int]:
    batch_size = max(1, min(int(batch_size), 20))
    expanded = expand_vendors(vendors)

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA busy_timeout=60000;")

    rows = load_unchecked_rows(conn, vendors=expanded, max_rows=max_rows)
    scope = ", ".join(expanded) if expanded else "ALL VENDORS"
    logger.info(f"Loaded {len(rows)} unchecked UPC rows for [{scope}] (dry_run={dry_run}).")
    if not rows:
        conn.close()
        return 0, 0

    token = get_spapi_access_token()
    headers = {"x-amz-access-token": token, "User-Agent": "UniversalSpapiUPCMatcher/1.2"}

    matched_total = 0
    checked_total = 0
    hits_by_vendor: Dict[str, int] = {}

    for i in range(0, len(rows), batch_size):
        chunk = rows[i : i + batch_size]
        # Map 12-digit UPC -> list of (rid, vendor, title) in case duplicates share a UPC
        upc_map: Dict[str, List[Tuple[int, str, str]]] = {}
        identifiers: List[str] = []
        skipped_rids: List[int] = []

        for rid, vendor, raw_upc, gtin14, title in chunk:
            upc = normalize_upc_12(raw_upc, gtin14)
            if not upc:
                skipped_rids.append(rid)
                continue
            if upc not in upc_map:
                upc_map[upc] = []
                identifiers.append(upc)
            upc_map[upc].append((rid, vendor, title))

        now_iso = datetime.now(timezone.utc).isoformat()

        if skipped_rids and not dry_run:
            conn.executemany(
                "UPDATE catalog_ingest_queue SET spapi_checked = 1, updated_at = ? WHERE id = ?",
                [(now_iso, rid) for rid in skipped_rids],
            )
            conn.commit()
            checked_total += len(skipped_rids)

        if not identifiers:
            continue

        params = {
            "marketplaceIds": MARKETPLACE_ID,
            "identifiers": ",".join(identifiers),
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

        try:
            items = resp.json().get("items", [])
            hit_rids: Set[int] = set()

            for item in items:
                asin = item.get("asin")
                if not asin:
                    continue
                summaries = item.get("summaries") or [{}]
                amz_title = (summaries[0] or {}).get("itemName", "") if summaries else ""
                amz_tokens = title_tokens(amz_title)

                item_upcs: Set[str] = set()
                for id_block in item.get("identifiers", []):
                    for ident in id_block.get("identifiers", []):
                        val = normalize_upc_12(ident.get("identifier"))
                        if val:
                            item_upcs.add(val)

                for upc in item_upcs:
                    if upc not in upc_map:
                        continue
                    for rid, vendor, dist_title in upc_map[upc]:
                        if rid in hit_rids:
                            continue
                        # Guardrail: require at least 1 shared meaningful token to block cross-brand collisions
                        dist_tokens = title_tokens(dist_title)
                        if dist_tokens and amz_tokens and not (dist_tokens & amz_tokens):
                            continue
                        if not dry_run:
                            conn.execute(
                                """
                                UPDATE catalog_ingest_queue
                                SET asin = ?, spapi_checked = 1, keepa_checked = 0, updated_at = ?
                                WHERE id = ?
                                """,
                                (asin, now_iso, rid),
                            )
                        hit_rids.add(rid)
                        matched_total += 1
                        hits_by_vendor[vendor] = hits_by_vendor.get(vendor, 0) + 1

            # Mark misses as spapi_checked=1 so they aren't re-queried
            if not dry_run:
                miss_rids = [
                    rid for rid, _, _, _, _ in chunk
                    if rid not in hit_rids and rid not in skipped_rids
                ]
                if miss_rids:
                    conn.executemany(
                        "UPDATE catalog_ingest_queue SET spapi_checked = 1, updated_at = ? WHERE id = ?",
                        [(now_iso, rid) for rid in miss_rids],
                    )
                conn.commit()

            checked_total += len(chunk) - len(skipped_rids)
            if (i // batch_size + 1) % 5 == 0 or checked_total >= len(rows):
                logger.info(f"Progress: checked={checked_total}/{len(rows)} | matched={matched_total}")
            time.sleep(sleep_sec)
        except Exception as exc:
            logger.error(f"Batch parse/write error: {exc}")
            time.sleep(2.0)

    conn.close()
    logger.info(
        f"DONE [{scope}]: checked={checked_total} | matched={matched_total} | breakdown={hits_by_vendor}"
    )
    return checked_total, matched_total


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Universal Direct SP-API UPC Batch Matcher v1.2")
    group = parser.add_mutually_exclusive_group(required=False)
    group.add_argument(
        "--vendors",
        nargs="+",
        help='One or more vendor names, space- or comma-separated (e.g. --vendors "JB TOOLS" "ATLANTIC SPICE")',
    )
    group.add_argument(
        "--all-vendors",
        action="store_true",
        help="Scan unchecked UPCs across all vendors in catalog_ingest_queue (default if omitted)",
    )
    parser.add_argument("--max-rows", type=int, default=8500, help="Max unchecked rows to scan (default: 8500)")
    parser.add_argument("--batch-size", type=int, default=20, help="UPCs per SP-API request (max 20)")
    parser.add_argument("--sleep-sec", type=float, default=0.55, help="Delay between SP-API calls (default: 0.55s)")
    parser.add_argument("--dry-run", action="store_true", help="Query SP-API and log match counts without writing DB")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_upc_matcher(
        vendors=None if (args.all_vendors or not args.vendors) else args.vendors,
        max_rows=args.max_rows,
        batch_size=args.batch_size,
        sleep_sec=args.sleep_sec,
        dry_run=args.dry_run,
    )
