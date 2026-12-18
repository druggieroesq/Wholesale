#!/usr/bin/env python3
"""
Frontier Co-op Direct SP-API UPC Batch Matcher (v1.0)
GitHub path: tools/frontier_upc_matcher.py

Zero Gemini API calls — bypasses the 500/day Free Tier quota completely by
batching up to 20 normalized 12-digit UPCs per SP-API Catalog Items v2022-04-01
request, applying a title-token sanity guardrail to block cross-brand UPC
collisions, and writing verified ASINs straight to catalog_ingest_queue.
"""

import argparse
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timezone

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] FrontierUPC: %(message)s",
)
logger = logging.getLogger("FrontierUPC")

DB_PATH = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or "/app/data/hunter_engine.db"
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


def title_tokens(text: str) -> set:
    words = re.findall(r"[a-z0-9]{3,}", (text or "").lower())
    stop = {"the", "and", "for", "with", "organic", "natural", "pack", "case", "size", "oz", "lb"}
    return {w for w in words if w not in stop}


def run_upc_matcher(max_rows: int = 8500, batch_size: int = 20):
    token = get_spapi_access_token()
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA busy_timeout=60000;")

    rows = conn.execute(
        """
        SELECT id, raw_upc, gtin14, COALESCE(title, '')
        FROM catalog_ingest_queue
        WHERE UPPER(vendor) LIKE '%FRONTIER%'
          AND (asin IS NULL OR TRIM(asin) = '')
          AND spapi_checked = 0
          AND raw_upc IS NOT NULL AND LENGTH(TRIM(raw_upc)) >= 12
        ORDER BY id ASC
        LIMIT ?
        """,
        (max_rows,),
    ).fetchall()

    logger.info(f"Loaded {len(rows)} unchecked Frontier Co-op UPCs for SP-API batch lookup.")
    if not rows:
        conn.close()
        return

    matched = 0
    checked = 0
    headers = {"x-amz-access-token": token, "User-Agent": "FrontierUPCMatcher/1.0"}

    for i in range(0, len(rows), batch_size):
        chunk = rows[i : i + batch_size]
        upc_map = {}
        identifiers = []
        for rid, raw_upc, gtin14, title in chunk:
            upc = re.sub(r"\D", "", str(raw_upc or ""))
            if len(upc) == 13 and upc.startswith("0"):
                upc = upc[1:]
            if len(upc) == 12:
                upc_map[upc] = (rid, title)
                identifiers.append(upc)

        if not identifiers:
            continue

        params = {
            "marketplaceIds": MARKETPLACE_ID,
            "identifiers": ",".join(identifiers),
            "identifiersType": "UPC",
            "includedData": "summaries,identifiers",
            "pageSize": 20,
        }
        try:
            resp = requests.get(
                f"{SPAPI_HOST}/catalog/2022-04-01/items",
                headers=headers,
                params=params,
                timeout=25,
            )
            if resp.status_code == 429:
                logger.warning("SP-API 429 rate limit; sleeping 3s...")
                time.sleep(3.0)
                continue
            if resp.status_code == 403:
                token = get_spapi_access_token()
                headers["x-amz-access-token"] = token
                continue
            if resp.status_code != 200:
                logger.warning(f"SP-API HTTP {resp.status_code}: {resp.text[:160]}")
                time.sleep(1.0)
                continue

            now_iso = datetime.now(timezone.utc).isoformat()
            items = resp.json().get("items", [])
            hit_rids = set()

            for item in items:
                asin = item.get("asin")
                summaries = item.get("summaries") or [{}]
                amz_title = (summaries[0] or {}).get("itemName", "") if summaries else ""
                amz_tokens = title_tokens(amz_title)

                item_ids = []
                for id_block in item.get("identifiers", []):
                    for ident in id_block.get("identifiers", []):
                        val = re.sub(r"\D", "", str(ident.get("identifier", "")))
                        if len(val) == 13 and val.startswith("0"):
                            val = val[1:]
                        if len(val) == 12:
                            item_ids.append(val)

                for upc in set(item_ids):
                    if upc in upc_map:
                        rid, dist_title = upc_map[upc]
                        if rid in hit_rids:
                            continue
                        # Guardrail: require at least 1 shared meaningful token to block cross-brand UPC collisions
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
        except Exception as exc:
            logger.error(f"Batch error: {exc}")
            time.sleep(2.0)

    conn.close()
    logger.info(f"DONE: checked={checked} | matched={matched} Frontier Co-op ASINs.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Direct SP-API UPC batch matcher for Frontier Co-op")
    parser.add_argument("--max-rows", type=int, default=8500, help="Max unchecked rows to scan (default: 8500)")
    parser.add_argument("--batch-size", type=int, default=20, help="UPCs per SP-API request (max 20)")
    args = parser.parse_args()
    run_upc_matcher(max_rows=args.max_rows, batch_size=min(args.batch_size, 20))
