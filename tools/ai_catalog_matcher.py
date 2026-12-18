#!/usr/bin/env python3
"""
AI Catalog Matcher (v1.1 - CLI + Free Tier 15 RPM + SP-API Keyword Fallback)
GitHub path: tools/ai_catalog_matcher.py

Solves missing UPCs / unmapped rows for Frontier Co-op, JB Tools, Atlantic Spice, etc. by:
1. Batching 10 rows per Gemini call to extract clean {brand, real_mpn, keywords}
2. Querying SP-API Catalog Items v2022-04-01 by keywords
3. Verifying exact matches with Gemini before writing ASINs to catalog_ingest_queue
"""

import argparse
import html
import json
import os
import re
import sqlite3
import time

import requests
from google import genai
from google.genai import types

DB_PATH = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or "/app/data/hunter_engine.db"
GEMINI_MODEL = os.getenv("GEMINI_SCOUT_MODEL", "gemini-3.5-flash-lite")
BATCH_SIZE = int(os.getenv("MATCHER_BATCH_SIZE", "10"))
SLEEP_SEC = float(os.getenv("MATCHER_SLEEP_SEC", "4.5"))  # ~13 RPM max (Free Tier safe)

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


def call_gemini_json(client: genai.Client, prompt: str) -> dict:
    for attempt in range(2):
        try:
            resp = client.models.generate_content(
                model=GEMINI_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(temperature=0.0),
            )
            text = (resp.text or "").strip()
            text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE | re.DOTALL).strip()
            return json.loads(text)
        except Exception as e:
            if attempt == 0 and ("429" in str(e) or "RESOURCE_EXHAUSTED" in str(e)):
                print("  [RATE LIMIT] Hit 15 RPM cap; sleeping 55s...", flush=True)
                time.sleep(55)
                continue
            raise


def clean_title(raw: str) -> str:
    t = html.unescape(raw or "")
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    return " ".join(t.split()).strip()


def normalize_batch_with_gemini(client: genai.Client, rows: list) -> list:
    items_payload = [
        {"id": r[0], "vendor": r[1], "mpn": r[2], "title": clean_title(r[3])}
        for r in rows
    ]
    prompt = f"""
Normalize these wholesale distributor products into clean Amazon search queries.
Rules:
1. For JB TOOLS, strip internal SKU prefixes if the real manufacturer model/MPN is in the title (e.g., AHATF17CVT -> ATF17CVT, ALC40025 -> 40025).
2. For FRONTIER CO-OP, preserve exact brand, flavor/scent/herb name, and unit size/weight (e.g., "11 oz", "16 oz", "1 lb") — ignore case counts.
3. Remove shipping warnings, HTML noise, and fluff.
4. Return ONLY valid JSON (no markdown fences) matching:
{{"items": [{{"id": 123, "brand": "Brand", "real_mpn": "MPN or empty", "keywords": "concise amazon search query"}}]}}

Input:
{json.dumps(items_payload, ensure_ascii=False)}
"""
    res = call_gemini_json(client, prompt)
    return res.get("items", [])


def search_spapi_by_keywords(access_token: str, keywords: str) -> list:
    if not keywords:
        return []
    headers = {
        "x-amz-access-token": access_token,
        "User-Agent": "MROCatalogMatcher/1.0",
    }
    params = {
        "marketplaceIds": MARKETPLACE_ID,
        "keywords": keywords[:180],
        "includedData": "summaries,identifiers",
        "pageSize": 5,
    }
    resp = requests.get(
        f"{SPAPI_HOST}/catalog/2022-04-01/items",
        headers=headers,
        params=params,
        timeout=20,
    )
    if resp.status_code == 429:
        time.sleep(2.0)
        return []
    if resp.status_code != 200:
        return []

    out = []
    for item in resp.json().get("items", []):
        asin = item.get("asin")
        summaries = item.get("summaries") or [{}]
        s0 = summaries[0] if summaries else {}
        out.append({
            "asin": asin,
            "title": s0.get("itemName", ""),
            "brand": s0.get("brand", ""),
            "part_number": s0.get("partNumber", ""),
        })
    return out


def verify_matches_with_gemini(client: genai.Client, candidates_batch: list) -> list:
    prompt = f"""
For each distributor product below, pick the EXACT matching Amazon ASIN from its `candidates` list.
Rules:
1. Return `asin: null` unless brand, model/MPN, product type, and pack size clearly match.
2. Never invent an ASIN not present in `candidates`.
3. For FRONTIER CO-OP, reject any multi-pack/case listing if the distributor title is a single unit.
4. Return ONLY valid JSON (no markdown fences):
{{"matches": [{{"id": 123, "asin": "B0XXXXXXXX" or null, "reason": "short reason"}}]}}

Input:
{json.dumps(candidates_batch, ensure_ascii=False)}
"""
    res = call_gemini_json(client, prompt)
    return res.get("matches", [])


def run_matcher(vendors=("JB TOOLS", "ATLANTIC SPICE"), max_rows: int = 200):
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is missing.")

    client = genai.Client(api_key=api_key)
    token = get_spapi_access_token()
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA busy_timeout=60000;")

    placeholders = ",".join("?" for _ in vendors)
    rows = conn.execute(f"""
        SELECT id, vendor, COALESCE(mpn, ''), COALESCE(title, ''), COALESCE(wholesale_cost, 0)
        FROM catalog_ingest_queue
        WHERE UPPER(vendor) IN ({placeholders})
          AND (asin IS NULL OR TRIM(asin) = '')
          AND title IS NOT NULL AND TRIM(title) != ''
        ORDER BY id ASC
        LIMIT ?
    """, (*[v.upper() for v in vendors], max_rows)).fetchall()

    print(f"[INFO] Loaded {len(rows)} unmapped rows for {vendors}", flush=True)
    matched_total = 0

    for i in range(0, len(rows), BATCH_SIZE):
        chunk = rows[i:i + BATCH_SIZE]
        row_map = {r[0]: r for r in chunk}

        # 1. Batch normalize titles/MPNs with Gemini
        norm_items = normalize_batch_with_gemini(client, chunk)
        time.sleep(SLEEP_SEC)

        # 2. Query SP-API for each normalized item
        verify_input = []
        for ni in norm_items:
            rid = ni.get("id")
            if rid not in row_map:
                continue
            kw = (ni.get("keywords") or "").strip()
            cands = search_spapi_by_keywords(token, kw)
            time.sleep(0.55)  # Stay under SP-API Catalog Items rate limit
            if cands:
                r = row_map[rid]
                verify_input.append({
                    "id": rid,
                    "vendor": r[1],
                    "distributor_mpn": ni.get("real_mpn") or r[2],
                    "distributor_title": clean_title(r[3]),
                    "candidates": cands,
                })

        if not verify_input:
            print(f"[BATCH {i // BATCH_SIZE + 1}] 0 SP-API candidates found.", flush=True)
            continue

        # 3. Verify exact matches with Gemini
        decisions = verify_matches_with_gemini(client, verify_input)
        time.sleep(SLEEP_SEC)

        batch_hits = 0
        allowed_asins = {
            v["id"]: {c["asin"] for c in v["candidates"]}
            for v in verify_input
        }
        for d in decisions:
            rid = d.get("id")
            asin = d.get("asin")
            if rid in allowed_asins and asin in allowed_asins[rid]:
                conn.execute("""
                    UPDATE catalog_ingest_queue
                    SET asin = ?, spapi_checked = 1, keepa_checked = 0,
                        updated_at = datetime('now')
                    WHERE id = ?
                """, (asin, rid))
                batch_hits += 1
                matched_total += 1
                print(f"  [MATCH] id={rid} ({row_map[rid][1]}) -> {asin} ({d.get('reason','')})", flush=True)

        conn.commit()
        print(f"[BATCH {i // BATCH_SIZE + 1}] Verified {batch_hits}/{len(verify_input)} matches (total: {matched_total})", flush=True)

    conn.close()
    print(f"[DONE] Total new ASIN matches written to catalog_ingest_queue: {matched_total}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AI Catalog Matcher (Gemini + SP-API)")
    parser.add_argument(
        "--vendors",
        nargs="+",
        default=["JB TOOLS", "ATLANTIC SPICE"],
        help='Vendors to match, e.g. --vendors "FRONTIER CO-OP"',
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=200,
        help="Max unmapped rows to process in this run (default: 200)",
    )
    args = parser.parse_args()
    run_matcher(vendors=tuple(args.vendors), max_rows=args.max_rows)
