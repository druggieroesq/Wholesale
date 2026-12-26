#!/usr/bin/env python3
"""
AI Catalog Matcher (v1.5 — .env Load + Word-Boundary Exclude + ISO-8601 UTC + Dry Run)
GitHub path: tools/ai_catalog_matcher.py

Solves missing UPCs / unmapped rows for Frontier Co-op, JB Tools, Atlantic Spice, etc. by:
1. Batching 10 rows per Gemini call to extract clean {brand, real_mpn, keywords}
2. Querying SP-API Catalog Items v2022-04-01 by keywords
3. Verifying exact matches with Gemini + code-level checks before writing ASINs to catalog_ingest_queue

Upgrades in v1.5:
- Adds `load_dotenv(ROOT_DIR / ".env", override=False)` so cron/CLI runs always load keys & DB_PATH.
- Explicitly excludes `ZORO` and `MIDLAND` vendors in both SQL and CLI vendor expansion.
- Writes ISO-8601 UTC timestamps (`datetime.now(timezone.utc).isoformat()`) on `updated_at`.
"""

import argparse
import html
import json
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from google import genai
from google.genai import types

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=False)

DB_PATH = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or "/app/data/hunter_engine.db"
GEMINI_MODEL = os.getenv("GEMINI_SCOUT_MODEL", "gemini-2.5-flash-lite")
BATCH_SIZE = int(os.getenv("MATCHER_BATCH_SIZE", "10"))
SLEEP_SEC = float(os.getenv("MATCHER_SLEEP_SEC", "4.5"))  # ~13 RPM max (Free Tier safe)

SPAPI_HOST = os.getenv("SPAPI_ENDPOINT", "https://sellingpartnerapi-na.amazon.com")
MARKETPLACE_ID = os.getenv("SPAPI_MARKETPLACE_ID", "ATVPDKIKX0DER")

MPN_CHECK_VENDORS = {
    "JB TOOLS",
    "GLOBAL INDUSTRIAL",
    "MSC DIRECT",
    "MOTION INDUSTRIES",
    "FASTENAL",
    "FERGUSON",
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
3. For industrial vendors (Global Industrial, MSC Direct, Motion Industries, Fastenal, Ferguson), preserve exact brand and manufacturer part number (MPN).
4. Remove shipping warnings, HTML noise, and fluff.
5. Return ONLY valid JSON (no markdown fences) matching:
{{"items": [{{"id": 123, "brand": "Brand", "real_mpn": "MPN or empty", "keywords": "concise amazon search query"}}]}}

Input:
{json.dumps(items_payload, ensure_ascii=False)}
"""
    res = call_gemini_json(client, prompt)
    return res.get("items", [])


def search_spapi_by_keywords(access_token: str, keywords: str):
    """Candidates list; [] means no results, None means the search failed (retry later)."""
    words = " ".join(keywords.replace(",", " ").split())[:180]  # commas would split the query
    if not words:
        return []
    for attempt in range(1, 4):
        try:
            resp = requests.get(
                f"{SPAPI_HOST}/catalog/2022-04-01/items",
                headers={"x-amz-access-token": access_token, "User-Agent": "MROCatalogMatcher/1.5"},
                params={
                    "marketplaceIds": MARKETPLACE_ID,
                    "keywords": words,
                    "includedData": "summaries,identifiers",
                    "pageSize": 5,
                },
                timeout=20,
            )
        except requests.RequestException as e:
            print(f"  [SP-API] {type(e).__name__}", flush=True)
            time.sleep(2 * attempt)
            continue
        if resp.status_code in (401, 403):
            raise RuntimeError(f"SP-API rejected the request (HTTP {resp.status_code}). Check credentials and roles.")
        if resp.status_code == 200:
            out = []
            for item in resp.json().get("items", []):
                s0 = (item.get("summaries") or [{}])[0]
                out.append({
                    "asin": item.get("asin"),
                    "title": s0.get("itemName", ""),
                    "brand": s0.get("brand", ""),
                    "part_number": s0.get("partNumber", ""),
                    "model_number": s0.get("modelNumber", ""),
                    "size": s0.get("size", ""),
                    "package_quantity": s0.get("packageQuantity"),
                })
            return out
        print(f"  [SP-API] HTTP {resp.status_code} (attempt {attempt}/3)", flush=True)
        time.sleep(2 * attempt)
    return None


def _packs(text: str) -> set:
    pats = (r"\b(?:pack|case|bundle|set|box)\s+of\s+(\d+)\b",
            r"(?<![\d./])\b(\d+)\s*-?\s*(?:packs?|pk)\b",
            r"(?<![\d./])\b(\d+)\s*(?:/|per\s+)\s*(?:packs?|pk|pkg|bx|box)\b",  # 25/PK, 100/BX
            r"\b(?:pk|pkg)\s*-?\s*(?:of\s+)?(\d+)\b")  # PK25, PK of 25
    return {int(m.group(1)) for p in pats for m in re.finditer(p, text or "", re.I) if int(m.group(1)) > 1}


def _ounces(text: str) -> list:
    return [
        float(n) * (16 if u.lower().startswith(("lb", "pound")) else 1)
        for n, u in re.findall(r"(\d*\.?\d+)\s*-?\s*(?:fl\.?\s*)?(oz|ounces?|lbs?|pounds?)\b", text or "", re.I)
    ]


def _token(text) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(text or "").upper())


def reject_reason(vendor: str, dist_title: str, mpn: str, cand: dict) -> str:
    """Checks in code, so a confident model answer alone cannot create a match."""
    unit_title = re.sub(r"\bcase\s+of\s+\d+\b|\b\d+\s*(?:/|per\s+)\s*case\b", "", dist_title, flags=re.I)
    want, got = _packs(unit_title), _packs(cand["title"])
    if want != got:
        return f"pack mismatch {sorted(want) or [1]} vs {sorted(got) or [1]}"
    pq = cand.get("package_quantity") or 1
    if pq > 1 and pq not in want and not re.search(rf"\b{pq}\b", unit_title):
        return f"Amazon package quantity is {pq}"
    a, b = _ounces(unit_title), _ounces(f"{cand['title']} {cand.get('size', '')}")
    if a and b and not any(abs(x - y) <= 0.03 * x for x in a for y in b):
        return "size mismatch"
    if vendor.upper() in MPN_CHECK_VENDORS:
        want_mpn = _token(mpn)
        have = {_token(cand.get("part_number")), _token(cand.get("model_number"))}
        have |= {_token(w) for w in cand["title"].split()}
        if len(want_mpn) < 4 or want_mpn not in have:
            return "MPN not found on listing"
    return ""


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


def run_matcher(
    vendors=("JB TOOLS", "ATLANTIC SPICE"),
    max_rows: int = 200,
    dry_run: bool = False,
    retry_days: int = 30,
):
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is missing.")

    clean_vendors = [
        v.strip().upper()
        for v in vendors
        if v.strip() and "ZORO" not in v.upper() and "MIDLAND" not in v.upper()
    ]
    if not clean_vendors:
        print("[INFO] No eligible active vendors after excluding ZORO/MIDLAND.", flush=True)
        return

    client = genai.Client(api_key=api_key)
    token, token_at = get_spapi_access_token(), time.time()
    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA busy_timeout=60000;")
    conn.execute("CREATE TABLE IF NOT EXISTS ai_matcher_attempts (queue_id INTEGER PRIMARY KEY, at REAL)")

    placeholders = ",".join("?" for _ in clean_vendors)
    rows = conn.execute(f"""
        SELECT id, vendor, COALESCE(mpn, ''), COALESCE(title, '')
        FROM catalog_ingest_queue
        WHERE UPPER(vendor) IN ({placeholders})
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
          AND (asin IS NULL OR TRIM(asin) = '')
          AND title IS NOT NULL AND TRIM(title) != ''
          AND id NOT IN (SELECT queue_id FROM ai_matcher_attempts WHERE at > ?)
        ORDER BY id ASC
        LIMIT ?
    """, (*clean_vendors, time.time() - retry_days * 86400, max_rows)).fetchall()

    print(f"[INFO] Loaded {len(rows)} untried rows for {clean_vendors}{' (DRY RUN)' if dry_run else ''}", flush=True)
    matched_total = 0

    def tried(rid):
        if not dry_run:
            conn.execute("INSERT OR REPLACE INTO ai_matcher_attempts VALUES (?, ?)", (rid, time.time()))

    def as_id(value):
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    for i in range(0, len(rows), BATCH_SIZE):
        number = i // BATCH_SIZE + 1
        row_map = {r[0]: r for r in rows[i:i + BATCH_SIZE]}
        if time.time() - token_at > 3000:
            token, token_at = get_spapi_access_token(), time.time()

        try:
            norm_items = normalize_batch_with_gemini(client, list(row_map.values()))
        except Exception as e:
            print(f"[BATCH {number}] Gemini normalize failed, will retry next run: {e}", flush=True)
            continue
        time.sleep(SLEEP_SEC)

        verify_input, mpns = [], {}
        for ni in norm_items:
            rid = as_id(ni.get("id"))
            if rid not in row_map or rid in mpns:
                continue
            row = row_map[rid]
            mpns[rid] = ni.get("real_mpn") or row[2]
            cands = search_spapi_by_keywords(token, (ni.get("keywords") or "").strip())
            time.sleep(0.55)
            if cands:
                verify_input.append({
                    "id": rid,
                    "vendor": row[1],
                    "distributor_mpn": mpns[rid],
                    "distributor_title": clean_title(row[3]),
                    "candidates": cands,
                })
            elif cands is not None:
                tried(rid)

        hits = 0
        if verify_input:
            try:
                decisions = verify_matches_with_gemini(client, verify_input)
            except Exception as e:
                print(f"[BATCH {number}] Gemini verify failed, will retry next run: {e}", flush=True)
                decisions = []
            time.sleep(SLEEP_SEC)
            by_id = {v["id"]: v for v in verify_input}
            now_iso = datetime.now(timezone.utc).isoformat()
            for d in decisions:
                rid = as_id(d.get("id"))
                if rid not in by_id:
                    continue
                item = by_id.pop(rid)
                tried(rid)
                cand = next((c for c in item["candidates"] if c["asin"] == d.get("asin")), None)
                if not cand:
                    continue
                why_not = reject_reason(item["vendor"], item["distributor_title"], mpns[rid], cand)
                if why_not:
                    print(f"  [BLOCKED] id={rid} -> {cand['asin']}: {why_not}", flush=True)
                    continue
                if not dry_run:
                    conn.execute("""UPDATE catalog_ingest_queue
                        SET asin = ?, spapi_checked = 1, keepa_checked = 0, updated_at = ?
                        WHERE id = ?""", (cand["asin"], now_iso, rid))
                hits += 1
                matched_total += 1
                print(f"  [MATCH] id={rid} {item['distributor_title'][:50]!r} -> {cand['asin']} {cand['title'][:50]!r}", flush=True)

        conn.commit()
        print(f"[BATCH {number}] {hits}/{len(verify_input)} matched (total: {matched_total})", flush=True)

    conn.close()
    print(f"[DONE] {matched_total} matches {'found, nothing written' if dry_run else 'written to catalog_ingest_queue'}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AI Catalog Matcher v1.5 (Gemini + SP-API)")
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
    parser.add_argument("--dry-run", action="store_true", help="Show matches without writing them")
    parser.add_argument("--retry-days", type=int, default=30, help="Retry unmatched rows after this many days")
    args = parser.parse_args()
    run_matcher(
        vendors=tuple(args.vendors),
        max_rows=args.max_rows,
        dry_run=args.dry_run,
        retry_days=args.retry_days,
    )
