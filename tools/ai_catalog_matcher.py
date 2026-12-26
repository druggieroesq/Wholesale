#!/usr/bin/env python3
"""
tools/ai_catalog_matcher.py (v1.6 — Gemini 3.5 Flash-Lite + Fallback Chain + Excluded Vendors)
----------------------------------------------------------------------------------------------
Uses Gemini (default `gemini-3.5-flash-lite`) to link unlinked `catalog_ingest_queue`
rows to existing Amazon ASINs in `candidate_cache` when UPC/MPN exact matching misses.

Upgrades in v1.6:
- Uses `load_dotenv(ROOT_DIR / ".env", override=False)` so shell overrides are preserved.
- Defaults `GEMINI_MODEL` to `gemini-3.5-flash-lite` with fallback chain:
  `gemini-3.5-flash-lite,gemini-3.1-flash-lite,gemini-flash-lite-latest,gemini-2.5-flash`.
- Omits custom `temperature`/`topP`/`topK` (ignored by Gemini 3.5 Flash-Lite).
- Triggers `/tmp/gemini_quota_cooldown.until` only on HTTP 429 (never on HTTP 404).
- Excludes `ZORO` and `MIDLAND` in CLI and SQL queries.
- Uses WAL + 60s `busy_timeout` and ISO-8601 UTC timestamps for `updated_at`.
"""

import argparse
import json
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] AICatalogMatcher: %(message)s",
)
logger = logging.getLogger("AICatalogMatcher")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
EXCLUDED_VENDORS: Tuple[str, ...] = ("ZORO", "MIDLAND")

GEMINI_API_KEY = (
    os.getenv("GEMINI_API_KEY")
    or os.getenv("GOOGLE_API_KEY")
    or ""
).strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()
GEMINI_FALLBACK_MODELS = [
    m.strip()
    for m in os.getenv(
        "GEMINI_FALLBACK_MODELS",
        f"{GEMINI_MODEL},gemini-3.1-flash-lite,gemini-flash-lite-latest,gemini-2.5-flash",
    ).split(",")
    if m.strip()
]
COOLDOWN_FILE = Path("/tmp/gemini_quota_cooldown.until")

STOP_WORDS = {
    "the", "and", "for", "with", "pack", "count", "size", "new", "box",
    "set", "kit", "inch", "oz", "lb", "lbs", "pcs", "piece", "pieces",
}


def _in_gemini_cooldown() -> bool:
    if not COOLDOWN_FILE.exists():
        return False
    try:
        until_ts = float(COOLDOWN_FILE.read_text(encoding="utf-8").strip())
        if time.time() < until_ts:
            mins = int((until_ts - time.time()) // 60) + 1
            logger.info("Gemini quota cooldown active (~%d min left); skipping AI call.", mins)
            return True
    except Exception:
        pass
    return False


def _set_gemini_cooldown(seconds: int = 3600) -> None:
    try:
        COOLDOWN_FILE.write_text(str(time.time() + seconds), encoding="utf-8")
    except Exception:
        pass


def _is_excluded_vendor(vendor: object) -> bool:
    v_up = str(vendor or "").upper()
    return any(ex in v_up for ex in EXCLUDED_VENDORS)


def title_tokens(text: str) -> Set[str]:
    words = re.findall(r"[a-z0-9]{3,}", str(text or "").lower())
    return {w for w in words if w not in STOP_WORDS}


def call_gemini_match(batch_payload: List[Dict[str, Any]], max_retries: int = 2) -> List[Dict[str, Any]]:
    if not GEMINI_API_KEY:
        logger.warning("GEMINI_API_KEY not set; skipping AI matching.")
        return []
    if _in_gemini_cooldown():
        return []

    prompt = (
        "You are an Amazon FBA catalog-matching engineer. "
        "For each distributor item below, pick the SINGLE exact matching Amazon ASIN from its `candidates` list, "
        "or return null if none are an exact product/size/pack match.\n"
        "Respond ONLY with valid JSON:\n"
        '{"matches": [{"queue_id": 123, "asin": "B0... or null", "confidence": 0.92, "reason": "brief"}]}\n\n'
        f"DATA:\n{json.dumps(batch_payload, indent=2)}"
    )

    saw_429 = False
    for model_name in dict.fromkeys(GEMINI_FALLBACK_MODELS):
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={GEMINI_API_KEY}"
        for attempt in range(1, max_retries + 1):
            try:
                resp = requests.post(
                    url,
                    json={
                        "contents": [{"parts": [{"text": prompt}]}],
                        "generationConfig": {"responseMimeType": "application/json"},
                    },
                    timeout=60,
                )
                if resp.status_code == 200:
                    if COOLDOWN_FILE.exists():
                        COOLDOWN_FILE.unlink(missing_ok=True)
                    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                    return json.loads(text).get("matches") or []

                if resp.status_code == 429:
                    saw_429 = True
                    retry_after = int(resp.headers.get("Retry-After") or 0)
                    logger.warning(
                        "Gemini 429 on %s (attempt %d/%d, Retry-After=%ss).",
                        model_name, attempt, max_retries, retry_after or "n/a",
                    )
                    if 0 < retry_after <= 90:
                        time.sleep(retry_after)
                        continue
                    break

                if resp.status_code in (404, 503):
                    logger.warning("Gemini HTTP %d on %s; trying next fallback model.", resp.status_code, model_name)
                    break

                logger.warning("Gemini HTTP %d on %s: %s", resp.status_code, model_name, resp.text[:200])
                break
            except Exception as exc:
                logger.warning("Gemini error on %s (attempt %d/%d): %s", model_name, attempt, max_retries, exc)
                time.sleep(3 * attempt)

    if saw_429:
        _set_gemini_cooldown(seconds=3600)
    return []


def run_ai_matcher(vendors: List[str], max_rows: int = 50, batch_size: int = 10, min_conf: float = 0.88, dry_run: bool = False) -> int:
    if not os.path.exists(DB_PATH):
        logger.error("Database not found at %s", DB_PATH)
        return 0

    clean_vendors = [v.strip().upper() for v in vendors if v.strip() and not _is_excluded_vendor(v)]
    if not clean_vendors:
        logger.warning("No eligible vendors specified (ZORO/MIDLAND are excluded).")
        return 0

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    placeholders = ", ".join("?" for _ in clean_vendors)
    q_rows = cur.execute(f"""
        SELECT id, vendor, mpn, title, wholesale_cost, pack_qty
        FROM catalog_ingest_queue
        WHERE (asin IS NULL OR LENGTH(TRIM(asin)) != 10)
          AND UPPER(TRIM(COALESCE(vendor, ''))) IN ({placeholders})
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
          AND TRIM(COALESCE(title, '')) != ''
        LIMIT ?
    """, (*clean_vendors, int(max_rows))).fetchall()

    if not q_rows:
        logger.info("No unlinked queue rows found for vendors: %s", clean_vendors)
        conn.close()
        return 0

    # Index candidate_cache titles by first significant token for fast local shortlist
    cc_by_tok: Dict[str, List[Tuple[str, str, str, Set[str]]]] = {}
    for r in cur.execute("SELECT asin, brand, title FROM candidate_cache WHERE TRIM(COALESCE(title, '')) != ''").fetchall():
        toks = title_tokens(r["title"])
        entry = (str(r["asin"]).strip().upper(), str(r["brand"] or "").strip(), str(r["title"])[:140], toks)
        for t in list(toks)[:3]:
            cc_by_tok.setdefault(t, []).append(entry)

    payload_items: List[Dict[str, Any]] = []
    for r in q_rows:
        qt = title_tokens(r["title"])
        if len(qt) < 3:
            continue
        scored: Dict[str, Tuple[float, Dict[str, str]]] = {}
        for t in list(qt)[:4]:
            for asin, brand, ctitle, ctoks in cc_by_tok.get(t, []):
                if asin in scored:
                    continue
                inter = len(qt & ctoks)
                if inter >= 2:
                    score = inter / float(max(1, len(qt | ctoks)))
                    scored[asin] = (score, {"asin": asin, "brand": brand, "title": ctitle})
        if not scored:
            continue
        top_cands = [v[1] for v in sorted(scored.values(), key=lambda x: x[0], reverse=True)[:5]]
        payload_items.append({
            "queue_id": r["id"],
            "vendor": r["vendor"],
            "mpn": r["mpn"] or "",
            "title": str(r["title"])[:140],
            "pack_qty": r["pack_qty"] or 1,
            "candidates": top_cands,
        })

    if not payload_items:
        logger.info("No candidate shortlists found for the %d unlinked queue rows.", len(q_rows))
        conn.close()
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    linked = 0
    for i in range(0, len(payload_items), batch_size):
        batch = payload_items[i : i + batch_size]
        logger.info("Matching batch %d-%d/%d via Gemini (primary=%s)...", i + 1, i + len(batch), len(payload_items), GEMINI_MODEL)
        matches = call_gemini_match(batch)
        for m in matches:
            qid = m.get("queue_id")
            asin = str(m.get("asin") or "").strip().upper()
            conf = float(m.get("confidence") or 0.0)
            if len(asin) == 10 and conf >= min_conf:
                if not dry_run:
                    cur.execute(
                        "UPDATE catalog_ingest_queue SET asin = ?, updated_at = ? WHERE id = ?",
                        (asin, now_iso, qid),
                    )
                linked += 1
        if not dry_run:
            conn.commit()
        time.sleep(0.5)

    conn.close()
    mode = "DRY RUN" if dry_run else "APPLIED"
    logger.info("[%s] AI Catalog Matcher complete: %d/%d rows linked (min_conf=%.2f).", mode, linked, len(payload_items), min_conf)
    return linked


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AI Catalog Matcher (v1.6 — Gemini 3.5 Flash-Lite)")
    parser.add_argument("--vendors", type=str, required=True, help="Comma-separated vendor names (e.g. 'JB TOOLS,ATLANTIC SPICE')")
    parser.add_argument("--max-rows", type=int, default=50, help="Max unlinked rows to evaluate")
    parser.add_argument("--batch-size", type=int, default=10, help="Rows per Gemini call")
    parser.add_argument("--min-conf", type=float, default=0.88, help="Minimum confidence to link ASIN")
    parser.add_argument("--dry-run", action="store_true", help="Preview matches without updating SQLite")
    args = parser.parse_args()
    run_ai_matcher(
        vendors=args.vendors.split(","),
        max_rows=args.max_rows,
        batch_size=args.batch_size,
        min_conf=args.min_conf,
        dry_run=args.dry_run,
    )
