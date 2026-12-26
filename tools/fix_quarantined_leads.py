#!/usr/bin/env python3
"""
tools/fix_quarantined_leads.py (v2.6 — Live Gemini 3.5/3.1 Flash Lite Defaults + Finalized/Vendor Guards)
--------------------------------------------------------------------------------------------------------
Run on-demand or in a bounded loop until quarantined / manual-review counts in `verified_deals` reach 0:
1. Zero-Token Pass (Always Runs):
   - QUARANTINED_MISSING_UPC (primarily BCI): backfills valid 11-14 digit UPCs from
     `catalog_ingest_queue` and `indexed/*_normalized.parquet` and promotes to ACTIVE
     if COGS / Buy Box >= 15%.
   - QUARANTINED_PACK_CHECK (Sub-15% COGS): detects explicit multi-pack counts in titles
     and repairs only if `wholesale_cost * pack_qty` lands cleanly in 15% <= COGS/BB <= 75%
     with net_profit >= $2.50.
2. Gemini AI Diagnosis Pass (--use-ai):
   - Evaluates `QUARANTINED%` AND `MANUAL_REVIEW` rows (passing `notes` for pack/weight context).
   - Rotates through active fallback models (`gemini-3.5-flash-lite` -> `gemini-3.1-flash-lite` ->
     `gemini-flash-lite-latest` -> `gemini-2.5-flash`) and respects `/tmp/gemini_quota_cooldown.until`
     (60-min backoff on HTTP 429 ONLY — never sets cooldown on 404).
   - Writes `/app/data/quarantine_ai_report.json`.
   - With `--apply-ai-fixes`, every evaluated row is resolved to either `ACTIVE` (repaired pack multiplier
     with valid math) or `REJECTED_BAD_COGS` (corrupt/unfixable/ambiguous), guaranteeing the queue hits 0.

Upgrades in v2.6:
- Updates default `GEMINI_MODEL` to `gemini-3.5-flash-lite` and fallback chain to active models
  (`gemini-3.5-flash-lite,gemini-3.1-flash-lite,gemini-flash-lite-latest,gemini-2.5-flash`).
- Fixes cooldown bug: only triggers 60-min `/tmp/gemini_quota_cooldown.until` on actual HTTP 429
  quota exhaustion (not HTTP 404).
- Preserves v2.5 FINALIZED row protection, ZORO/MIDLAND vendor exclusions, `load_dotenv(override=False)`,
  WAL + 60s busy_timeout, and ISO-8601 UTC timestamps.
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
from typing import Any, Dict, List, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

MIN_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))
MAX_REPAIRED_COGS_RATIO = 0.75
MIN_NET_PROFIT = 2.50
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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] QuarantineFixer: %(message)s",
)
logger = logging.getLogger("QuarantineFixer")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
REPORT_PATH = DATA_DIR / "quarantine_ai_report.json"


def _is_finalized(status: object, notes: object) -> bool:
    return "FINALIZED" in str(status or "").upper() or "FINALIZED" in str(notes or "").upper()


def _is_excluded_vendor(vendor: object) -> bool:
    v_up = str(vendor or "").upper()
    return any(ex in v_up for ex in EXCLUDED_VENDORS)


def normalize_upc(val: object) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def clean_token(val: object) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(val or "").strip().upper())


def extract_pack_count(title: str) -> int:
    patterns = [
        r"(?:pack|set|box|case|bundle)\s+of\s+(\d+)\b",
        r"\b(\d+)\s*[- ]*(?:pack|pk|ct|count|pcs|pieces)\b",
    ]
    for pat in patterns:
        m = re.search(pat, title or "", re.I)
        if m:
            val = int(m.group(1))
            if 2 <= val <= 48:
                return val
    return 1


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


def load_upc_lookup(conn: sqlite3.Connection) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Returns (by_asin, by_vendor_mpn) maps containing only valid 12-14 digit UPCs."""
    by_asin: Dict[str, str] = {}
    by_mpn: Dict[str, str] = {}

    try:
        rows = conn.execute("""
            SELECT UPPER(TRIM(COALESCE(vendor, ''))),
                   UPPER(TRIM(COALESCE(asin, ''))),
                   COALESCE(mpn, ''),
                   COALESCE(raw_upc, ''),
                   COALESCE(gtin14, '')
            FROM catalog_ingest_queue
            WHERE UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
              AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
        """).fetchall()
        for vendor, asin, mpn, raw_upc, gtin14 in rows:
            upc = normalize_upc(raw_upc) or normalize_upc(gtin14)
            if not upc:
                continue
            if len(asin) == 10 and asin not in by_asin:
                by_asin[asin] = upc
            mc = clean_token(mpn)
            if mc and f"{vendor}::{mc}" not in by_mpn:
                by_mpn[f"{vendor}::{mc}"] = upc
    except Exception as exc:
        logger.warning("Could not read catalog_ingest_queue: %s", exc)

    for pq_path in sorted(INDEXED_DIR.glob("*_normalized.parquet")):
        fn_low = pq_path.name.lower()
        if any(ex.lower() in fn_low for ex in EXCLUDED_VENDORS):
            continue
        try:
            df = pd.read_parquet(pq_path)
            for _, r in df.iterrows():
                upc = normalize_upc(r.get("upc") or r.get("upc_gtin14") or r.get("gtin14"))
                if not upc:
                    continue
                vendor = str(r.get("vendor") or "").strip().upper()
                if _is_excluded_vendor(vendor):
                    continue
                asin = str(r.get("asin") or "").strip().upper()
                mpn = clean_token(r.get("mpn_clean") or r.get("clean_mpn") or r.get("mpn") or r.get("sku"))
                if len(asin) == 10 and asin not in by_asin:
                    by_asin[asin] = upc
                if vendor and mpn and f"{vendor}::{mpn}" not in by_mpn:
                    by_mpn[f"{vendor}::{mpn}"] = upc
        except Exception:
            continue

    return by_asin, by_mpn


def _call_gemini_diagnosis(rows: List[Dict[str, Any]], max_retries: int = 2) -> Dict[str, Any]:
    """Asks Gemini to diagnose quarantined / manual-review rows with fallback model chain + 429 cooldown."""
    if not GEMINI_API_KEY:
        return {"summary": "GEMINI_API_KEY not set; skipped AI diagnosis.", "items": []}
    if _in_gemini_cooldown():
        return {"summary": "Skipped: Gemini quota cooldown active.", "items": []}

    prompt = (
        "You are an Amazon FBA wholesale data-hygiene engineer. "
        "Analyze these quarantined or manual-review wholesale leads where COGS/Buy Box looks suspicious, "
        "pack/size verification is flagged, or UPC is missing. "
        "For each item, classify its likely root cause as ONE of:\n"
        "- PACK_MULTIPLIER (wholesale_cost is for 1 unit, Amazon title is a multipack; include suggested pack_qty integer)\n"
        "- CORRUPT_PRICE (wholesale_cost is clearly a bad/placeholder price like $1.50 for a cast iron pan or pillow)\n"
        "- MISSING_UPC (cost looks realistic, only missing UPC)\n"
        "- MANUAL_CHECK (ambiguous)\n\n"
        "Respond ONLY with valid JSON matching this schema:\n"
        '{"summary": "short 1-2 sentence pattern diagnosis", '
        '"items": [{"asin": "B0...", "cause": "PACK_MULTIPLIER|CORRUPT_PRICE|MISSING_UPC|MANUAL_CHECK", '
        '"pack_qty": 1, "confidence": 0.9, "reason": "brief reason"}]}\n\n'
        f"DATA:\n{json.dumps(rows, indent=2)}"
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
                        "generationConfig": {"temperature": 0.1, "responseMimeType": "application/json"},
                    },
                    timeout=60,
                )
                if resp.status_code == 200:
                    if COOLDOWN_FILE.exists():
                        COOLDOWN_FILE.unlink(missing_ok=True)
                    text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                    return json.loads(text)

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

                logger.warning("Gemini API HTTP %d on %s: %s", resp.status_code, model_name, resp.text[:200])
                break
            except Exception as exc:
                logger.warning("Gemini error on %s (attempt %d/%d): %s", model_name, attempt, max_retries, exc)
                time.sleep(3 * attempt)

    if saw_429:
        _set_gemini_cooldown(seconds=3600)
        return {"summary": "Gemini HTTP 429 across fallback models; cooldown set for 60 min.", "items": []}
    return {"summary": "No Gemini fallback model responded with HTTP 200; check GEMINI_FALLBACK_MODELS in .env.", "items": []}


def run_ai_diagnosis_and_fixes(
    conn: sqlite3.Connection,
    ai_limit: int = 25,
    apply_ai_fixes: bool = False,
    dry_run: bool = False,
) -> None:
    if not GEMINI_API_KEY:
        logger.warning("GEMINI_API_KEY not set; skipping --use-ai pass.")
        return

    cur = conn.cursor()
    sample_rows = cur.execute("""
        SELECT asin, vendor, status, wholesale_cost, buy_box_price,
               ROUND((wholesale_cost / NULLIF(buy_box_price, 0)) * 100.0, 1) AS cogs_pct,
               monthly_velocity, title, COALESCE(notes, '') AS notes
        FROM verified_deals
        WHERE (
            UPPER(COALESCE(status, '')) LIKE 'QUARANTINED%'
            OR UPPER(COALESCE(status, '')) = 'MANUAL_REVIEW'
        )
          AND UPPER(COALESCE(status, '')) NOT LIKE '%FINALIZED%'
          AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
        ORDER BY CASE UPPER(COALESCE(status, ''))
            WHEN 'QUARANTINED_PACK_CHECK' THEN 1
            WHEN 'MANUAL_REVIEW' THEN 2
            ELSE 3
        END, buy_box_price DESC
        LIMIT ?
    """, (int(ai_limit),)).fetchall()

    if not sample_rows:
        logger.info("No quarantined or manual-review rows left for Gemini AI diagnosis.")
        return

    payload = [
        {
            "asin": r["asin"],
            "vendor": r["vendor"],
            "status": r["status"],
            "wholesale_cost": round(float(r["wholesale_cost"] or 0), 2),
            "buy_box_price": round(float(r["buy_box_price"] or 0), 2),
            "cogs_pct": r["cogs_pct"],
            "title": str(r["title"] or "")[:120],
            "notes": str(r["notes"] or "")[:160],
        }
        for r in sample_rows
    ]

    logger.info(
        "Sending %d quarantined/manual-review rows to Gemini (primary=%s) for root-cause diagnosis...",
        len(payload), GEMINI_MODEL,
    )
    result = _call_gemini_diagnosis(payload)
    items = result.get("items") or []
    summary = str(result.get("summary") or "")
    logger.info("[GEMINI SUMMARY] %s", summary)

    REPORT_PATH.write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info("Saved AI diagnosis report -> %s", REPORT_PATH)

    if not apply_ai_fixes or not items:
        for it in items[:15]:
            logger.info(
                "  [AI] %s | %-15s | conf=%.2f | %s",
                it.get("asin"), it.get("cause"), float(it.get("confidence") or 0), it.get("reason", ""),
            )
        return

    now_iso = datetime.now(timezone.utc).isoformat()
    ai_pack_fixed = 0
    ai_archived = 0

    for it in items:
        asin = str(it.get("asin") or "").strip().upper()
        cause = str(it.get("cause") or "MANUAL_CHECK").strip().upper()
        conf = float(it.get("confidence") or 0.0)
        reason = str(it.get("reason") or "").strip()
        if not asin:
            continue

        row = cur.execute(
            "SELECT vendor, upc, wholesale_cost, buy_box_price, monthly_velocity, status, notes FROM verified_deals WHERE asin = ?",
            (asin,),
        ).fetchone()
        if not row:
            continue

        if _is_finalized(row["status"], row["notes"]) or _is_excluded_vendor(row["vendor"]):
            continue

        cost = float(row["wholesale_cost"] or 0.0)
        bb = float(row["buy_box_price"] or 0.0)
        vel = int(row["monthly_velocity"] or 0)
        vendor = str(row["vendor"] or "").upper()

        promoted = False
        if cause == "PACK_MULTIPLIER" and conf >= 0.85:
            pq = int(it.get("pack_qty") or 1)
            if pq > 1 and not (vendor == "BCI" and not normalize_upc(row["upc"])):
                adj_cost = round(cost * pq, 2)
                ratio = adj_cost / bb if bb > 0 else 0.0
                if MIN_COGS_RATIO <= ratio <= MAX_REPAIRED_COGS_RATIO:
                    ref_fee = round(bb * 0.15, 2)
                    fba_fee = round(min(7.50, max(3.68, bb * 0.15)), 2)
                    net_profit = round(bb - ref_fee - fba_fee - adj_cost, 2)
                    if net_profit >= MIN_NET_PROFIT:
                        roi_pct = round((net_profit / adj_cost) * 100.0, 2)
                        monthly_pool = round(vel * net_profit, 2) if vel > 0 else 0.0
                        note = f"[AI PACK FIX: {pq}x ${cost:.2f}=${adj_cost:.2f}] " + str(row["notes"] or "")
                        if not dry_run:
                            cur.execute("""
                                UPDATE verified_deals
                                SET wholesale_cost = ?, net_profit = ?, roi_pct = ?, roi_percent = ?,
                                    monthly_profit_pool = ?, status = 'ACTIVE', notes = ?, updated_at = ?
                                WHERE asin = ?
                                  AND UPPER(COALESCE(status, '')) NOT LIKE '%FINALIZED%'
                                  AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
                            """, (adj_cost, net_profit, roi_pct, roi_pct, monthly_pool, note, now_iso, asin))
                        ai_pack_fixed += 1
                        promoted = True

        if not promoted:
            note = f"[AI ARCHIVED ({cause}): {reason}] " + str(row["notes"] or "")
            if not dry_run:
                cur.execute("""
                    UPDATE verified_deals
                    SET status = 'REJECTED_BAD_COGS', notes = ?, updated_at = ?
                    WHERE asin = ?
                      AND UPPER(COALESCE(status, '')) NOT LIKE '%FINALIZED%'
                      AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
                """, (note, now_iso, asin))
            ai_archived += 1

    if not dry_run:
        conn.commit()
    logger.info(
        "[AI FIXES] %d pack-multiplier rows promoted to ACTIVE | %d unfixable/bad rows moved to REJECTED_BAD_COGS.",
        ai_pack_fixed, ai_archived,
    )


def repair_quarantined(
    dry_run: bool = False,
    use_ai: bool = False,
    ai_limit: int = 25,
    apply_ai_fixes: bool = False,
) -> None:
    if not os.path.exists(DB_PATH):
        logger.error("Database not found at %s", DB_PATH)
        return

    conn = sqlite3.connect(DB_PATH, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    by_asin, by_mpn = load_upc_lookup(conn)
    logger.info("Loaded UPC lookup: %d by ASIN | %d by Vendor+MPN.", len(by_asin), len(by_mpn))

    now_iso = datetime.now(timezone.utc).isoformat()
    upc_promoted = 0
    pack_repaired = 0
    still_quarantined = 0

    missing_rows = cur.execute("""
        SELECT asin, vendor, mpn, upc, wholesale_cost, buy_box_price, status, notes
        FROM verified_deals
        WHERE status = 'QUARANTINED_MISSING_UPC'
          AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
    """).fetchall()

    for r in missing_rows:
        if _is_finalized(r["status"], r["notes"]) or _is_excluded_vendor(r["vendor"]):
            continue
        asin = str(r["asin"] or "").strip().upper()
        vendor = str(r["vendor"] or "").strip().upper()
        mpn_c = clean_token(r["mpn"])
        cost = float(r["wholesale_cost"] or 0.0)
        bb = float(r["buy_box_price"] or 0.0)

        resolved_upc = (
            normalize_upc(r["upc"])
            or by_asin.get(asin, "")
            or (by_mpn.get(f"{vendor}::{mpn_c}", "") if mpn_c else "")
        )
        if not resolved_upc or (bb > 0 and (cost / bb) < MIN_COGS_RATIO):
            still_quarantined += 1
            continue

        new_notes = str(r["notes"] or "").replace("[BCI: MISSING UPC - VERIFY BEFORE PO]", "[HAS UPC]").strip()
        if not dry_run:
            cur.execute("""
                UPDATE verified_deals
                SET upc = ?, status = 'ACTIVE', notes = ?, updated_at = ?
                WHERE asin = ?
                  AND UPPER(COALESCE(status, '')) NOT LIKE '%FINALIZED%'
                  AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
            """, (resolved_upc, new_notes, now_iso, asin))
        upc_promoted += 1

    pack_rows = cur.execute("""
        SELECT asin, vendor, title, upc, wholesale_cost, buy_box_price, monthly_velocity, status, notes
        FROM verified_deals
        WHERE status = 'QUARANTINED_PACK_CHECK'
          AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%ZORO%'
          AND UPPER(COALESCE(vendor, '')) NOT LIKE '%MIDLAND%'
    """).fetchall()

    for r in pack_rows:
        if _is_finalized(r["status"], r["notes"]) or _is_excluded_vendor(r["vendor"]):
            continue
        asin = str(r["asin"] or "").strip().upper()
        vendor = str(r["vendor"] or "").strip().upper()
        title = str(r["title"] or "")
        cost = float(r["wholesale_cost"] or 0.0)
        bb = float(r["buy_box_price"] or 0.0)
        vel = int(r["monthly_velocity"] or 0)

        if cost <= 0.05 or bb < 12.0:
            still_quarantined += 1
            continue

        pack_qty = extract_pack_count(title)
        if pack_qty <= 1:
            still_quarantined += 1
            continue

        adj_cost = round(cost * pack_qty, 2)
        ratio = adj_cost / bb
        if not (MIN_COGS_RATIO <= ratio <= MAX_REPAIRED_COGS_RATIO):
            still_quarantined += 1
            continue

        ref_fee = round(bb * 0.15, 2)
        fba_fee = round(min(7.50, max(3.68, bb * 0.15)), 2)
        net_profit = round(bb - ref_fee - fba_fee - adj_cost, 2)
        if net_profit < MIN_NET_PROFIT or (vendor == "BCI" and not normalize_upc(r["upc"])):
            still_quarantined += 1
            continue

        roi_pct = round((net_profit / adj_cost) * 100.0, 2)
        monthly_pool = round(vel * net_profit, 2) if vel > 0 else 0.0
        note_prefix = f"[PACK REPAIRED: {pack_qty}x ${cost:.2f}=${adj_cost:.2f}] "
        new_notes = (note_prefix + str(r["notes"] or "")).strip()

        if not dry_run:
            cur.execute("""
                UPDATE verified_deals
                SET wholesale_cost = ?, net_profit = ?, roi_pct = ?, roi_percent = ?,
                    monthly_profit_pool = ?, status = 'ACTIVE', notes = ?, updated_at = ?
                WHERE asin = ?
                  AND UPPER(COALESCE(status, '')) NOT LIKE '%FINALIZED%'
                  AND UPPER(COALESCE(notes, '')) NOT LIKE '%FINALIZED%'
            """, (adj_cost, net_profit, roi_pct, roi_pct, monthly_pool, new_notes, now_iso, asin))
        pack_repaired += 1

    if not dry_run:
        conn.commit()

    mode = "DRY RUN" if dry_run else "APPLIED"
    logger.info(
        "[%s] Zero-token repair complete: %d promoted via UPC backfill | %d repaired via pack multiplier | %d left quarantined.",
        mode, upc_promoted, pack_repaired, still_quarantined,
    )

    if use_ai:
        run_ai_diagnosis_and_fixes(
            conn=conn,
            ai_limit=ai_limit,
            apply_ai_fixes=apply_ai_fixes,
            dry_run=dry_run,
        )

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Quarantine Lead Repair + Gemini AI Diagnosis (v2.6)")
    parser.add_argument("--dry-run", action="store_true", help="Preview counts without modifying SQLite")
    parser.add_argument("--use-ai", action="store_true", help="Ask Gemini to diagnose remaining quarantined/manual-review leads")
    parser.add_argument("--ai-limit", type=int, default=25, help="Max quarantined/manual-review rows to send to Gemini")
    parser.add_argument("--apply-ai-fixes", action="store_true", help="Promote valid pack fixes to ACTIVE and archive all other evaluated rows to REJECTED_BAD_COGS")
    args = parser.parse_args()
    repair_quarantined(
        dry_run=args.dry_run,
        use_ai=args.use_ai,
        ai_limit=args.ai_limit,
        apply_ai_fixes=args.apply_ai_fixes,
    )
