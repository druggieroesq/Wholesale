#!/usr/bin/env python3
"""
tools/verify_catalog_match_integrity.py (v2.5 — Gemini AI Double-Analysis + WAL Lock Retry)
-------------------------------------------------------------------------------------------------
Actively verifies size, volume, weight, and pack count for ALL leads above 150% ROI:
1. Deterministic checks first (zero AI tokens spent):
   - SP-API `attributes` (`unit_count`, `net_content_volume`, `net_content_weight`, `size`),
     `summaries` (`packageQuantity`), and `dimensions` (`package.weight`) vs distributor catalog.
   - Exact size/weight matches -> `ACTIVE` with `[SIZE VERIFIED]` / `[WEIGHT VERIFIED]`.
   - Hard size/weight mismatches -> `MANUAL_REVIEW` (`[LOW SCORE - MANUAL MATCH]`).
   - Extreme unverified sub-15% COGS outliers -> `REJECTED_BAD_COGS` (aligned with matcher v3.9).
2. Gemini AI double-analysis (Rule #4 — replaces blind >150% ROI downgrade):
   - Calls Gemini (`gemini-3.5-flash-lite` -> `gemini-3.8-flash`) with Amazon + distributor details.
   - Verdicts: `APPROVE` (keep ACTIVE), `ADJUST_PACK` (multiply unit cost by N and re-check math),
     `REJECT` (`REJECTED_BAD_COGS`), or `MANUAL_REVIEW` (only if truly ambiguous / API unavailable).
3. SQLite concurrency hardened: `PRAGMA busy_timeout = 60000` + per-row `_exec_write` commit/retry
   so it never clashes with `auto_cross_catalog_matcher_daemon.py` during HTTP/Gemini calls.
4. Automatically triggers `sync_verified_hits_to_sheets.py` so updated statuses and notes sync.
"""

import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests
from dotenv import load_dotenv

try:
    from google import genai
    from google.genai import types
    HAS_GENAI = True
except ImportError:
    HAS_GENAI = False

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MatchIntegrityVerifier: %(message)s",
)
logger = logging.getLogger("MatchIntegrityVerifier")

DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
if not DATA_DIR.exists():
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = Path(os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db")))
INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"

ROI_AUDIT_THRESHOLD = 150.0
MIN_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))
MAX_COGS_RATIO = float(os.getenv("MAX_VERIFIED_COGS_RATIO", "0.75"))
MIN_NET_PROFIT = 2.50

GEMINI_API_KEY = (os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY") or "").strip()
GEMINI_MODELS = [
    os.getenv("GEMINI_VERIFY_MODEL", "gemini-3.5-flash-lite").strip(),
    "gemini-3.8-flash",
]
MAX_AI_CALLS_PER_RUN = int(os.getenv("MAX_AI_VERIFY_CALLS", "150"))

LWA_CLIENT_ID = (os.getenv("LWA_CLIENT_ID") or os.getenv("SP_API_CLIENT_ID") or "").strip()
LWA_CLIENT_SECRET = (os.getenv("LWA_CLIENT_SECRET") or os.getenv("SP_API_CLIENT_SECRET") or "").strip()
LWA_REFRESH_TOKEN = (os.getenv("LWA_REFRESH_TOKEN") or os.getenv("SP_API_REFRESH_TOKEN") or "").strip()

SIZE_RE = re.compile(
    r"\b(\d+(?:\.\d+)?)\s*(fl\.?\s*oz|fluid\s*ounces?|ounces?|oz|gallons?|gal|quarts?|qt|pints?|pt|ml|milliliters?|liters?|l|pounds?|lbs?|lb|grams?|g|ct|count|tubes?|sticks?|pads?)\b",
    re.IGNORECASE,
)
STOPWORDS = {"FOR", "WITH", "AND", "THE", "PACK", "COUNT", "EACH", "DOG", "CAT", "PETS", "PET", "SIZE", "NEW"}
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"
}


def normalize_measurement(text: str) -> Optional[Tuple[str, float, str]]:
    if not text:
        return None
    m = SIZE_RE.search(text)
    if not m:
        return None
    val = float(m.group(1))
    raw_unit = m.group(2).strip()
    unit = re.sub(r"[\s.]", "", raw_unit.lower())

    if unit in ("floz", "fluidounce", "fluidounces", "ml", "milliliter", "milliliters", "l", "liter", "liters", "gal", "gallon", "gallons", "qt", "quart", "quarts", "pt", "pint", "pints"):
        if unit in ("gal", "gallon", "gallons"):
            return ("vol_fl_oz", round(val * 128.0, 3), f"{val:g} gal")
        if unit in ("qt", "quart", "quarts"):
            return ("vol_fl_oz", round(val * 32.0, 3), f"{val:g} qt")
        if unit in ("pt", "pint", "pints"):
            return ("vol_fl_oz", round(val * 16.0, 3), f"{val:g} pt")
        if unit in ("l", "liter", "liters"):
            return ("vol_fl_oz", round(val * 33.814, 3), f"{val:g} L")
        if unit in ("ml", "milliliter", "milliliters"):
            return ("vol_fl_oz", round(val * 0.033814, 3), f"{val:g} ml")
        return ("vol_fl_oz", round(val, 3), f"{val:g} fl oz")

    if unit in ("oz", "ounce", "ounces", "lb", "lbs", "pound", "pounds", "g", "gram", "grams"):
        if unit in ("lb", "lbs", "pound", "pounds"):
            return ("wt_oz", round(val * 16.0, 3), f"{val:g} lb")
        if unit in ("g", "gram", "grams"):
            return ("wt_oz", round(val * 0.035274, 3), f"{val:g} g")
        return ("wt_oz", round(val, 3), f"{val:g} oz")

    return ("count", round(val, 3), f"{val:g} {raw_unit}")


def title_signature(text: str) -> Tuple[str, ...]:
    tokens = [
        t for t in re.findall(r"[A-Z0-9]{4,}", str(text or "").upper())
        if t not in STOPWORDS and not t.isdigit()
    ]
    return tuple(tokens[:3])


def load_catalog_lookup() -> Tuple[Dict[str, Dict[str, Any]], Dict[Tuple[str, ...], List[Dict[str, Any]]]]:
    lookup: Dict[str, Dict[str, Any]] = {}
    sig_lookup: Dict[Tuple[str, ...], List[Dict[str, Any]]] = {}
    if not INDEXED_DIR.exists():
        return lookup, sig_lookup

    for f in sorted(INDEXED_DIR.glob("*.csv")):
        try:
            df = pd.read_csv(f, dtype=str, on_bad_lines="skip")
            if df.empty:
                continue
            df.columns = [c.strip().lower() for c in df.columns]
            upc_c = next((c for c in ("gtin14", "upc", "upc_raw") if c in df.columns), None)
            mpn_c = next((c for c in ("mpn", "clean_mpn", "bci_item", "sku") if c in df.columns), None)
            title_c = next((c for c in ("title", "description") if c in df.columns), None)
            cost_c = next((c for c in ("unit_cost", "wholesale_cost", "price") if c in df.columns), None)
            wt_c = next((c for c in ("weight_lbs", "weight") if c in df.columns), None)
            case_c = next((c for c in ("case_qty", "pack_qty") if c in df.columns), None)
            if not title_c:
                continue

            for _, r in df.iterrows():
                dist_title = str(r.get(title_c) or "").strip()
                if not dist_title:
                    continue
                try:
                    unit_cost = float(str(r.get(cost_c) or "0").replace("$", "").strip() or 0.0)
                except ValueError:
                    unit_cost = 0.0
                try:
                    dist_wt = float(str(r.get(wt_c) or "0").strip() or 0.0)
                except ValueError:
                    dist_wt = 0.0
                try:
                    case_qty = int(float(str(r.get(case_c) or "1").strip() or 1))
                except ValueError:
                    case_qty = 1

                rec = {
                    "dist_title": dist_title,
                    "unit_cost": unit_cost,
                    "dist_weight_lbs": dist_wt,
                    "case_qty": max(1, case_qty),
                }
                if upc_c and r.get(upc_c):
                    digits = re.sub(r"\D", "", str(r[upc_c]))
                    if len(digits) >= 8:
                        lookup[f"UPC:{digits.zfill(14)}"] = rec
                if mpn_c and r.get(mpn_c):
                    mpn_clean = re.sub(r"[^A-Z0-9]", "", str(r[mpn_c]).upper())
                    if len(mpn_clean) >= 4:
                        lookup[f"MPN:{mpn_clean}"] = rec

                sig = title_signature(dist_title)
                if len(sig) >= 2:
                    sig_lookup.setdefault(sig, []).append(rec)
        except Exception:
            continue
    return lookup, sig_lookup


def find_fuzzy_catalog_rec(
    amz_title: str,
    cogs: float,
    sig_lookup: Dict[Tuple[str, ...], List[Dict[str, Any]]],
) -> Optional[Dict[str, Any]]:
    sig = title_signature(amz_title)
    if len(sig) < 2:
        return None
    candidates = sig_lookup.get(sig, [])
    if not candidates:
        return None
    for c in candidates:
        if c["unit_cost"] > 0 and abs(c["unit_cost"] - cogs) <= 0.15:
            return c
    return candidates[0]


def get_spapi_token() -> str:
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
    except Exception:
        pass
    return ""


def fetch_spapi_specs(asins: list, token: str) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    if not token or not asins:
        return out
    for i in range(0, len(asins), 20):
        batch = asins[i : i + 20]
        try:
            r = requests.get(
                "https://sellingpartnerapi-na.amazon.com/catalog/2022-04-01/items",
                headers={"x-amz-access-token": token},
                params={
                    "marketplaceIds": "ATVPDKIKX0DER",
                    "identifiers": ",".join(batch),
                    "identifiersType": "ASIN",
                    "includedData": "summaries,dimensions,attributes",
                },
                timeout=25,
            )
            if r.status_code == 429:
                time.sleep(2.5)
                continue
            if r.status_code != 200:
                continue
            for item in (r.json().get("items") or []):
                asin = str(item.get("asin") or "").upper()
                summ = (item.get("summaries") or [{}])[0]
                pkg_qty = int(summ.get("packageQuantity") or 1)
                attrs = item.get("attributes") or {}

                unit_cnt = 1
                uc_list = attrs.get("unit_count") or []
                if uc_list and isinstance(uc_list, list):
                    try:
                        unit_cnt = max(1, int(float(uc_list[0].get("value") or 1)))
                    except Exception:
                        unit_cnt = 1

                attr_size_text = ""
                for attr_key in ("net_content_volume", "net_content_weight", "item_volume", "size"):
                    entries = attrs.get(attr_key) or []
                    if entries and isinstance(entries, list):
                        val = entries[0].get("value")
                        unit = entries[0].get("unit") or ""
                        if val is not None:
                            attr_size_text = f"{val} {unit}".strip()
                            break

                wt_lbs = 0.0
                for dim_grp in (item.get("dimensions") or []):
                    pkg = dim_grp.get("package") or {}
                    wt_obj = pkg.get("weight") or {}
                    val = float(wt_obj.get("value") or 0.0)
                    unit = str(wt_obj.get("unit") or "").lower()
                    if val > 0:
                        wt_lbs = val * 2.20462 if "kilo" in unit else (val / 16.0 if "ounce" in unit else val)
                        break

                out[asin] = {
                    "package_qty": max(1, pkg_qty, unit_cnt),
                    "amz_weight_lbs": round(wt_lbs, 2),
                    "attr_size_text": attr_size_text,
                }
            time.sleep(0.55)
        except Exception:
            time.sleep(1.0)
    return out


def fetch_live_distributor_snippet(direct_url: str) -> str:
    if not direct_url or not direct_url.startswith("http"):
        return ""
    try:
        r = requests.get(direct_url, headers=HEADERS, timeout=10)
        if r.status_code == 200 and r.text:
            clean = re.sub(r"<[^>]+>", " ", r.text)
            return re.sub(r"\s+", " ", clean)[:4000]
    except Exception:
        pass
    return ""


def _strip_manual_tags(notes: str) -> str:
    cleaned = notes or ""
    for tag in (
        "[LOW SCORE - MANUAL MATCH]",
        "[VERIFY SIZE/PACK]",
        "[QUARANTINED: UNVERIFIED SUB-15% COGS]",
    ):
        cleaned = cleaned.replace(tag, "")
    return re.sub(r"\s+", " ", cleaned).strip()


def _exec_write(conn: sqlite3.Connection, cur: sqlite3.Cursor, sql: str, params: tuple) -> None:
    """Commit each write individually with retry/backoff to avoid WAL lock collisions."""
    for attempt in range(6):
        try:
            cur.execute(sql, params)
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc).lower() or attempt == 5:
                raise
            time.sleep(1.5 * (attempt + 1))


def gemini_double_check(
    client: Any,
    asin: str,
    amz_title: str,
    sp_spec: Dict[str, Any],
    vendor: str,
    dist_text: str,
    cogs: float,
    bb: float,
    roi: float,
    notes: str,
) -> Tuple[str, int, str]:
    if client is None:
        return "MANUAL_REVIEW", 1, "No Gemini client configured"

    prompt = f"""You are auditing a high-ROI (>150%) Amazon FBA wholesale lead to verify it is a genuine match and not a pack-size or variant error.

Amazon Listing:
- ASIN: {asin}
- Title: {amz_title}
- Buy Box: ${bb:.2f}
- SP-API Size/Attr: {sp_spec.get("attr_size_text") or "N/A"}
- SP-API Package Qty: {sp_spec.get("package_qty", 1)}
- SP-API Weight (lbs): {sp_spec.get("amz_weight_lbs", 0)}

Distributor Record:
- Vendor: {vendor}
- Wholesale Cost: ${cogs:.2f} ({(cogs / bb * 100.0) if bb else 0:.1f}% of Buy Box, {roi:.1f}% ROI)
- Catalog/Page Text: {(dist_text or "Not available")[:800]}
- Existing Notes: {notes[:300]}

Respond ONLY with valid JSON (no markdown fences):
{{
  "verdict": "APPROVE" | "ADJUST_PACK" | "REJECT" | "MANUAL_REVIEW",
  "pack_multiplier": 1,
  "reason": "short 1-sentence explanation"
}}
Rules:
- APPROVE: Same product, same sellable unit/pack count, legitimate wholesale margin.
- ADJUST_PACK: Same product, distributor cost is for 1 unit, but Amazon title clearly sells a pack of N (set pack_multiplier to N).
- REJECT: Wrong product, wrong size/variant, or obviously broken cost.
- MANUAL_REVIEW: Only if genuinely ambiguous with insufficient info."""

    for model_name in GEMINI_MODELS:
        try:
            resp = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(temperature=0.0),
            )
            raw = (resp.text or "").strip()
            raw = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw, flags=re.I).strip()
            data = json.loads(raw)
            verdict = str(data.get("verdict") or "MANUAL_REVIEW").upper().strip()
            if verdict not in ("APPROVE", "ADJUST_PACK", "REJECT", "MANUAL_REVIEW"):
                verdict = "MANUAL_REVIEW"
            pack_mult = max(1, int(data.get("pack_multiplier") or 1))
            reason = str(data.get("reason") or "").strip()[:140]
            return verdict, pack_mult, reason
        except Exception as exc:
            logger.warning("Gemini model %s error on %s: %s", model_name, asin, exc)
            continue

    return "MANUAL_REVIEW", 1, "Gemini API unavailable"


def push_integrity_updates_to_sheet(updated_asins: List[str]) -> None:
    if not updated_asins:
        return

    sync_script = ROOT_DIR / "tools" / "sync_verified_hits_to_sheets.py"
    if sync_script.exists():
        try:
            subprocess.run(
                [sys.executable, "-u", str(sync_script)],
                check=False,
                timeout=300,
            )
            logger.info("Auto-synced %d updated integrity notes to Google Sheets.", len(updated_asins))
        except Exception as exc:
            logger.warning("Auto-sync verified hits notice: %s", exc)


def run_integrity_audit() -> None:
    if not DB_PATH.exists():
        logger.warning("Database not found; skipping integrity audit.")
        return

    ai_client = None
    if HAS_GENAI and GEMINI_API_KEY:
        try:
            ai_client = genai.Client(api_key=GEMINI_API_KEY)
            logger.info("Gemini AI double-analysis enabled (models: %s).", ", ".join(GEMINI_MODELS))
        except Exception as exc:
            logger.warning("Could not initialize Gemini client: %s", exc)
    else:
        logger.warning("GEMINI_API_KEY or google-genai missing; >150% ROI fallback will be MANUAL_REVIEW.")

    cat_lookup, sig_lookup = load_catalog_lookup()
    conn = sqlite3.connect(str(DB_PATH), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 60000")
    cur = conn.cursor()

    cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    for col_name in ("upc", "mpn", "direct_url"):
        if col_name not in cols:
            cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} TEXT")
    conn.commit()

    rows = cur.execute("""
        SELECT asin, title, vendor, buy_box_price, wholesale_cost, net_profit, roi_percent, notes, status,
               COALESCE(upc, '') AS upc, COALESCE(mpn, '') AS mpn, COALESCE(direct_url, '') AS direct_url
        FROM verified_deals
        WHERE UPPER(COALESCE(status, 'ACTIVE')) IN ('ACTIVE', 'QUALIFIED', 'READY_TO_BUY', 'MANUAL_REVIEW')
    """).fetchall()

    suspect_asins = [
        r["asin"] for r in rows
        if float(r["roi_percent"] or 0) > ROI_AUDIT_THRESHOLD
        or (float(r["buy_box_price"] or 0) > 0 and (float(r["wholesale_cost"] or 0) / float(r["buy_box_price"])) < 0.25)
    ]

    token = get_spapi_token()
    spapi_specs = fetch_spapi_specs(suspect_asins, token) if suspect_asins else {}

    downgraded = 0
    rejected_bad_cogs = 0
    verified_ok = 0
    ai_approved = 0
    ai_adjusted = 0
    ai_calls = 0
    updated_asins: List[str] = []

    for r in rows:
        asin = r["asin"]
        amz_title = str(r["title"] or "")
        vendor = str(r["vendor"] or "")
        bb = float(r["buy_box_price"] or 0.0)
        cogs = float(r["wholesale_cost"] or 0.0)
        roi = float(r["roi_percent"] or 0.0)
        notes = str(r["notes"] or "")
        cur_status = str(r["status"] or "ACTIVE").upper()
        direct_url = str(r["direct_url"] or "")
        upc_digits = re.sub(r"\D", "", str(r["upc"] or ""))
        mpn_clean = re.sub(r"[^A-Z0-9]", "", str(r["mpn"] or "").upper())

        is_high_roi = roi > ROI_AUDIT_THRESHOLD or (bb > 0 and (cogs / bb) < 0.25)

        cat_rec = (
            (cat_lookup.get(f"UPC:{upc_digits.zfill(14)}") if len(upc_digits) >= 8 else None)
            or (cat_lookup.get(f"MPN:{mpn_clean}") if len(mpn_clean) >= 4 else None)
            or find_fuzzy_catalog_rec(amz_title, cogs, sig_lookup)
        )

        sp = spapi_specs.get(asin, {})
        amz_meas = normalize_measurement(sp.get("attr_size_text") or amz_title) or normalize_measurement(amz_title)
        dist_source_text = cat_rec["dist_title"] if cat_rec else ""

        if not dist_source_text and is_high_roi and direct_url:
            dist_source_text = fetch_live_distributor_snippet(direct_url)

        dist_meas = normalize_measurement(dist_source_text) if dist_source_text else None

        # 1) Compare normalized size/volume/count between Amazon (SP-API + title) and Distributor
        if amz_meas and dist_meas and amz_meas[0] == dist_meas[0]:
            ratio = amz_meas[1] / max(0.001, dist_meas[1])
            if ratio > 1.20 or ratio < 0.80:
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"[LOW SCORE - MANUAL MATCH: Size Amz {amz_meas[2]} vs Dist {dist_meas[2]}] {clean_notes}".strip()
                if cur_status != "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'MANUAL_REVIEW', notes = ? WHERE asin = ?",
                        (new_notes, asin),
                    )
                    downgraded += 1
                    updated_asins.append(asin)
                continue
            else:
                proof = f"[SIZE VERIFIED: Amz {amz_meas[2]} == Dist {dist_meas[2]}]"
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"{proof} {clean_notes}".strip() if proof not in clean_notes else clean_notes
                if cur_status == "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'ACTIVE', notes = ? WHERE asin = ?",
                        (new_notes, asin),
                    )
                    verified_ok += 1
                    updated_asins.append(asin)
                continue

        # 2) Compare Amazon SP-API package weight vs distributor weight
        amz_wt = float(sp.get("amz_weight_lbs") or 0.0)
        dist_wt = float(cat_rec.get("dist_weight_lbs") or 0.0) if cat_rec else 0.0
        if amz_wt > 0.5 and dist_wt > 0.05:
            if (amz_wt / dist_wt) > 2.5:
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"[LOW SCORE - MANUAL MATCH: Weight Amz {amz_wt}lb vs Dist {dist_wt}lb] {clean_notes}".strip()
                if cur_status != "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'MANUAL_REVIEW', notes = ? WHERE asin = ?",
                        (new_notes, asin),
                    )
                    downgraded += 1
                    updated_asins.append(asin)
                continue
            elif 0.65 <= (amz_wt / dist_wt) <= 1.35:
                proof = f"[WEIGHT VERIFIED: Amz {amz_wt}lb == Dist {dist_wt}lb]"
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"{proof} {clean_notes}".strip() if proof not in clean_notes else clean_notes
                if cur_status == "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'ACTIVE', notes = ? WHERE asin = ?",
                        (new_notes, asin),
                    )
                    verified_ok += 1
                    updated_asins.append(asin)
                continue

        # 3) Route unverified extreme sub-15% COGS outliers directly to REJECTED_BAD_COGS (aligned with matcher v3.9)
        if bb > 0 and (cogs / bb) < 0.15:
            clean_notes = _strip_manual_tags(notes)
            new_notes = f"[REJECTED_BAD_COGS: Sub-15% COGS / Pack Check] {clean_notes}".strip()
            if cur_status != "REJECTED_BAD_COGS" or new_notes != notes:
                _exec_write(
                    conn, cur,
                    "UPDATE verified_deals SET status = 'REJECTED_BAD_COGS', notes = ? WHERE asin = ?",
                    (new_notes, asin),
                )
                rejected_bad_cogs += 1
                updated_asins.append(asin)
            continue

        # 4) Gemini AI double-analysis for remaining >150% ROI / sub-25% COGS leads
        if is_high_roi:
            if "[AI VERIFIED:" in notes or "[AI VERIFIED AUTO-PACK:" in notes:
                continue

            if ai_client is None or ai_calls >= MAX_AI_CALLS_PER_RUN:
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"[LOW SCORE - MANUAL MATCH: Verify Size/Pack] {clean_notes}".strip()
                if cur_status != "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'MANUAL_REVIEW', notes = ? WHERE asin = ?",
                        (new_notes, asin),
                    )
                    downgraded += 1
                    updated_asins.append(asin)
                continue

            ai_calls += 1
            verdict, pack_mult, reason = gemini_double_check(
                client=ai_client,
                asin=asin,
                amz_title=amz_title,
                sp_spec=sp,
                vendor=vendor,
                dist_text=dist_source_text,
                cogs=cogs,
                bb=bb,
                roi=roi,
                notes=notes,
            )
            clean_notes = _strip_manual_tags(notes)

            if verdict == "APPROVE":
                new_notes = f"[AI VERIFIED: {reason}] {clean_notes}".strip()
                _exec_write(
                    conn, cur,
                    "UPDATE verified_deals SET status = 'ACTIVE', notes = ? WHERE asin = ?",
                    (new_notes, asin),
                )
                ai_approved += 1
                updated_asins.append(asin)

            elif verdict == "ADJUST_PACK" and pack_mult > 1:
                adj_cogs = round(cogs * pack_mult, 2)
                est_fba = round(min(7.50, max(3.68, bb * 0.18)), 2)
                adj_net = round(bb * 0.85 - est_fba - adj_cogs, 2)
                adj_roi = round((adj_net / max(0.01, adj_cogs)) * 100.0, 2)
                ratio = adj_cogs / bb if bb > 0 else 0
                if MIN_COGS_RATIO <= ratio <= MAX_COGS_RATIO and adj_net >= MIN_NET_PROFIT:
                    new_notes = f"[AI VERIFIED AUTO-PACK: {pack_mult}x ${cogs:.2f} = ${adj_cogs:.2f} | {reason}] {clean_notes}".strip()
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'ACTIVE', wholesale_cost = ?, net_profit = ?, roi_percent = ?, notes = ? WHERE asin = ?",
                        (adj_cogs, adj_net, adj_roi, new_notes, asin),
                    )
                    ai_adjusted += 1
                else:
                    new_notes = f"[REJECTED_BAD_COGS: AI {pack_mult}x -> ${adj_cogs:.2f} ({ratio:.1%}) | {reason}] {clean_notes}".strip()
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'REJECTED_BAD_COGS', wholesale_cost = ?, net_profit = ?, roi_percent = ?, notes = ? WHERE asin = ?",
                        (adj_cogs, adj_net, adj_roi, new_notes, asin),
                    )
                    rejected_bad_cogs += 1
                updated_asins.append(asin)

            elif verdict == "REJECT":
                new_notes = f"[REJECTED_BAD_COGS: AI {reason}] {clean_notes}".strip()
                _exec_write(
                    conn, cur,
                    "UPDATE verified_deals SET status = 'REJECTED_BAD_COGS', notes = ? WHERE asin = ?",
                    (new_notes, asin),
                )
                rejected_bad_cogs += 1
                updated_asins.append(asin)

            else:
                new_notes = f"[LOW SCORE - MANUAL MATCH: AI {reason}] {clean_notes}".strip()
                if cur_status != "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(
                        conn, cur,
                        "UPDATE verified_deals SET status = 'MANUAL_REVIEW', notes = ? WHERE asin = ?",
                        (new_notes, asin),
                    )
                    downgraded += 1
                    updated_asins.append(asin)

    conn.close()
    logger.info(
        f"Match Integrity Audit v2.5 (>150% ROI + Gemini AI) complete: "
        f"verified_ok={verified_ok}, ai_approved={ai_approved}, ai_adjusted={ai_adjusted}, "
        f"downgraded_to_manual_review={downgraded}, rejected_bad_cogs={rejected_bad_cogs}, ai_calls={ai_calls}."
    )

    push_integrity_updates_to_sheet(updated_asins=updated_asins)


if __name__ == "__main__":
    run_integrity_audit()
