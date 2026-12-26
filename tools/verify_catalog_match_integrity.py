#!/usr/bin/env python3
"""
tools/verify_catalog_match_integrity.py (v2.6 — Free-Tier Batched Gemini AI + Cooldown State)
-------------------------------------------------------------------------------------------------
Audits ALL leads above 150% ROI using deterministic checks first, then batches 10 leads per
Gemini API call across free-tier models with persistent daily quota cooldown tracking:
1. Deterministic checks (zero AI quota):
   - SP-API size/volume/weight vs distributor catalog.
   - Exact matches -> ACTIVE (`[SIZE VERIFIED]` / `[WEIGHT VERIFIED]`).
   - Hard size/weight mismatches -> MANUAL_REVIEW (`[LOW SCORE - MANUAL MATCH]`).
   - Extreme unverified sub-15% COGS outliers -> REJECTED_BAD_COGS (aligned with matcher v3.9).
2. Free-Tier Batched Gemini AI double-analysis:
   - Packs 10 leads per request (10x fewer RPD used).
   - Rotates across free-tier models: gemini-4-hydrogen, gemini-3.8-flash, gemini-3.6-flash,
     gemini-3.1-flash-lite, gemini-3.5-flash-lite.
   - Persists exhausted models in `/app/data/gemini_quota_state.json` until next UTC day
     so it never wastes retries on a 429 daily limit.
   - Sleeps 12s between batches to stay safely under 5 RPM free-tier limits.
   - Verdicts: APPROVE (ACTIVE), ADJUST_PACK (cost * N + re-check), REJECT (REJECTED_BAD_COGS),
     or MANUAL_REVIEW (only when truly ambiguous).
3. WAL-safe SQLite writes with busy_timeout + per-row commit/retry.
"""

import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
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
QUOTA_STATE_PATH = DATA_DIR / "gemini_quota_state.json"

ROI_AUDIT_THRESHOLD = 150.0
MIN_COGS_RATIO = float(os.getenv("MIN_VERIFIED_COGS_RATIO", "0.15"))
MAX_COGS_RATIO = float(os.getenv("MAX_VERIFIED_COGS_RATIO", "0.75"))
MIN_NET_PROFIT = 2.50

GEMINI_API_KEY = (os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY") or "").strip()
GEMINI_MODELS = [
    "gemini-4-hydrogen",
    "gemini-3.8-flash",
    "gemini-3.6-flash",
    "gemini-3.1-flash-lite",
    "gemini-3.5-flash-lite",
]
BATCH_SIZE = int(os.getenv("AI_VERIFY_BATCH_SIZE", "10"))
RPM_SLEEP_SECONDS = float(os.getenv("AI_VERIFY_SLEEP_SEC", "12.5"))
MAX_BATCH_CALLS_PER_RUN = int(os.getenv("MAX_AI_BATCH_CALLS", "25"))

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


def _today_key() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _load_exhausted_models() -> set:
    if not QUOTA_STATE_PATH.exists():
        return set()
    try:
        data = json.loads(QUOTA_STATE_PATH.read_text(encoding="utf-8"))
        if data.get("date") == _today_key():
            return set(data.get("exhausted_models") or [])
    except Exception:
        pass
    return set()


def _mark_model_exhausted(model_name: str, exhausted: set) -> None:
    exhausted.add(model_name)
    try:
        QUOTA_STATE_PATH.write_text(
            json.dumps({"date": _today_key(), "exhausted_models": sorted(exhausted)}, indent=2),
            encoding="utf-8",
        )
    except Exception:
        pass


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
    for attempt in range(6):
        try:
            cur.execute(sql, params)
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc).lower() or attempt == 5:
                raise
            time.sleep(1.5 * (attempt + 1))


def gemini_batch_double_check(
    client: Any,
    batch: List[Dict[str, Any]],
    exhausted_models: set,
) -> Tuple[Dict[str, Tuple[str, int, str]], bool]:
    """
    Audit a batch of leads in ONE Gemini API call.
    Returns: (results_by_asin, all_models_exhausted)
    """
    available_models = [m for m in GEMINI_MODELS if m not in exhausted_models]
    if not available_models:
        return {}, True

    items_json = json.dumps(
        [
            {
                "asin": it["asin"],
                "amz_title": it["amz_title"][:160],
                "buy_box": round(it["bb"], 2),
                "sp_size": it["sp"].get("attr_size_text") or "N/A",
                "sp_pkg_qty": it["sp"].get("package_qty", 1),
                "sp_wt_lbs": it["sp"].get("amz_weight_lbs", 0),
                "vendor": it["vendor"],
                "cost": round(it["cogs"], 2),
                "roi_pct": round(it["roi"], 1),
                "dist_text": (it["dist_text"] or "Not available")[:300],
            }
            for it in batch
        ],
        ensure_ascii=False,
    )

    prompt = f"""Audit these {len(batch)} high-ROI (>150%) Amazon FBA wholesale leads. Verify each is a genuine match and not a pack-size or variant error.

Leads JSON:
{items_json}

Respond ONLY with a valid JSON array (no markdown fences), one object per ASIN:
[
  {{
    "asin": "B0XXXXXXXX",
    "verdict": "APPROVE" | "ADJUST_PACK" | "REJECT" | "MANUAL_REVIEW",
    "pack_multiplier": 1,
    "reason": "short 1-sentence reason"
  }}
]
Rules:
- APPROVE: Same product, same sellable unit/pack count, legitimate wholesale margin.
- ADJUST_PACK: Same product, distributor cost is for 1 unit, Amazon clearly sells a pack of N (set pack_multiplier to N).
- REJECT: Wrong product, wrong size/variant, or obviously broken cost.
- MANUAL_REVIEW: Only if genuinely ambiguous with insufficient info."""

    for model_name in available_models:
        try:
            resp = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(temperature=0.0),
            )
            raw = (resp.text or "").strip()
            raw = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw, flags=re.I).strip()
            arr = json.loads(raw)
            if not isinstance(arr, list):
                continue

            out: Dict[str, Tuple[str, int, str]] = {}
            for row in arr:
                asin = str(row.get("asin") or "").upper().strip()
                if not asin:
                    continue
                verdict = str(row.get("verdict") or "MANUAL_REVIEW").upper().strip()
                if verdict not in ("APPROVE", "ADJUST_PACK", "REJECT", "MANUAL_REVIEW"):
                    verdict = "MANUAL_REVIEW"
                pack_mult = max(1, int(row.get("pack_multiplier") or 1))
                reason = str(row.get("reason") or "").strip()[:140]
                out[asin] = (verdict, pack_mult, reason)
            logger.info("Batch of %d leads audited by %s (%d verdicts returned).", len(batch), model_name, len(out))
            return out, False
        except Exception as exc:
            msg = str(exc)
            if "429" in msg or "RESOURCE_EXHAUSTED" in msg or "PerDay" in msg:
                logger.warning("Model %s hit daily/quota limit; skipping for today.", model_name)
                _mark_model_exhausted(model_name, exhausted_models)
            elif "404" in msg or "NOT_FOUND" in msg:
                logger.warning("Model %s not found; skipping for today.", model_name)
                _mark_model_exhausted(model_name, exhausted_models)
            else:
                logger.warning("Model %s temporary error: %s", model_name, msg[:140])
            continue

    all_done = all(m in exhausted_models for m in GEMINI_MODELS)
    return {}, all_done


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

    exhausted_models = _load_exhausted_models()
    ai_client = None
    if HAS_GENAI and GEMINI_API_KEY:
        try:
            ai_client = genai.Client(api_key=GEMINI_API_KEY)
            remaining = [m for m in GEMINI_MODELS if m not in exhausted_models]
            logger.info(
                "Gemini Free-Tier Batch Audit enabled (batch=%d, sleep=%.1fs, active_models=%s).",
                BATCH_SIZE,
                RPM_SLEEP_SECONDS,
                ", ".join(remaining) if remaining else "NONE (all exhausted today)",
            )
        except Exception as exc:
            logger.warning("Could not initialize Gemini client: %s", exc)
    else:
        logger.warning("GEMINI_API_KEY or google-genai missing; AI queue will wait until configured.")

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
    ai_batches = 0
    updated_asins: List[str] = []
    ai_queue: List[Dict[str, Any]] = []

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

        # 1) Exact size/volume/count check
        if amz_meas and dist_meas and amz_meas[0] == dist_meas[0]:
            ratio = amz_meas[1] / max(0.001, dist_meas[1])
            if ratio > 1.20 or ratio < 0.80:
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"[LOW SCORE - MANUAL MATCH: Size Amz {amz_meas[2]} vs Dist {dist_meas[2]}] {clean_notes}".strip()
                if cur_status != "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(conn, cur, "UPDATE verified_deals SET status = 'MANUAL_REVIEW', notes = ? WHERE asin = ?", (new_notes, asin))
                    downgraded += 1
                    updated_asins.append(asin)
                continue
            else:
                proof = f"[SIZE VERIFIED: Amz {amz_meas[2]} == Dist {dist_meas[2]}]"
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"{proof} {clean_notes}".strip() if proof not in clean_notes else clean_notes
                if cur_status == "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(conn, cur, "UPDATE verified_deals SET status = 'ACTIVE', notes = ? WHERE asin = ?", (new_notes, asin))
                    verified_ok += 1
                    updated_asins.append(asin)
                continue

        # 2) SP-API weight check
        amz_wt = float(sp.get("amz_weight_lbs") or 0.0)
        dist_wt = float(cat_rec.get("dist_weight_lbs") or 0.0) if cat_rec else 0.0
        if amz_wt > 0.5 and dist_wt > 0.05:
            if (amz_wt / dist_wt) > 2.5:
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"[LOW SCORE - MANUAL MATCH: Weight Amz {amz_wt}lb vs Dist {dist_wt}lb] {clean_notes}".strip()
                if cur_status != "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(conn, cur, "UPDATE verified_deals SET status = 'MANUAL_REVIEW', notes = ? WHERE asin = ?", (new_notes, asin))
                    downgraded += 1
                    updated_asins.append(asin)
                continue
            elif 0.65 <= (amz_wt / dist_wt) <= 1.35:
                proof = f"[WEIGHT VERIFIED: Amz {amz_wt}lb == Dist {dist_wt}lb]"
                clean_notes = _strip_manual_tags(notes)
                new_notes = f"{proof} {clean_notes}".strip() if proof not in clean_notes else clean_notes
                if cur_status == "MANUAL_REVIEW" or new_notes != notes:
                    _exec_write(conn, cur, "UPDATE verified_deals SET status = 'ACTIVE', notes = ? WHERE asin = ?", (new_notes, asin))
                    verified_ok += 1
                    updated_asins.append(asin)
                continue

        # 3) Route extreme unverified sub-15% COGS outliers directly to REJECTED_BAD_COGS
        if bb > 0 and (cogs / bb) < 0.15:
            clean_notes = _strip_manual_tags(notes)
            new_notes = f"[REJECTED_BAD_COGS: Sub-15% COGS / Pack Check] {clean_notes}".strip()
            if cur_status != "REJECTED_BAD_COGS" or new_notes != notes:
                _exec_write(conn, cur, "UPDATE verified_deals SET status = 'REJECTED_BAD_COGS', notes = ? WHERE asin = ?", (new_notes, asin))
                rejected_bad_cogs += 1
                updated_asins.append(asin)
            continue

        # 4) Queue remaining >150% ROI / sub-25% COGS leads for batched free-tier AI audit
        if is_high_roi:
            if "[AI VERIFIED:" in notes or "[AI VERIFIED AUTO-PACK:" in notes:
                continue
            ai_queue.append({
                "asin": asin,
                "amz_title": amz_title,
                "vendor": vendor,
                "bb": bb,
                "cogs": cogs,
                "roi": roi,
                "notes": notes,
                "cur_status": cur_status,
                "sp": sp,
                "dist_text": dist_source_text,
            })

    # Process AI queue in batches of BATCH_SIZE (10 leads per API call)
    logger.info("AI queue has %d leads waiting (~%d batch calls needed).", len(ai_queue), (len(ai_queue) + BATCH_SIZE - 1) // BATCH_SIZE)
    if ai_client and ai_queue:
        for i in range(0, len(ai_queue), BATCH_SIZE):
            if ai_batches >= MAX_BATCH_CALLS_PER_RUN:
                logger.info("Reached MAX_BATCH_CALLS_PER_RUN=%d; remaining leads stay queued for next run.", MAX_BATCH_CALLS_PER_RUN)
                break
            batch = ai_queue[i : i + BATCH_SIZE]
            if ai_batches > 0:
                time.sleep(RPM_SLEEP_SECONDS)
            ai_batches += 1
            verdicts, all_exhausted = gemini_batch_double_check(ai_client, batch, exhausted_models)
            if all_exhausted:
                logger.info("All free-tier Gemini models exhausted for today; remaining leads stay queued for tomorrow.")
                break

            for it in batch:
                asin = it["asin"]
                if asin not in verdicts:
                    continue
                verdict, pack_mult, reason = verdicts[asin]
                clean_notes = _strip_manual_tags(it["notes"])
                bb, cogs = it["bb"], it["cogs"]

                if verdict == "APPROVE":
                    new_notes = f"[AI VERIFIED: {reason}] {clean_notes}".strip()
                    _exec_write(conn, cur, "UPDATE verified_deals SET status = 'ACTIVE', notes = ? WHERE asin = ?", (new_notes, asin))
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
                        _exec_write(conn, cur, "UPDATE verified_deals SET status = 'ACTIVE', wholesale_cost = ?, net_profit = ?, roi_percent = ?, notes = ? WHERE asin = ?", (adj_cogs, adj_net, adj_roi, new_notes, asin))
                        ai_adjusted += 1
                    else:
                        new_notes = f"[REJECTED_BAD_COGS: AI {pack_mult}x -> ${adj_cogs:.2f} ({ratio:.1%}) | {reason}] {clean_notes}".strip()
                        _exec_write(conn, cur, "UPDATE verified_deals SET status = 'REJECTED_BAD_COGS', wholesale_cost = ?, net_profit = ?, roi_percent = ?, notes = ? WHERE asin = ?", (adj_cogs, adj_net, adj_roi, new_notes, asin))
                        rejected_bad_cogs += 1
                    updated_asins.append(asin)
                elif verdict == "REJECT":
                    new_notes = f"[REJECTED_BAD_COGS: AI {reason}] {clean_notes}".strip()
                    _exec_write(conn, cur, "UPDATE verified_deals SET status = 'REJECTED_BAD_COGS', notes = ? WHERE asin = ?", (new_notes, asin))
                    rejected_bad_cogs += 1
                    updated_asins.append(asin)
                else:
                    new_notes = f"[LOW SCORE - MANUAL MATCH: AI {reason}] {clean_notes}".strip()
                    if it["cur_status"] != "MANUAL_REVIEW" or new_notes != it["notes"]:
                        _exec_write(conn, cur, "UPDATE verified_deals SET status = 'MANUAL_REVIEW', notes = ? WHERE asin = ?", (new_notes, asin))
                        downgraded += 1
                        updated_asins.append(asin)

    conn.close()
    logger.info(
        f"Match Integrity Audit v2.6 complete: verified_ok={verified_ok}, ai_approved={ai_approved}, "
        f"ai_adjusted={ai_adjusted}, downgraded_to_manual_review={downgraded}, "
        f"rejected_bad_cogs={rejected_bad_cogs}, ai_batches={ai_batches}, queued_remaining={max(0, len(ai_queue) - ai_approved - ai_adjusted)}."
    )

    push_integrity_updates_to_sheet(updated_asins=updated_asins)


if __name__ == "__main__":
    run_integrity_audit()
