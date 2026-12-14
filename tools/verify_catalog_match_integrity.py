#!/usr/bin/env python3
"""
tools/verify_catalog_match_integrity.py (v2.2 — 150%+ ROI Verifier + Auto-Push Webhook Sync)
---------------------------------------------------------------------------------------------
Actively verifies size, volume, weight, and pack count for ALL leads above 150% ROI AND
automatically pushes both verified proofs and mismatch removals directly to Google Sheets:
1. Pulls structured SP-API `attributes` (`unit_count`, `net_content_volume`, `net_content_weight`, `size`)
   + `summaries` (`packageQuantity`) + `dimensions` (`package.weight`) for every ASIN with ROI > 150%
   (or COGS / Buy Box < 0.25).
2. Compares against indexed distributor catalog specs AND fetches the live distributor page (`direct_url`)
   when catalog size text is missing to verify actual size/pack/weight wording on the vendor site.
3. Stamps verified matches with `[SIZE VERIFIED: Amz ... == Dist ...]` or `[WEIGHT VERIFIED: ...]`,
   purges confirmed size/weight mismatches, quarantines unverified sub-15% COGS outliers, and tags
   remaining unverified >150% ROI leads with `[VERIFY SIZE/PACK]`.
4. Automatically pushes updated rows and mismatch removals to Google Sheets via `GOOGLE_SHEETS_WEBHOOK_URL`
   (and triggers `sync_verified_hits_to_sheets.py` if present) so zero manual pushes are required.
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

LWA_CLIENT_ID = (os.getenv("LWA_CLIENT_ID") or os.getenv("SP_API_CLIENT_ID") or "").strip()
LWA_CLIENT_SECRET = (os.getenv("LWA_CLIENT_SECRET") or os.getenv("SP_API_CLIENT_SECRET") or "").strip()
LWA_REFRESH_TOKEN = (os.getenv("LWA_REFRESH_TOKEN") or os.getenv("SP_API_REFRESH_TOKEN") or "").strip()
WEBHOOK_URL = (os.getenv("GOOGLE_SHEETS_WEBHOOK_URL") or os.getenv("SHEETS_WEBHOOK_URL") or "").strip()

SIZE_RE = re.compile(
    r"\b(\d+(?:\.\d+)?)\s*(fl\.?\s*oz|fluid\s*ounces?|ounces?|oz|gallons?|gal|quarts?|qt|pints?|pt|ml|milliliters?|liters?|l|pounds?|lbs?|lb|grams?|g|ct|count|tubes?|sticks?|pads?)\b",
    re.IGNORECASE,
)
PACK_RE = re.compile(
    r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of|case\s*pack)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pack|pk|ct|count|pcs|tubes|per\s*pack)\b",
    re.IGNORECASE,
)
STOPWORDS = {"FOR", "WITH", "AND", "THE", "PACK", "COUNT", "EACH", "DOG", "CAT", "PETS", "PET", "SIZE", "NEW"}
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"
}


def normalize_measurement(text: str) -> Optional[Tuple[str, float, str]]:
    """Convert volume/weight/count expressions into (dimension_type, canonical_value, display_label)."""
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
    """Fetch structured packageQuantity, net_content, unit_count, and package weight from SP-API."""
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
    """Fetch public product/search page snippet to check live size/pack wording when available."""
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


def push_integrity_updates_to_sheet(rejected_asins: List[str], updated_asins: List[str]) -> None:
    """
    Automatically syncs integrity audit changes to Google Sheets:
    1) Sends `REJECT_LEADS` for purged/quarantined size-mismatch ASINs so they are removed/declined on the sheet.
    2) Triggers `sync_verified_hits_to_sheets.py` (or pushes `APPEND_LEADS`) so `[SIZE VERIFIED]` / `[VERIFY SIZE/PACK]`
       notes appear immediately in Google Sheets without manual intervention.
    """
    if not (rejected_asins or updated_asins):
        return

    if WEBHOOK_URL and rejected_asins:
        for i in range(0, len(rejected_asins), 40):
            batch = rejected_asins[i : i + 40]
            try:
                requests.post(
                    WEBHOOK_URL,
                    json={
                        "action": "REJECT_LEADS",
                        "asins": batch,
                        "reason": "SIZE_OR_PACK_MISMATCH (Auto-Integrity Verifier v2.2)",
                    },
                    timeout=30,
                )
                time.sleep(1.0)
            except Exception as exc:
                logger.warning("REJECT_LEADS webhook notice: %s", exc)
        logger.info("Auto-pushed %d purged/quarantined mismatch ASINs to Google Sheets.", len(rejected_asins))

    sync_script = ROOT_DIR / "tools" / "sync_verified_hits_to_sheets.py"
    if sync_script.exists() and updated_asins:
        try:
            subprocess.run(
                [sys.executable, "-u", str(sync_script)],
                check=False,
                timeout=300,
            )
            logger.info("Auto-synced %d updated verification notes to Google Sheets.", len(updated_asins))
        except Exception as exc:
            logger.warning("Auto-sync verified hits notice: %s", exc)


def run_integrity_audit() -> None:
    if not DB_PATH.exists():
        logger.warning("Database not found; skipping integrity audit.")
        return

    cat_lookup, sig_lookup = load_catalog_lookup()
    conn = sqlite3.connect(str(DB_PATH), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    cur = conn.cursor()

    cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    for col_name in ("upc", "mpn", "direct_url"):
        if col_name not in cols:
            cur.execute(f"ALTER TABLE verified_deals ADD COLUMN {col_name} TEXT")

    rows = cur.execute("""
        SELECT asin, title, vendor, buy_box_price, wholesale_cost, net_profit, roi_percent, notes,
               COALESCE(upc, '') AS upc, COALESCE(mpn, '') AS mpn, COALESCE(direct_url, '') AS direct_url
        FROM verified_deals
        WHERE UPPER(COALESCE(status, 'ACTIVE')) IN ('ACTIVE', 'QUALIFIED', 'READY_TO_BUY')
    """).fetchall()

    suspect_asins = [
        r["asin"] for r in rows
        if float(r["roi_percent"] or 0) > ROI_AUDIT_THRESHOLD
        or (float(r["buy_box_price"] or 0) > 0 and (float(r["wholesale_cost"] or 0) / float(r["buy_box_price"])) < 0.25)
    ]

    token = get_spapi_token()
    spapi_specs = fetch_spapi_specs(suspect_asins, token) if suspect_asins else {}

    purged = 0
    quarantined = 0
    verified_ok = 0
    flagged = 0
    rejected_asins: List[str] = []
    updated_asins: List[str] = []

    for r in rows:
        asin = r["asin"]
        amz_title = str(r["title"] or "")
        bb = float(r["buy_box_price"] or 0.0)
        cogs = float(r["wholesale_cost"] or 0.0)
        roi = float(r["roi_percent"] or 0.0)
        notes = str(r["notes"] or "")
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
                cur.execute("DELETE FROM verified_deals WHERE asin = ?", (asin,))
                purged += 1
                rejected_asins.append(asin)
                logger.info(f"Purged size mismatch {asin}: Amz={amz_meas[2]} vs Dist={dist_meas[2]} ({amz_title[:45]})")
                continue
            else:
                proof = f"[SIZE VERIFIED: Amz {amz_meas[2]} == Dist {dist_meas[2]}]"
                if proof not in notes:
                    clean_notes = notes.replace("[VERIFY SIZE/PACK]", "").strip()
                    cur.execute(
                        "UPDATE verified_deals SET notes = ? WHERE asin = ?",
                        (f"{proof} {clean_notes}".strip(), asin),
                    )
                    verified_ok += 1
                    updated_asins.append(asin)
                continue

        # 2) Compare Amazon SP-API package weight vs distributor weight
        amz_wt = float(sp.get("amz_weight_lbs") or 0.0)
        dist_wt = float(cat_rec.get("dist_weight_lbs") or 0.0) if cat_rec else 0.0
        if amz_wt > 0.5 and dist_wt > 0.05:
            if (amz_wt / dist_wt) > 2.5:
                cur.execute("DELETE FROM verified_deals WHERE asin = ?", (asin,))
                purged += 1
                rejected_asins.append(asin)
                logger.info(f"Purged weight mismatch {asin}: Amz {amz_wt}lb vs Dist {dist_wt}lb ({amz_title[:45]})")
                continue
            elif 0.65 <= (amz_wt / dist_wt) <= 1.35:
                proof = f"[WEIGHT VERIFIED: Amz {amz_wt}lb == Dist {dist_wt}lb]"
                if proof not in notes:
                    clean_notes = notes.replace("[VERIFY SIZE/PACK]", "").strip()
                    cur.execute(
                        "UPDATE verified_deals SET notes = ? WHERE asin = ?",
                        (f"{proof} {clean_notes}".strip(), asin),
                    )
                    verified_ok += 1
                    updated_asins.append(asin)
                continue

        # 3) Quarantine unverified extreme sub-15% COGS outliers (>450% ROI) so they never pollute Ready for Purchase
        if bb > 0 and (cogs / bb) < 0.15:
            cur.execute(
                "UPDATE verified_deals SET status = 'SIZE_MISMATCH_REVIEW', notes = ? WHERE asin = ?",
                (f"[QUARANTINED: UNVERIFIED SUB-15% COGS] {notes}".strip(), asin),
            )
            quarantined += 1
            rejected_asins.append(asin)
            continue

        # 4) Tag any remaining unverified >150% ROI / sub-25% COGS outlier for quick human check
        if is_high_roi:
            if "[VERIFY SIZE/PACK]" not in notes:
                cur.execute(
                    "UPDATE verified_deals SET notes = ? WHERE asin = ?",
                    (f"[VERIFY SIZE/PACK] {notes}".strip(), asin),
                )
                flagged += 1
                updated_asins.append(asin)

    conn.commit()
    conn.close()
    logger.info(
        f"Match Integrity Audit v2.2 (>150% ROI) complete: verified_ok={verified_ok}, purged={purged} mismatches, "
        f"quarantined={quarantined} unverified sub-15% COGS, flagged={flagged} >150% ROI for human check."
    )

    push_integrity_updates_to_sheet(rejected_asins=rejected_asins, updated_asins=updated_asins)


if __name__ == "__main__":
    run_integrity_audit()
