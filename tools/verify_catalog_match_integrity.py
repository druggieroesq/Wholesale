#!/usr/bin/env python3
"""
tools/verify_catalog_match_integrity.py (v1.1 — SP-API + Title/Token Fallback + Sub-15% COGS Quarantine)
---------------------------------------------------------------------------------------------------------
Automatically audits `verified_deals` in SQLite before Google Sheets sync using:
1. Normalized volume/weight/count parser (fl oz, oz, ml, gal, qt, lb, ct, pk) comparing
   Amazon title vs. indexed distributor catalog title (via UPC/MPN OR title-token fallback).
2. SP-API Catalog Items (`2022-04-01`, `includedData=summaries,dimensions`) to verify
   `packageQuantity` and packaged weight (0 Keepa tokens).
3. Sub-15% & Sub-20% COGS-to-Buy-Box ratio & >250% ROI anomaly checks:
   - Confirmed size/weight mismatches -> deleted (`SIZE_OR_PACK_MISMATCH`)
   - Unverified sub-15% COGS outliers (>450% ROI without catalog size confirmation) -> quarantined
     (`status = 'SIZE_MISMATCH_REVIEW'`) so legacy size mismatches never sit at the top of Buy Lists
   - Unconfirmed >250% ROI / sub-20% COGS outliers -> tagged `[VERIFY SIZE/PACK]`
"""

import logging
import os
import re
import sqlite3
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

LWA_CLIENT_ID = (os.getenv("LWA_CLIENT_ID") or os.getenv("SP_API_CLIENT_ID") or "").strip()
LWA_CLIENT_SECRET = (os.getenv("LWA_CLIENT_SECRET") or os.getenv("SP_API_CLIENT_SECRET") or "").strip()
LWA_REFRESH_TOKEN = (os.getenv("LWA_REFRESH_TOKEN") or os.getenv("SP_API_REFRESH_TOKEN") or "").strip()

SIZE_RE = re.compile(
    r"\b(\d+(?:\.\d+)?)\s*(fl\.?\s*oz|fluid\s*ounces?|ounces?|oz|gallons?|gal|quarts?|qt|pints?|pt|ml|milliliters?|liters?|l|pounds?|lbs?|lb|grams?|g|ct|count|tubes?|sticks?|pads?)\b",
    re.IGNORECASE,
)
PACK_RE = re.compile(
    r"(?:pack\s*of|pk\s*of|box\s*of|case\s*of)\s*:?\s*(\d+)|\b(\d+)[-\s]?(?:pack|pk|ct|count|pcs|tubes|per\s*pack)\b",
    re.IGNORECASE,
)
STOPWORDS = {"FOR", "WITH", "AND", "THE", "PACK", "COUNT", "EACH", "DOG", "CAT", "PETS", "PET", "SIZE", "NEW"}


def normalize_measurement(text: str) -> Optional[Tuple[str, float]]:
    """Convert volume/weight/count expressions into canonical base units (fl_oz, oz_wt, count)."""
    if not text:
        return None
    m = SIZE_RE.search(text)
    if not m:
        return None
    val = float(m.group(1))
    unit = re.sub(r"[\s.]", "", m.group(2).lower())

    if unit in ("floz", "fluidounce", "fluidounces", "ml", "milliliter", "milliliters", "l", "liter", "liters", "gal", "gallon", "gallons", "qt", "quart", "quarts", "pt", "pint", "pints"):
        if unit in ("gal", "gallon", "gallons"):
            return ("vol_fl_oz", round(val * 128.0, 3))
        if unit in ("qt", "quart", "quarts"):
            return ("vol_fl_oz", round(val * 32.0, 3))
        if unit in ("pt", "pint", "pints"):
            return ("vol_fl_oz", round(val * 16.0, 3))
        if unit in ("l", "liter", "liters"):
            return ("vol_fl_oz", round(val * 33.814, 3))
        if unit in ("ml", "milliliter", "milliliters"):
            return ("vol_fl_oz", round(val * 0.033814, 3))
        return ("vol_fl_oz", round(val, 3))

    if unit in ("oz", "ounce", "ounces", "lb", "lbs", "pound", "pounds", "g", "gram", "grams"):
        if unit in ("lb", "lbs", "pound", "pounds"):
            return ("wt_oz", round(val * 16.0, 3))
        if unit in ("g", "gram", "grams"):
            return ("wt_oz", round(val * 0.035274, 3))
        return ("wt_oz", round(val, 3))

    return ("count", round(val, 3))


def extract_pack_qty(text: str) -> int:
    if not text:
        return 1
    m = PACK_RE.search(text)
    if m:
        v = int(m.group(1) or m.group(2) or 1)
        if 2 <= v <= 100:
            return v
    return 1


def title_signature(text: str) -> Tuple[str, ...]:
    tokens = [
        t for t in re.findall(r"[A-Z0-9]{4,}", str(text or "").upper())
        if t not in STOPWORDS and not t.isdigit()
    ]
    return tuple(tokens[:3])


def load_catalog_lookup() -> Tuple[Dict[str, Dict[str, Any]], Dict[Tuple[str, ...], List[Dict[str, Any]]]]:
    """Map UPC/GTIN14, MPN, and title-prefix signature -> distributor title, unit_cost, weight_lbs."""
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

                rec = {
                    "dist_title": dist_title,
                    "unit_cost": unit_cost,
                    "dist_weight_lbs": dist_wt,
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
    """Fallback lookup for legacy DB rows missing UPC/MPN by matching title prefix + unit cost."""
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
    """Fetch packageQuantity and package weight from SP-API Catalog Items 2022-04-01."""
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
                    "includedData": "summaries,dimensions",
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
                wt_lbs = 0.0
                for dim_grp in (item.get("dimensions") or []):
                    pkg = dim_grp.get("package") or {}
                    wt_obj = pkg.get("weight") or {}
                    val = float(wt_obj.get("value") or 0.0)
                    unit = str(wt_obj.get("unit") or "").lower()
                    if val > 0:
                        wt_lbs = val * 2.20462 if "kilo" in unit else (val / 16.0 if "ounce" in unit else val)
                        break
                out[asin] = {"package_qty": max(1, pkg_qty), "amz_weight_lbs": round(wt_lbs, 2)}
            time.sleep(0.55)
        except Exception:
            time.sleep(1.0)
    return out


def run_integrity_audit() -> None:
    if not DB_PATH.exists():
        logger.warning("Database not found; skipping integrity audit.")
        return

    cat_lookup, sig_lookup = load_catalog_lookup()
    conn = sqlite3.connect(str(DB_PATH), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    cur = conn.cursor()

    rows = cur.execute("""
        SELECT asin, title, vendor, buy_box_price, wholesale_cost, net_profit, roi_percent, notes,
               COALESCE(upc, '') AS upc, COALESCE(mpn, '') AS mpn
        FROM verified_deals
        WHERE UPPER(COALESCE(status, 'ACTIVE')) IN ('ACTIVE', 'QUALIFIED', 'READY_TO_BUY')
    """).fetchall()

    suspect_asins = [
        r["asin"] for r in rows
        if float(r["roi_percent"] or 0) > 250.0
        or (float(r["buy_box_price"] or 0) > 0 and (float(r["wholesale_cost"] or 0) / float(r["buy_box_price"])) < 0.20)
    ]

    token = get_spapi_token()
    spapi_specs = fetch_spapi_specs(suspect_asins, token) if suspect_asins else {}

    purged = 0
    quarantined = 0
    flagged = 0

    for r in rows:
        asin = r["asin"]
        amz_title = str(r["title"] or "")
        bb = float(r["buy_box_price"] or 0.0)
        cogs = float(r["wholesale_cost"] or 0.0)
        roi = float(r["roi_percent"] or 0.0)
        notes = str(r["notes"] or "")
        upc_digits = re.sub(r"\D", "", str(r["upc"] or ""))
        mpn_clean = re.sub(r"[^A-Z0-9]", "", str(r["mpn"] or "").upper())

        cat_rec = (
            (cat_lookup.get(f"UPC:{upc_digits.zfill(14)}") if len(upc_digits) >= 8 else None)
            or (cat_lookup.get(f"MPN:{mpn_clean}") if len(mpn_clean) >= 4 else None)
            or find_fuzzy_catalog_rec(amz_title, cogs, sig_lookup)
        )

        # 1) Compare normalized size/volume/count between Amazon title and distributor title
        amz_meas = normalize_measurement(amz_title)
        dist_meas = normalize_measurement(cat_rec["dist_title"]) if cat_rec else None
        if amz_meas and dist_meas and amz_meas[0] == dist_meas[0]:
            ratio = amz_meas[1] / max(0.001, dist_meas[1])
            if ratio > 1.20 or ratio < 0.80:
                cur.execute("DELETE FROM verified_deals WHERE asin = ?", (asin,))
                purged += 1
                logger.info(f"Purged size mismatch {asin}: Amz={amz_meas[1]} vs Dist={dist_meas[1]} ({amz_title[:45]})")
                continue

        # 2) Compare Amazon SP-API package weight vs distributor weight
        sp = spapi_specs.get(asin, {})
        amz_wt = float(sp.get("amz_weight_lbs") or 0.0)
        dist_wt = float(cat_rec.get("dist_weight_lbs") or 0.0) if cat_rec else 0.0
        if amz_wt > 0.5 and dist_wt > 0.05 and (amz_wt / dist_wt) > 2.5:
            cur.execute("DELETE FROM verified_deals WHERE asin = ?", (asin,))
            purged += 1
            logger.info(f"Purged weight mismatch {asin}: Amz {amz_wt}lb vs Dist {dist_wt}lb ({amz_title[:45]})")
            continue

        # 2b) Hard quarantine for extreme sub-15% COGS ratio (>450% ROI) where catalog size/weight wasn't verified
        if bb > 0 and (cogs / bb) < 0.15 and not cat_rec:
            cur.execute(
                "UPDATE verified_deals SET status = 'SIZE_MISMATCH_REVIEW', notes = ? WHERE asin = ?",
                (f"[QUARANTINED: SUB-15% COGS SIZE CHECK] {notes}".strip(), asin),
            )
            quarantined += 1
            continue

        # 3) Flag any unverified >250% ROI or sub-20% COGS ratio outlier so you verify size/pack before ordering
        if roi > 250.0 or (bb > 0 and (cogs / bb) < 0.20):
            if "[VERIFY SIZE/PACK]" not in notes:
                new_notes = f"[VERIFY SIZE/PACK] {notes}".strip()
                cur.execute(
                    "UPDATE verified_deals SET notes = ?, status = 'ACTIVE' WHERE asin = ?",
                    (new_notes, asin),
                )
                flagged += 1

    conn.commit()
    conn.close()
    logger.info(
        f"Match Integrity Audit complete: purged {purged} confirmed size/weight mismatches, "
        f"quarantined {quarantined} sub-15% COGS outliers, flagged {flagged} >250% ROI outliers."
    )


if __name__ == "__main__":
    run_integrity_audit()
