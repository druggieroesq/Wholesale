#!/usr/bin/env python3
"""
tools/ungating_and_coverage_bot.py
----------------------------------
Opportunity-Driven Zero-Loss Ungating & 20-30 Distributor Coverage Bot (v1.0)
- NEVER ungates just for the sake of ungating: anchors strictly to highest-ROI locked
  profit pools in `verified_deals` / `candidate_cache` OR explicit `--asins` / `--brands`
  targets you pass in ("these are the 10 items I want to ungate—find me the solution").
- STRICT ZERO-LOSS GUARD: Only recommends unlock SKUs with landed FBA `net_profit >= $0.00`
  (break-even or +$0.50 to +$1.00+ net after referral fee, FBA fee, inbound freight & prep).
- MANDATORY OUR-SHARE VELOCITY >= 15 UNITS/MONTH:
  `our_share = monthly_velocity / (competitive_fba + 1) >= 15.0` (e.g., >= 45/mo if 2 FBA sellers exist).
- Prioritizes South Florida local will-call pickup branches (Fastenal Margate/Miramar/Miami,
  Midland Metal, Contarmarket Doral, Ferguson Coral Springs) + BCI commercial orders,
  sorted by lowest total invoice outlay (`unit_cost * required_invoice_units`).
- Audits `Distributor List` Google Sheet (2027 FL DR-13 & MTC out-of-state cert status)
  and generates a prioritized 25-30 Distributor Application Battle Plan for unmapped brands.
"""

import os
import re
import sys
import csv
import json
import time
import sqlite3
import logging
import argparse
from pathlib import Path
from typing import Dict, List, Optional, Tuple
import requests
import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

from config import get_logistics_profile

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] UngatingBot: %(message)s"
)
logger = logging.getLogger("UngatingBot")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
WHOLESALE_INDEXED = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"
REPORTS_DIR = DATA_DIR / "reports"
REPORTS_DIR.mkdir(parents=True, exist_ok=True)

DISTRIBUTOR_SHEET_ID = os.getenv(
    "DISTRIBUTOR_LIST_SHEET_ID",
    "1mFDA849b_PGKbkTJ_EZgLa869FV90yiSerr0JVI84qo"
).strip()

SOUTH_FL_WILL_CALL_BRANCHES = {
    "FASTENAL": "Fastenal Will-Call (Margate / Miramar / Miami, FL — Bring FL DR-13)",
    "MIDLAND": "Midland Metal Will-Call (Miami / Broward Local Hub — FL DR-13)",
    "CONTARMARKET": "Contarmarket Will-Call (Doral, FL — Commercial Invoice + FL DR-13)",
    "FERGUSON": "Ferguson Plumbing Will-Call (Coral Springs / Pompano Beach, FL — FL DR-13)",
    "IMPERIAL": "Imperial Dade Will-Call (Miami, FL — FL DR-13)",
    "GRAINGER": "Grainger Will-Call (Pompano / Ft Lauderdale — RESTOCK ONLY, Never Ungate)",
}

TARGET_DISTRIBUTOR_DIRECTORY = [
    {"name": "Fastenal (Commercial Account)", "sector": "MRO / Fasteners / Tools / Safety", "invoice_safe": "YES (10-unit)", "local_fl": "YES (Margate/Miramar/Miami)", "url": "https://www.fastenal.com"},
    {"name": "Imperial Dade", "sector": "Janitorial / Foodservice / Packaging", "invoice_safe": "YES (10-unit)", "local_fl": "YES (Miami, FL)", "url": "https://www.imperialdade.com"},
    {"name": "HD Supply Facilities Maintenance", "sector": "MRO / Plumbing / Electrical / HVAC", "invoice_safe": "YES (10-unit)", "local_fl": "YES (South FL)", "url": "https://hdsupplysolutions.com"},
    {"name": "McMaster-Carr", "sector": "Industrial / Hardware / Fasteners / Raw Materials", "invoice_safe": "YES (10-unit)", "local_fl": "1-Day Ground FL", "url": "https://www.mcmaster.com"},
    {"name": "Global Industrial", "sector": "Material Handling / Safety / Janitorial / MRO", "invoice_safe": "YES (10-unit)", "local_fl": "Regional Warehouse", "url": "https://www.globalindustrial.com"},
    {"name": "Uline (Commercial Net-30)", "sector": "Packaging / Shipping / Warehouse / Safety", "invoice_safe": "YES (10-unit)", "local_fl": "YES (South FL Hub)", "url": "https://www.uline.com"},
    {"name": "RS Americas (Allied Electronics)", "sector": "Electrical / Automation / Test & Measurement", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://us.rs-online.com"},
    {"name": "DigiKey / Mouser Electronics", "sector": "Electronic Components / Connectors / Sensors", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.digikey.com"},
    {"name": "Newark (Avnet)", "sector": "Industrial Controls / Tools / Electrical", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.newark.com"},
    {"name": "Winsupply (South FL Local)", "sector": "Plumbing / HVAC / Electrical / Industrial", "invoice_safe": "YES (10-unit)", "local_fl": "YES (Pompano/Miami)", "url": "https://www.winsupplyinc.com"},
    {"name": "Johnstone Supply", "sector": "HVAC / Refrigeration / Controls / Tools", "invoice_safe": "YES (10-unit)", "local_fl": "YES (Ft Lauderdale/Miami)", "url": "https://www.johnstonesupply.com"},
    {"name": "CED (Consolidated Electrical Distributors)", "sector": "Electrical / Lutron / Square D / Klein", "invoice_safe": "YES (10-unit)", "local_fl": "YES (Broward/Dade)", "url": "https://www.cedcareers.com"},
    {"name": "Graybar Electric", "sector": "Electrical / Datacom / Industrial Safety", "invoice_safe": "YES (10-unit)", "local_fl": "YES (Ft Lauderdale/Miami)", "url": "https://www.graybar.com"},
    {"name": "Rexel USA", "sector": "Electrical / Industrial Automation", "invoice_safe": "YES (10-unit)", "local_fl": "YES (South FL)", "url": "https://www.rexelusa.com"},
    {"name": "Wesco / Anixter", "sector": "Electrical / Safety / MRO / Fasteners", "invoice_safe": "YES (10-unit)", "local_fl": "YES (South FL)", "url": "https://www.wesco.com"},
    {"name": "White Cap (Construction Supply)", "sector": "Concrete / Tools / Fasteners / Safety", "invoice_safe": "YES (10-unit)", "local_fl": "YES (Pompano/Miami)", "url": "https://www.whitecap.com"},
    {"name": "Orgill (Hardware & Home Improvement)", "sector": "Hardware / Lawn & Garden / Paint / Tools", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.orgill.com"},
    {"name": "Do it Best Corp", "sector": "Hardware / Tools / Plumbing / Electrical", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.doitbest.com"},
    {"name": "Blish-Mize", "sector": "Hardware / Tools / Fasteners / Housewares", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.blishmize.com"},
    {"name": "Essendant (Office & JanSan)", "sector": "Office Supplies / Breakroom / Janitorial", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.essendant.com"},
    {"name": "S.P. Richards", "sector": "Office Products / Facility Supplies", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.sprichards.com"},
    {"name": "UNFI (United Natural Foods)", "sector": "Natural Grocery / Supplements / Personal Care", "invoice_safe": "YES (100-unit)", "local_fl": "National", "url": "https://www.unfi.com"},
    {"name": "KeHE Distributors", "sector": "Specialty Food / Natural / Health & Beauty", "invoice_safe": "YES (100-unit)", "local_fl": "YES (FL DC)", "url": "https://www.kehe.com"},
    {"name": "Beauty Systems Group / SalonCentric Pro", "sector": "Professional Salon / Haircare / Beauty", "invoice_safe": "YES (100-200u)", "local_fl": "YES (South FL Stores)", "url": "https://www.saloncentric.com"},
    {"name": "Phillips Pet Food & Supplies", "sector": "Pet Supplies / Grooming / Hardgoods", "invoice_safe": "YES (10-200u)", "local_fl": "YES (FL DC)", "url": "https://www.phillipspet.com"},
    {"name": "Animal Supply Company", "sector": "Pet Supplies / Vet / Grooming", "invoice_safe": "YES (10-200u)", "local_fl": "National", "url": "https://www.animalsupply.com"},
    {"name": "Meyer Distributing", "sector": "Automotive / RV / Marine / Outdoor / Tools", "invoice_safe": "YES (10-unit)", "local_fl": "YES (FL Hub)", "url": "https://www.meyerdistributing.com"},
    {"name": "Turn 14 Distribution", "sector": "Automotive Performance / Tools / Maintenance", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.turn14.com"},
    {"name": "Kroll International", "sector": "Tactical / Law Enforcement / Optics / Knives", "invoice_safe": "YES (10-unit)", "local_fl": "National", "url": "https://www.krollcorp.com"},
    {"name": "Kinray / McKesson Medical-Surgical", "sector": "OTC / First Aid / Home Health / Medical", "invoice_safe": "YES (100-unit)", "local_fl": "National", "url": "https://mms.mckesson.com"},
]


def clean_brand(b: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9&+\s-]", " ", str(b or "").upper())).strip()


def infer_required_invoice_units(brand: str, title: str = "", category: str = "") -> Tuple[int, str]:
    """
    Determines Amazon's typical invoice quantity threshold by category:
    - 10 units: MRO, Industrial, Tools, Hardware, Electrical, Plumbing, Office, Automotive
    - 100 units: General Consumables, Grocery, Toys, Standard Electronics
    - 200-400 units: Baby, Beauty/Topicals, Pet Food, Supplements/OTC
    """
    blob = f"{brand} {title} {category}".lower()
    if any(k in blob for k in (
        "baby", "infant", "diaper", "formula", "supplement", "vitamin", "probiotic",
        "pet food", "dog food", "cat food", "kibble", "serum", "retinol", "sunscreen",
        "spf", "cosmetic", "skincare", "shampoo", "conditioner"
    )):
        return 200, "200-400 Units (Topicals / Baby / Pet Food / Supplements)"
    if any(k in blob for k in (
        "grocery", "snack", "coffee", "tea", "spice", "seasoning", "toy", "funko",
        "action figure", "battery", "batteries", "soap", "detergent", "cleaner"
    )):
        return 100, "100 Units (General Consumables / Toys / Electronics)"
    return 10, "10 Units (MRO / Hardware / Tools / Office / Hardgoods)"


def get_will_call_info(vendor: str) -> Tuple[bool, str]:
    v_up = str(vendor or "").upper()
    for key, label in SOUTH_FL_WILL_CALL_BRANCHES.items():
        if key in v_up:
            is_valid_ungate = ("GRAINGER" not in v_up and "ZORO" not in v_up)
            return is_valid_ungate, label
    return False, f"Commercial Ship ({vendor})"


def fetch_distributor_2027_compliance() -> Dict[str, dict]:
    """
    Fetches `Distributor List` Google Sheet CSV to check 2027 FL DR-13 & MTC status
    for every distributor before recommending orders or will-call pickups.
    """
    compliance: Dict[str, dict] = {}
    if not DISTRIBUTOR_SHEET_ID:
        return compliance

    csv_url = f"https://docs.google.com/spreadsheets/d/{DISTRIBUTOR_SHEET_ID}/export?format=csv&gid=0"
    try:
        resp = requests.get(csv_url, timeout=15)
        if resp.status_code != 200 or "html" in resp.headers.get("Content-Type", "").lower():
            logger.debug("Distributor List sheet not publicly CSV-readable; skipping live compliance fetch.")
            return compliance

        lines = resp.text.splitlines()
        reader = csv.DictReader(lines)
        for row in reader:
            dist_name = ""
            for k, val in row.items():
                if k and any(w in k.lower() for w in ("distributor", "vendor", "supplier", "company")):
                    dist_name = str(val or "").strip()
                    if dist_name:
                        break
            if not dist_name:
                continue

            dr13_2027 = str(row.get("2027 Tax Exempt Confirmed") or "NO").strip().upper()
            sent_2027 = str(row.get("2027 DR-13 Sent Date") or "").strip()
            mtc_cert = str(row.get("MTC Out-of-State Cert On File") or "NO").strip().upper()
            sub_email = str(row.get("Tax Exemption Submission Email") or "").strip()

            compliance[dist_name.upper()] = {
                "name": dist_name,
                "dr13_2027": dr13_2027,
                "sent_2027": sent_2027,
                "mtc_cert": mtc_cert,
                "submission_email": sub_email,
            }
        logger.info(f"Loaded 2027 tax compliance status for {len(compliance)} distributors from Google Sheet.")
    except Exception as e:
        logger.debug(f"Compliance fetch notice: {e}")

    return compliance


def lookup_compliance_badge(vendor: str, compliance_map: Dict[str, dict]) -> str:
    if not compliance_map:
        return "VERIFY 2027 FL DR-13 ON FILE"
    v_up = str(vendor or "").upper()
    for k, info in compliance_map.items():
        if k in v_up or v_up in k:
            if info["dr13_2027"] == "YES":
                return "2027 FL DR-13 CONFIRMED"
            elif info["dr13_2027"] == "PENDING":
                return f"2027 DR-13 PENDING ({info['sent_2027'] or 'Sent'})"
            else:
                email_hint = f" -> Send to {info['submission_email']}" if info["submission_email"] else ""
                return f"ACTION REQ: Send 2027 FL DR-13{email_hint}"
    return "ACTION REQ: Send 2027 FL DR-13"


def load_catalog_skus_by_brand() -> Dict[str, List[dict]]:
    """
    Loads all normalized catalog SKUs from `wholesale_catalogs/indexed/` grouped by clean brand.
    """
    by_brand: Dict[str, List[dict]] = {}
    files_by_stem: Dict[str, Path] = {}
    for f in sorted(WHOLESALE_INDEXED.glob("*_normalized.*")):
        if f.suffix.lower() in (".parquet", ".csv"):
            if f.stem not in files_by_stem or f.suffix.lower() == ".parquet":
                files_by_stem[f.stem] = f

    for stem, fpath in sorted(files_by_stem.items()):
        try:
            df = pd.read_parquet(fpath) if fpath.suffix.lower() == ".parquet" else pd.read_csv(fpath, dtype=str, on_bad_lines="skip")
        except Exception:
            continue
        if df is None or df.empty:
            continue

        for _, r in df.iterrows():
            try:
                cost = float(r.get("unit_cost") or 0.0)
            except Exception:
                cost = 0.0
            if cost <= 0.05:
                continue

            vendor = str(r.get("vendor") or stem.replace("_normalized", "")).strip().upper()
            # Never use Grainger or Zoro invoices for brand ungating
            if "GRAINGER" in vendor or "ZORO" in vendor:
                continue

            brand_raw = str(r.get("brand") or "").strip()
            b_clean = clean_brand(brand_raw)
            if not b_clean or len(b_clean) < 2:
                continue

            try:
                pack_qty = max(1, int(float(r.get("pack_qty") or 1)))
            except Exception:
                pack_qty = 1

            by_brand.setdefault(b_clean, []).append({
                "vendor": vendor,
                "brand": brand_raw,
                "mpn": str(r.get("mpn") or "").strip(),
                "mpn_clean": str(r.get("mpn_clean") or "").strip(),
                "gtin14": str(r.get("upc_gtin14") or "").strip(),
                "title": str(r.get("title") or "").strip(),
                "unit_cost": round(cost, 2),
                "pack_qty": pack_qty,
                "in_stock": str(r.get("in_stock") or "YES").strip().upper(),
                "direct_url": str(r.get("direct_url") or "").strip(),
            })

    return by_brand


def load_candidate_lookup(conn: sqlite3.Connection) -> Tuple[Dict[str, dict], Dict[str, dict], Dict[str, List[dict]]]:
    """
    Indexes candidate_cache by GTIN-14, clean MPN, and clean brand so every distributor SKU
    can be evaluated against real Amazon Buy Box, fees, FBA seller count, and velocity.
    """
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(candidate_cache)")
    cols = {r["name"] for r in cur.fetchall()}
    if not cols:
        return {}, {}, {}

    upc_col = "upc" if "upc" in cols else ("ean" if "ean" in cols else "''")
    mpn_col = "mpn" if "mpn" in cols else ("part_number" if "part_number" in cols else "''")
    pack_col = "amazon_pack_qty" if "amazon_pack_qty" in cols else ("pack_count" if "pack_count" in cols else "1")
    bb_col = "COALESCE(NULLIF(avg90_bb, 0), current_bb, 0)" if "avg90_bb" in cols else "COALESCE(current_bb, 0)"
    vel_col = "COALESCE(monthly_sold, 0)" if "monthly_sold" in cols else "0"
    d90_col = "COALESCE(drops_90, 0)" if "drops_90" in cols else "0"
    fba_col = "competitive_fba" if "competitive_fba" in cols else "NULL"
    sel_col = "COALESCE(num_sellers, 2)" if "num_sellers" in cols else "2"
    ref_col = "COALESCE(referral_pct, 0.15)" if "referral_pct" in cols else "0.15"
    fee_col = "COALESCE(fba_fee, 0)" if "fba_fee" in cols else "0"
    wt_col = "COALESCE(weight_lbs, 1.0)" if "weight_lbs" in cols else "1.0"
    gate_col = "COALESCE(gating_status, 'NO')" if "gating_status" in cols else "'NO'"
    cat_col = "COALESCE(category, '')" if "category" in cols else "''"

    cur.execute(f"""
        SELECT
            asin, title, brand,
            {upc_col} AS raw_upc,
            {mpn_col} AS raw_mpn,
            {pack_col} AS amz_pack,
            {bb_col} AS buy_box,
            {vel_col} AS monthly_sold,
            {d90_col} AS drops_90,
            {fba_col} AS comp_fba,
            {sel_col} AS num_sellers,
            {ref_col} AS referral_pct,
            {fee_col} AS fba_fee,
            {wt_col} AS weight_lbs,
            {gate_col} AS gating_status,
            {cat_col} AS category
        FROM candidate_cache
        WHERE {bb_col} >= 10.0
    """)

    by_gtin: Dict[str, dict] = {}
    by_mpn: Dict[str, dict] = {}
    by_brand: Dict[str, List[dict]] = {}

    for r in cur.fetchall():
        asin = str(r["asin"] or "").strip().upper()
        if len(asin) != 10:
            continue
        bb = float(r["buy_box"] or 0.0)
        ms = int(r["monthly_sold"] or 0)
        d90 = int(r["drops_90"] or 0)
        vel = ms if ms > 0 else (max(1, round((d90 / 3.0) * 1.15)) if d90 > 0 else 0)
        total_sel = max(1, int(r["num_sellers"] or 2))
        comp_fba = max(0, int(r["comp_fba"])) if r["comp_fba"] is not None else (max(1, min(4, total_sel - 1)) if total_sel > 1 else 0)
        our_share = round(vel / (comp_fba + 1), 2)

        ref_pct = float(r["referral_pct"] or 0.15)
        if ref_pct > 1.0:
            ref_pct /= 100.0
        fba_fee = float(r["fba_fee"] or 0.0) or max(3.50, bb * 0.18)

        rec = {
            "asin": asin,
            "title": str(r["title"] or "").strip(),
            "brand": str(r["brand"] or "").strip(),
            "brand_clean": clean_brand(r["brand"]),
            "amz_pack": max(1, int(float(r["amz_pack"] or 1))),
            "buy_box": bb,
            "monthly_velocity": vel,
            "comp_fba": comp_fba,
            "our_share": our_share,
            "referral_pct": ref_pct,
            "fba_fee": fba_fee,
            "weight_lbs": float(r["weight_lbs"] or 1.0),
            "gating_status": str(r["gating_status"] or "NO").strip().upper(),
            "category": str(r["category"] or "").strip(),
        }

        digits = re.sub(r"\D", "", str(r["raw_upc"] or ""))
        if 8 <= len(digits) <= 14:
            by_gtin[digits.zfill(14)] = rec

        mpn_c = re.sub(r"[^A-Z0-9]", "", str(r["raw_mpn"] or "").upper())
        if len(mpn_c) >= 4:
            by_mpn[mpn_c] = rec

        if rec["brand_clean"]:
            by_brand.setdefault(rec["brand_clean"], []).append(rec)

    return by_gtin, by_mpn, by_brand


def solve_target_brand_ungate(
    target_brand: str,
    target_asins: List[str],
    locked_pool_monthly: float,
    brand_catalog_skus: List[dict],
    by_gtin: Dict[str, dict],
    by_mpn: Dict[str, dict],
    compliance_map: Dict[str, dict],
) -> Optional[dict]:
    """
    Finds the single best zero-loss, >=15/mo our-share velocity unlock SKU for a high-ROI target brand.
    """
    valid_unlocks = []

    for sku in brand_catalog_skus:
        if sku.get("in_stock") == "NO":
            continue

        amz = None
        if sku.get("gtin14") and sku["gtin14"] in by_gtin:
            amz = by_gtin[sku["gtin14"]]
        elif sku.get("mpn_clean") and sku["mpn_clean"] in by_mpn:
            cand = by_mpn[sku["mpn_clean"]]
            if cand["brand_clean"] == clean_brand(target_brand):
                amz = cand

        if not amz:
            continue

        # MANDATORY RULE 1: Our-Share Velocity >= 15.0 units/month
        if amz["our_share"] < 15.0:
            continue

        amz_pack = amz["amz_pack"]
        cat_pack = sku["pack_qty"]
        raw_cost = sku["unit_cost"]
        if amz_pack > cat_pack and (amz_pack % cat_pack == 0):
            landed_cogs = round(raw_cost * (amz_pack // cat_pack), 2)
        elif cat_pack > amz_pack and (cat_pack % amz_pack == 0):
            landed_cogs = round(raw_cost / (cat_pack // amz_pack), 2)
        else:
            landed_cogs = round(raw_cost * amz_pack, 2) if (amz_pack > 1 and cat_pack == 1) else round(raw_cost, 2)

        logistics = get_logistics_profile(sku["vendor"])
        prep_and_freight = round(logistics["prep_base"] + (amz["weight_lbs"] * logistics["freight_per_lb"]) + 0.25, 2)
        bb = amz["buy_box"]
        net_profit = round(bb - (bb * amz["referral_pct"]) - amz["fba_fee"] - prep_and_freight - landed_cogs, 2)

        # MANDATORY RULE 2: Zero-Loss Guard (Net Profit >= $0.00)
        if net_profit < 0.00:
            continue

        req_units, tier_label = infer_required_invoice_units(target_brand, amz["title"], amz["category"])
        total_outlay = round(raw_cost * req_units, 2)
        batch_net_profit = round(net_profit * (req_units / max(1, amz_pack)), 2)
        is_will_call, pickup_label = get_will_call_info(sku["vendor"])
        tax_badge = lookup_compliance_badge(sku["vendor"], compliance_map)

        valid_unlocks.append({
            "target_brand": target_brand,
            "target_asins": ", ".join(target_asins[:5]),
            "locked_monthly_pool": round(locked_pool_monthly, 2),
            "unlock_asin": amz["asin"],
            "unlock_title": amz["title"],
            "distributor": sku["vendor"],
            "distributor_sku": sku["mpn"] or sku["gtin14"],
            "unit_wholesale_cost": raw_cost,
            "required_invoice_units": req_units,
            "gating_tier": tier_label,
            "total_cash_outlay": total_outlay,
            "amazon_buy_box": bb,
            "net_profit_per_unit": net_profit,
            "batch_net_profit": batch_net_profit,
            "monthly_listing_velocity": amz["monthly_velocity"],
            "competitive_fba_sellers": amz["comp_fba"],
            "our_share_velocity": amz["our_share"],
            "local_will_call": "YES" if is_will_call else "NO",
            "pickup_or_routing": pickup_label,
            "tax_2027_status": tax_badge,
            "direct_url": sku["direct_url"],
        })

    if not valid_unlocks:
        return None

    valid_unlocks.sort(
        key=lambda x: (
            1 if x["local_will_call"] == "YES" else 0,
            -x["total_cash_outlay"],
            x["net_profit_per_unit"],
        ),
        reverse=True,
    )
    return valid_unlocks[0]


def generate_coverage_gap_report(conn: sqlite3.Connection, catalog_by_brand: Dict[str, List[dict]]) -> List[dict]:
    """
    Identifies high-profit unmapped brands in candidate_cache & verified_deals and pairs them
    with the prioritized 25-30 Distributor Expansion List.
    """
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(candidate_cache)")
    if not cur.fetchall():
        return TARGET_DISTRIBUTOR_DIRECTORY

    cur.execute("""
        SELECT
            UPPER(TRIM(brand)) AS b_name,
            COUNT(*) AS lead_count,
            SUM(COALESCE(monthly_sold, 0) * (COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) * 0.25)) AS est_pool
        FROM candidate_cache
        WHERE brand IS NOT NULL AND TRIM(brand) != ''
          AND COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 15.0
          AND COALESCE(monthly_sold, 0) >= 15
        GROUP BY UPPER(TRIM(brand))
        ORDER BY est_pool DESC
        LIMIT 250
    """)
    unmapped_brands = []
    for r in cur.fetchall():
        bc = clean_brand(r["b_name"])
        if bc and bc not in catalog_by_brand:
            unmapped_brands.append((bc, int(r["lead_count"]), float(r["est_pool"] or 0)))

    logger.info(f"Coverage Gap Audit: {len(unmapped_brands)} high-velocity brands still unmapped to current distributor catalogs.")
    return TARGET_DISTRIBUTOR_DIRECTORY


def run_ungating_and_coverage_bot(
    target_brands_arg: str = "",
    target_asins_arg: str = "",
    top_n: int = 30,
) -> None:
    print("=" * 78)
    print("OPPORTUNITY-DRIVEN ZERO-LOSS UNGATING & DISTRIBUTOR COVERAGE BOT (v1.0)")
    print("Rules: Target High-ROI Leads Only | Net >= $0.00 | Our-Share Vel >= 15/mo")
    print("=" * 78)

    if not os.path.exists(DB_PATH):
        logger.error(f"Database not found at {DB_PATH}")
        return

    compliance_map = fetch_distributor_2027_compliance()
    catalog_by_brand = load_catalog_skus_by_brand()
    if not catalog_by_brand:
        logger.warning("No normalized distributor catalogs found in wholesale_catalogs/indexed/ yet.")

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    by_gtin, by_mpn, _ = load_candidate_lookup(conn)

    explicit_brands = {clean_brand(b) for b in target_brands_arg.split(",") if clean_brand(b)}
    explicit_asins = {a.strip().upper() for a in target_asins_arg.split(",") if len(a.strip()) == 10}

    cur = conn.cursor()
    cur.execute("PRAGMA table_info(verified_deals)")
    vd_cols = {r["name"] for r in cur.fetchall()}

    brand_targets: Dict[str, dict] = {}

    if vd_cols:
        status_filter = "WHERE COALESCE(status, 'ACTIVE') NOT IN ('REJECTED', 'BLOCKED_IP_BRAND')" if "status" in vd_cols else ""
        cur.execute(f"""
            SELECT asin, brand, title, wholesale_cost, buy_box_price, net_profit, monthly_velocity
            FROM verified_deals
            {status_filter}
        """)
        for r in cur.fetchall():
            asin = str(r["asin"] or "").strip().upper()
            b_raw = str(r["brand"] or "").strip()
            bc = clean_brand(b_raw)
            if not bc:
                continue
            if explicit_brands or explicit_asins:
                if bc not in explicit_brands and asin not in explicit_asins:
                    continue

            net = float(r["net_profit"] or 0.0)
            vel = int(r["monthly_velocity"] or 0)
            pool = max(0.0, net * vel)
            entry = brand_targets.setdefault(bc, {"brand": b_raw, "asins": [], "pool": 0.0})
            if asin not in entry["asins"]:
                entry["asins"].append(asin)
            entry["pool"] += pool

    cur.execute("PRAGMA table_info(candidate_cache)")
    if cur.fetchall():
        cur.execute("""
            SELECT asin, brand, title,
                   COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) AS bb,
                   COALESCE(monthly_sold, 0) AS vel,
                   COALESCE(gating_status, 'NO') AS gate
            FROM candidate_cache
            WHERE COALESCE(NULLIF(avg90_bb, 0), current_bb, 0) >= 15.0
              AND COALESCE(monthly_sold, 0) >= 15
        """)
        for r in cur.fetchall():
            asin = str(r["asin"] or "").strip().upper()
            b_raw = str(r["brand"] or "").strip()
            bc = clean_brand(b_raw)
            gate = str(r["gating_status"] or "NO").strip().upper()
            if not bc:
                continue
            if gate in ("UNGATED", "APPROVED", "YES") and not (explicit_brands or explicit_asins):
                continue
            if explicit_brands or explicit_asins:
                if bc not in explicit_brands and asin not in explicit_asins:
                    continue

            est_net = float(r["bb"] or 0.0) * 0.25
            pool = est_net * int(r["vel"] or 0)
            entry = brand_targets.setdefault(bc, {"brand": b_raw, "asins": [], "pool": 0.0})
            if asin not in entry["asins"]:
                entry["asins"].append(asin)
            entry["pool"] += pool

    ranked_targets = sorted(brand_targets.items(), key=lambda kv: kv[1]["pool"], reverse=True)
    if not (explicit_brands or explicit_asins):
        ranked_targets = ranked_targets[:top_n]

    battle_plan: List[dict] = []
    for bc, info in ranked_targets:
        cat_skus = catalog_by_brand.get(bc, [])
        if not cat_skus:
            continue
        solution = solve_target_brand_ungate(
            target_brand=info["brand"],
            target_asins=info["asins"],
            locked_pool_monthly=info["pool"],
            brand_catalog_skus=cat_skus,
            by_gtin=by_gtin,
            by_mpn=by_mpn,
            compliance_map=compliance_map,
        )
        if solution:
            battle_plan.append(solution)

    battle_plan.sort(
        key=lambda x: (1 if x["local_will_call"] == "YES" else 0, x["locked_monthly_pool"], -x["total_cash_outlay"]),
        reverse=True,
    )

    plan_csv = REPORTS_DIR / "zero_loss_ungating_battle_plan.csv"
    if battle_plan:
        pd.DataFrame(battle_plan).to_csv(plan_csv, index=False)
        print(f"\nFound {len(battle_plan)} Zero-Loss Ungating Solutions -> Saved to {plan_csv}\n")
        for idx, item in enumerate(battle_plan[:20], 1):
            print(
                f"{idx:2d}. TARGET BRAND: {item['target_brand']} (Locked Pool: ${item['locked_monthly_pool']:,.0f}/mo | Target ASINs: {item['target_asins']})\n"
                f"    -> UNLOCK SKU: {item['unlock_asin']} @ {item['distributor']} (SKU {item['distributor_sku']})\n"
                f"    -> BUY {item['required_invoice_units']} units @ ${item['unit_wholesale_cost']:.2f}/ea = ${item['total_cash_outlay']:.2f} Outlay | "
                f"FBA Net: +${item['net_profit_per_unit']:.2f}/u (+${item['batch_net_profit']:.2f} batch) | "
                f"Our-Share Vel: {item['our_share_velocity']}/mo ({item['monthly_listing_velocity']}/mo across {item['competitive_fba_sellers']} FBA)\n"
                f"    -> LOGISTICS: {item['pickup_or_routing']} | TAX: {item['tax_2027_status']}\n"
            )
    else:
        print("\nNo zero-loss unlock SKUs matched the requested targets in current indexed catalogs.")

    dist_plan = generate_coverage_gap_report(conn, catalog_by_brand)
    dist_csv = REPORTS_DIR / "distributor_expansion_30_targets.csv"
    pd.DataFrame(dist_plan).to_csv(dist_csv, index=False)
    print(f"25-30 Distributor Application Battle Plan exported -> {dist_csv}")

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Opportunity-Driven Zero-Loss Ungating & Distributor Coverage Bot")
    parser.add_argument("--brands", type=str, default="", help="Comma-separated target brands to unlock")
    parser.add_argument("--asins", type=str, default="", help="Comma-separated target ASINs to unlock")
    parser.add_argument("--top", type=int, default=30, help="Top N highest-ROI locked brands to solve automatically")
    args = parser.parse_args()
    run_ungating_and_coverage_bot(
        target_brands_arg=args.brands,
        target_asins_arg=args.asins,
        top_n=args.top,
    )
