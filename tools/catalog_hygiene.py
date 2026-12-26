#!/usr/bin/env python3
"""
tools/catalog_hygiene.py (v2.0 — Excluded Vendors + Safe Prefix Regex + GTIN-14 Padding + Title Hygiene)
---------------------------------------------------------------------------------------------------------
Universal, config-driven catalog sanitizer imported by
`auto_cross_catalog_matcher_daemon.py` (and any future scraper).

Guarantees that every current and future distributor Parquet catalog
is normalized cleanly BEFORE matching:
1. Drops permanently excluded vendors (`ZORO`, `MIDLAND`).
2. Strips trailing pack/case annotations like `(1000)`, `[12 pk]`, `- case of 24`.
3. Strips known distributor SKU prefixes (e.g., `JB-CLO-JNC660` -> `JNC660`) using
   word-boundary/exact vendor matching and length guards.
4. Drops corrupt/quote-only prices (<= $0.05, >= $10,000, or exact MFR# collision).
5. Standardizes `mpn_clean` / `clean_mpn`, unescapes HTML + strips shipping warnings from
   `title`, normalizes 12-14 digit `upc`, and zero-pads `upc_gtin14` / `gtin14` to 14 digits.
"""

import html
import re
from typing import Tuple

import pandas as pd

EXCLUDED_VENDORS: Tuple[str, ...] = ("ZORO", "MIDLAND")

# Add any new vendor-specific SKU prefix regexes here once — applies everywhere.
VENDOR_MPN_PREFIXES = {
    "JB TOOLS": r"^JB-[A-Z0-9]+-",
    "JB": r"^JB-[A-Z0-9]+-",
    "MSC DIRECT": r"^MSC[-_]",
    "GRAINGER": r"^GR[-_]",
}

# Bounds to reject corrupt / placeholder / MFR#-parsed-as-price values
MIN_VALID_COST = 0.05
MAX_VALID_COST = 9999.99


def clean_title(raw_val: object) -> str:
    """Ingest hygiene: unescape HTML entities and strip glued shipping warnings."""
    if raw_val is None or (isinstance(raw_val, float) and pd.isna(raw_val)):
        return ""
    t = html.unescape(str(raw_val))
    t = re.sub(r"May melt during shipment.*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"Ships? (?:in|from) (?:cool|cold|refrigerated).*$", "", t, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", t).strip()


def normalize_upc(val: object) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    elif len(digits) == 14 and digits.startswith("00"):
        digits = digits[2:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def normalize_gtin14(val: object) -> str:
    upc = normalize_upc(val)
    return upc.zfill(14) if upc else ""


def clean_mpn(raw_mpn: object, vendor: str = "") -> str:
    """Universal MPN cleaner for current and future distributors."""
    s = str(raw_mpn or "").strip().upper()
    if not s:
        return ""

    # 1. Strip vendor-specific internal prefix (e.g., JB-CLO-JNC660 -> JNC660)
    v_up = str(vendor or "").strip().upper()
    for v_key, pat in VENDOR_MPN_PREFIXES.items():
        if v_up == v_key or re.search(rf"\b{re.escape(v_key)}\b", v_up):
            stripped = re.sub(pat, "", s)
            if len(stripped) >= 3:
                s = stripped
            break

    # 2. Strip trailing pack/case annotations: "(1000)", "[12 ct]", "pack of 6"
    s = re.sub(r"\(\s*\d+\s*(?:pk|ct|pcs|ea|cs)?\s*\)", "", s, flags=re.I)
    s = re.sub(r"\[\s*\d+\s*(?:pk|ct|pcs|ea|cs)?\s*\]", "", s, flags=re.I)
    s = re.sub(r"\b(?:pack|case|box|set)\s+of\s+\d+\b", "", s, flags=re.I)

    # 3. Keep alphanumeric only for exact matching
    return re.sub(r"[^A-Z0-9]", "", s)


def sanitize_catalog_df(df: pd.DataFrame, default_vendor: str = "") -> Tuple[pd.DataFrame, dict]:
    """
    Cleans any normalized Parquet DataFrame in-place-safe copy before indexing.
    Returns (cleaned_df, stats_dict).
    """
    stats = {
        "rows_in": len(df),
        "dropped_excluded_vendor": 0,
        "dropped_bad_cost": 0,
        "mpns_cleaned": 0,
    }
    if df.empty:
        return df, stats

    out = df.copy()
    v_col = (
        out["vendor"].fillna(default_vendor).astype(str)
        if "vendor" in out.columns
        else pd.Series(str(default_vendor), index=out.index, dtype=str)
    )

    # 0. Drop permanently excluded vendors (ZORO, MIDLAND)
    v_up_series = v_col.str.upper()
    excl_mask = v_up_series.apply(lambda v: any(ex in v for ex in EXCLUDED_VENDORS))
    if excl_mask.any():
        stats["dropped_excluded_vendor"] = int(excl_mask.sum())
        out = out.loc[~excl_mask].copy()
        v_col = v_col.loc[out.index]
        if out.empty:
            stats["rows_out"] = 0
            return out, stats

    # 1. Drop corrupt / quote-only prices (including MFR# accidentally scraped as unit_cost)
    if "unit_cost" in out.columns:
        cost = pd.to_numeric(out["unit_cost"], errors="coerce").fillna(0.0)
        bad_cost_mask = (cost < MIN_VALID_COST) | (cost > MAX_VALID_COST)

        # Catch exact numeric MFR# == unit_cost collisions (e.g., Motion Industries MFR# 500488 -> $500,488)
        if "mpn" in out.columns:
            mpn_num = pd.to_numeric(
                out["mpn"].astype(str).str.replace(r"\D", "", regex=True),
                errors="coerce",
            )
            bad_cost_mask |= mpn_num.notna() & (mpn_num > 100) & ((cost - mpn_num).abs() < 0.01)

        stats["dropped_bad_cost"] = int(bad_cost_mask.sum())
        out = out.loc[~bad_cost_mask].copy()
        v_col = v_col.loc[out.index]

    # 2. Title hygiene
    if "title" in out.columns:
        out["title"] = out["title"].apply(clean_title)

    # 3. Universal MPN cleaning
    if "mpn" in out.columns:
        cleaned = [clean_mpn(m, v) for m, v in zip(out["mpn"], v_col)]
        out["mpn_clean"] = cleaned
        if "clean_mpn" in out.columns:
            out["clean_mpn"] = cleaned
        stats["mpns_cleaned"] = len(cleaned)

    # 4. Universal UPC / GTIN-14 normalization
    if "upc" in out.columns:
        out["upc"] = out["upc"].apply(normalize_upc)
    for gtin_col in ("upc_gtin14", "gtin14"):
        if gtin_col in out.columns:
            out[gtin_col] = out[gtin_col].apply(normalize_gtin14)

    stats["rows_out"] = len(out)
    return out, stats
