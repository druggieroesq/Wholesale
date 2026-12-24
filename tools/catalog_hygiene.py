#!/usr/bin/env python3
"""
tools/catalog_hygiene.py
------------------------
Universal, config-driven catalog sanitizer imported by
`auto_cross_catalog_matcher_daemon.py` (and any future scraper).

Guarantees that every current and future distributor Parquet catalog
is normalized cleanly BEFORE matching:
1. Strips trailing pack/case annotations like `(1000)`, `[12 pk]`, `- case of 24`
2. Strips known distributor SKU prefixes (e.g., `JB-CLO-JNC660` -> `JNC660`)
3. Drops corrupt/quote-only prices (<= $0.05, >= $10,000, or exact MFR# collision)
4. Standardizes `mpn_clean` / `clean_mpn` and valid 12-14 digit `upc`
"""

import re
from typing import Tuple

import pandas as pd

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


def normalize_upc(val: object) -> str:
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 11:
        digits = "0" + digits
    elif len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    return digits if len(digits) in (12, 13, 14) and len(set(digits)) > 1 else ""


def clean_mpn(raw_mpn: object, vendor: str = "") -> str:
    """Universal MPN cleaner for current and future distributors."""
    s = str(raw_mpn or "").strip().upper()
    if not s:
        return ""

    # 1. Strip vendor-specific internal prefix (e.g., JB-CLO-JNC660 -> JNC660)
    v_up = str(vendor or "").strip().upper()
    for v_key, pat in VENDOR_MPN_PREFIXES.items():
        if v_key in v_up:
            s = re.sub(pat, "", s)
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
    stats = {"rows_in": len(df), "dropped_bad_cost": 0, "mpns_cleaned": 0}
    if df.empty:
        return df, stats

    out = df.copy()
    v_col = out["vendor"].fillna(default_vendor) if "vendor" in out.columns else pd.Series(default_vendor, index=out.index)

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
            bad_cost_mask |= (mpn_num.notna() & (mpn_num > 100) & ((cost - mpn_num).abs() < 0.01))

        stats["dropped_bad_cost"] = int(bad_cost_mask.sum())
        out = out.loc[~bad_cost_mask].copy()
        v_col = v_col.loc[out.index]

    # 2. Universal MPN cleaning
    if "mpn" in out.columns:
        cleaned = [clean_mpn(m, v) for m, v in zip(out["mpn"], v_col)]
        out["mpn_clean"] = cleaned
        if "clean_mpn" in out.columns:
            out["clean_mpn"] = cleaned
        stats["mpns_cleaned"] = len(cleaned)

    # 3. Universal UPC normalization (only if column exists)
    for upc_col in ("upc", "upc_gtin14", "gtin14"):
        if upc_col in out.columns:
            out[upc_col] = out[upc_col].apply(normalize_upc)

    stats["rows_out"] = len(out)
    return out, stats
