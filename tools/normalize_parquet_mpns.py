#!/usr/bin/env python3
"""
tools/normalize_parquet_mpns.py
-------------------------------
Cleans vendor-specific MPN formatting quirks and corrupt quote-only prices
in `data/catalogs/wholesale_catalogs/indexed/*_normalized.parquet` so
`auto_cross_catalog_matcher_daemon.py` can match cleanly against Amazon/Keepa.

Fixes applied:
1. JB Tools: strips `JB-XXX-` prefix from `mpn` -> `mpn_clean` / `clean_mpn`
   (e.g., `JB-CLO-JNC660` -> `JNC660`).
2. LollicupStore: strips trailing `(qty)` suffix from `mpn` -> `mpn_clean` / `clean_mpn`
   (e.g., `FP-SOS12K (1000)` -> `FPSOS12K`).
3. Motion Industries: drops corrupt quote-only rows where `unit_cost <= 0` or `>= 10000`
   (prevents MFR # numbers like `500488` from being parsed as prices).
"""

import logging
import os
import re
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env", override=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] NormalizeParquetMPNs: %(message)s",
)
logger = logging.getLogger("NormalizeParquetMPNs")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

INDEXED_DIR = DATA_DIR / "catalogs" / "wholesale_catalogs" / "indexed"


def _strip_jb_prefix(val: object) -> str:
    s = str(val or "").strip().upper()
    s = re.sub(r"^JB-[A-Z0-9]+-", "", s)
    return re.sub(r"[^A-Z0-9]", "", s)


def _strip_qty_suffix(val: object) -> str:
    s = re.sub(r"\(\s*\d+\s*\)", "", str(val or "")).strip().upper()
    return re.sub(r"[^A-Z0-9]", "", s)


def normalize_all_parquets() -> None:
    if not INDEXED_DIR.exists():
        logger.error("Indexed directory not found: %s", INDEXED_DIR)
        return

    # 1. JB TOOLS: strip "JB-XXX-" prefix
    for name in ("jb_tools_normalized.parquet", "jb_normalized.parquet"):
        p = INDEXED_DIR / name
        if not p.exists():
            continue
        df = pd.read_parquet(p)
        if "mpn" not in df.columns:
            continue
        df["mpn_clean"] = df["mpn"].apply(_strip_jb_prefix)
        if "clean_mpn" in df.columns:
            df["clean_mpn"] = df["mpn_clean"]
        df.to_parquet(p, index=False)
        logger.info("[FIXED] %s: stripped JB-XXX- prefix on %s rows (sample: %s)", name, f"{len(df):,}", df["mpn_clean"].head(3).tolist())

    # 2. LOLLICUPSTORE: strip "(1000)" suffix
    for name in ("lollicupstore_normalized.parquet", "lollicup_normalized.parquet"):
        p = INDEXED_DIR / name
        if not p.exists():
            continue
        df = pd.read_parquet(p)
        if "mpn" not in df.columns:
            continue
        df["mpn_clean"] = df["mpn"].apply(_strip_qty_suffix)
        if "clean_mpn" in df.columns:
            df["clean_mpn"] = df["mpn_clean"]
        df.to_parquet(p, index=False)
        logger.info("[FIXED] %s: stripped (qty) suffix on %s rows (sample: %s)", name, f"{len(df):,}", df["mpn_clean"].head(3).tolist())

    # 3. MOTION INDUSTRIES: drop corrupt rows where unit_cost <= 0 or >= 10000
    for name in ("motion_industries_normalized.parquet", "motion_normalized.parquet"):
        p = INDEXED_DIR / name
        if not p.exists():
            continue
        df = pd.read_parquet(p)
        if "unit_cost" not in df.columns:
            continue
        before = len(df)
        cost = pd.to_numeric(df["unit_cost"], errors="coerce").fillna(0)
        df = df[(cost > 0) & (cost < 10000)].copy()
        df.to_parquet(p, index=False)
        logger.info("[CLEANED] %s: %s -> %s rows after dropping quote-only MFR# prices", name, f"{before:,}", f"{len(df):,}")


if __name__ == "__main__":
    normalize_all_parquets()
