#!/usr/bin/env python3
"""
tools/sync_distributor_catalogs.py
----------------------------------
Unified Drive + Wholesale + Manufacturer Catalog Sync & Normalizer Bot (v11.0)
- Combines Google Drive 'Manufacturer_Catalogs' syncing and local incoming catalog
  discovery into a single unified daemon/runner.
- Recursively scans manufacturer_catalogs/incoming, wholesale_catalogs/incoming,
  and catalogs/incoming (including brand/distributor subfolders).
- Tracks file signatures (size + mtime) so newly added or updated spreadsheets
  (.xlsx, .xls, .csv, .tsv) are immediately normalized via tools/catalog_normalizer.py
  into data/catalogs/wholesale_catalogs/indexed/.
- Automatically triggers auto_cross_catalog_matcher_daemon.py --run-once whenever
  new catalogs are indexed.
"""

import os
import sys
import json
import time
import logging
import subprocess
from pathlib import Path
from typing import List, Tuple, Set

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] UnifiedCatalogBot: %(message)s"
)
logger = logging.getLogger("UnifiedCatalogBot")

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

CATALOG_DIR = DATA_DIR / "catalogs"
WHOLESALE_INCOMING = CATALOG_DIR / "wholesale_catalogs" / "incoming"
WHOLESALE_INDEXED = CATALOG_DIR / "wholesale_catalogs" / "indexed"
MFR_INCOMING = CATALOG_DIR / "manufacturer_catalogs" / "incoming"
MFR_INDEXED = CATALOG_DIR / "manufacturer_catalogs" / "indexed"
ROOT_INCOMING = CATALOG_DIR / "incoming"
STATE_FILE = DATA_DIR / "unified_catalog_sync_state.json"

for folder in [WHOLESALE_INCOMING, WHOLESALE_INDEXED, MFR_INCOMING, MFR_INDEXED, ROOT_INCOMING]:
    folder.mkdir(parents=True, exist_ok=True)

FOLDER_ID = os.getenv("GDRIVE_MANUFACTURER_FOLDER_ID", "1qHvpfI3WpkwdiPcGAXjogVCJqRzK59Qc").strip()
DRIVE_FOLDER_URL = f"https://drive.google.com/drive/folders/{FOLDER_ID}"
SUPPORTED_EXTS = {".xlsx", ".xls", ".csv", ".tsv"}


def _load_sync_state() -> dict:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def _save_sync_state(state: dict) -> None:
    try:
        STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")
    except Exception as e:
        logger.warning(f"Could not save unified catalog sync state: {e}")


def sync_google_drive() -> None:
    """Pulls new or updated spreadsheets from Google Drive into MFR_INCOMING."""
    logger.info("Checking Google Drive 'Manufacturer_Catalogs' folder for new or updated price lists...")
    try:
        import gdown
    except ImportError:
        logger.warning("gdown module not installed; skipping remote Drive pull and scanning local folders.")
        return

    try:
        downloaded = gdown.download_folder(
            url=DRIVE_FOLDER_URL,
            output=str(MFR_INCOMING),
            quiet=True,
            use_cookies=False,
            remaining_ok=True,
        )
        if downloaded:
            logger.info(f"Drive sync check complete: {len(downloaded)} files verified/downloaded.")
        else:
            logger.info("Drive folder checked. No new remote downloads reported.")
    except Exception as e:
        logger.warning(f"Drive remote download notice (continuing with local scan): {e}")


def _infer_vendor_override(file_path: Path, base_dir: Path) -> str:
    """Infers vendor/brand name from subfolder name (incoming/<Vendor>/file.xlsx) or filename stem."""
    try:
        rel = file_path.relative_to(base_dir)
        if len(rel.parts) > 1:
            folder_name = rel.parts[0].strip()
            if folder_name and folder_name.lower() not in ("incoming", "misc", "other", "new"):
                return folder_name.upper()
    except Exception:
        pass

    stem = file_path.stem
    for suffix in (
        "_Catalog", "_catalog", "_PriceList", "_pricelist",
        "_Price_List", "_Inventory", "_inventory", "_Feed", "_feed"
    ):
        stem = stem.replace(suffix, "")
    return stem.split("_")[0].strip().upper()


def locate_all_catalogs() -> List[Tuple[Path, str, str]]:
    """Recursively discovers all raw catalog spreadsheets across Manufacturer and Wholesale folders."""
    tasks: List[Tuple[Path, str, str]] = []
    seen_paths: Set[str] = set()

    scan_roots = [
        (MFR_INCOMING, "MANUFACTURER"),
        (WHOLESALE_INCOMING, "WHOLESALE"),
        (ROOT_INCOMING, "WHOLESALE"),
        (CATALOG_DIR / "wholesale_catalogs", "WHOLESALE"),
    ]

    for base_dir, tier in scan_roots:
        if not base_dir.exists():
            continue
        for f in sorted(base_dir.rglob("*")):
            if not f.is_file():
                continue
            if f.name.startswith(".") or f.name.startswith("~"):
                continue
            if f.suffix.lower() not in SUPPORTED_EXTS:
                continue
            if "indexed" in f.parts or "processed" in f.parts or "normalized" in f.name.lower():
                continue

            resolved_str = str(f.resolve())
            if resolved_str in seen_paths:
                continue
            seen_paths.add(resolved_str)

            vendor_override = _infer_vendor_override(f, base_dir)
            tasks.append((f, tier, vendor_override))

    tasks.sort(key=lambda t: t[0].name.lower())
    return tasks


def trigger_cross_catalog_match() -> None:
    matcher_script = ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"
    if not matcher_script.exists():
        return
    try:
        logger.info("Triggering immediate cross-catalog match pass for newly indexed catalogs...")
        subprocess.Popen([sys.executable, "-u", str(matcher_script), "--run-once"])
    except Exception as e:
        logger.warning(f"Could not trigger cross-catalog matcher: {e}")


def run_unified_catalog_sync(force_reprocess: bool = False) -> int:
    """Executes one complete Drive pull + recursive multi-tier normalization sweep."""
    sync_google_drive()

    try:
        from tools.catalog_normalizer import normalize_catalog
    except Exception as e:
        logger.error(f"Could not import catalog_normalizer: {e}")
        return 0

    catalogs = locate_all_catalogs()
    if not catalogs:
        logger.info("No catalog spreadsheets found in incoming directories.")
        return 0

    state = _load_sync_state()
    newly_indexed = 0

    for cat_file, tier, vendor_override in catalogs:
        stat = cat_file.stat()
        sig = f"{stat.st_size}:{int(stat.st_mtime)}"
        key = str(cat_file.resolve())
        expected_parquet = WHOLESALE_INDEXED / f"{vendor_override.lower()}_normalized.parquet"
        expected_csv = WHOLESALE_INDEXED / f"{vendor_override.lower()}_normalized.csv"

        if not force_reprocess and state.get(key) == sig and (expected_parquet.exists() or expected_csv.exists()):
            continue

        logger.info(f"[{tier}] Normalizing {cat_file.name} (Vendor={vendor_override}) -> {WHOLESALE_INDEXED.name}")
        try:
            out_path = normalize_catalog(cat_file, WHOLESALE_INDEXED, vendor_override=vendor_override)
            if out_path and out_path.exists():
                state[key] = sig
                _save_sync_state(state)
                newly_indexed += 1
                logger.info(f"Indexed [{tier}] {cat_file.name} -> {out_path.name}")
            else:
                logger.warning(f"Normalization produced no output for {cat_file.name}")
        except Exception as e:
            logger.error(f"Failed to normalize {cat_file.name}: {e}")

    if newly_indexed > 0:
        logger.info(f"Unified sync complete: {newly_indexed} catalog(s) newly indexed into {WHOLESALE_INDEXED}.")
        trigger_cross_catalog_match()
    else:
        logger.info(f"Unified sync complete: all {len(catalogs)} catalog(s) already up to date.")

    return newly_indexed


def run_daemon(interval_seconds: int = 120) -> None:
    logger.info(f"Unified Catalog Sync & Normalizer Bot ACTIVE (interval: {interval_seconds}s)...")
    while True:
        try:
            run_unified_catalog_sync(force_reprocess=False)
            time.sleep(interval_seconds)
        except KeyboardInterrupt:
            break
        except Exception as e:
            logger.error(f"Unified daemon loop error: {e}")
            time.sleep(30)


if __name__ == "__main__":
    force = "--force" in sys.argv
    if "--daemon" in sys.argv:
        run_daemon(interval_seconds=120)
    else:
        run_unified_catalog_sync(force_reprocess=force)
