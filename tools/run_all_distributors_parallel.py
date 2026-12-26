#!/usr/bin/env python3
"""
tools/run_all_distributors_parallel.py (v3.7 — Singleton Lock + .env Load + /proc Guards + 10.5k Sheet Align)
---------------------------------------------------------------------------------------------------------------
Runs all distributor scrapers (including Wawak & WeinersLtd) in controlled parallel batches
(default 4 concurrent workers), logs each to `/tmp/<vendor>.log`, and prevents SQLite/webhook
stampedes by passing `--skip-pipeline` to workers and running ONE clean downstream pipeline
(`spapi_upc_matcher.py` -> `auto_cross_catalog_matcher_daemon.py` -> `push_full_backlog_to_sheet.py`)
once the batch finishes.

Upgrades in v3.7:
- Adds `load_dotenv(ROOT_DIR / ".env", override=False)` for cron/CLI runs.
- Adds `/tmp/run_all_distributors_parallel.lock` singleton lock.
- Adds `/proc` `is_script_running()` guards before each final-pipeline stage.
- Aligns `push_full_backlog_to_sheet.py` to `--batch-size 75 --max-modeled 10500`.
- Parks `scrape_contarmarket_deals.py` in `DEFAULT_SKIP` alongside `scrape_midland_metal.py`.
"""

import argparse
import fcntl
import glob
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import List, Set, Tuple

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

RUNNER_LOCK = Path("/tmp/run_all_distributors_parallel.lock")

DEFAULT_SKIP: Set[str] = {
    "scrape_template.py",
    "scrape_midland_metal.py",       # Parked pending approval
    "scrape_contarmarket_deals.py",  # Superseded by import_contarmarket_catalog.py
}

OPTIONAL_INGESTORS: List[str] = [
    "ingest_frontier_catalog.py",
    "ingest_affirma_catalog.py",
    "ingest_bci_catalog.py",
    "ingest_eedistribution_catalog.py",
]


def is_script_running(script_fragment: str) -> bool:
    """Checks /proc to avoid launching duplicate downstream pipeline scripts."""
    my_pid = str(os.getpid())
    for cmd_file in glob.glob("/proc/[0-9]*/cmdline"):
        try:
            pid = Path(cmd_file).parent.name
            if pid == my_pid:
                continue
            raw = Path(cmd_file).read_bytes().replace(b"\x00", b" ").decode("utf-8", "ignore").strip()
            if script_fragment in raw:
                return True
        except Exception:
            continue
    return False


def discover_jobs(extra_skip: Set[str], include_ingestors: bool = False) -> List[Tuple[str, Path]]:
    skip = DEFAULT_SKIP | extra_skip
    out: List[Tuple[str, Path]] = []

    for p_str in sorted(glob.glob(str(ROOT_DIR / "tools" / "scrape_*.py"))):
        p = Path(p_str)
        if p.name in skip or not p.is_file():
            continue
        out.append((p.stem, p))

    if include_ingestors:
        for fname in OPTIONAL_INGESTORS:
            p = ROOT_DIR / "tools" / fname
            if p.exists() and p.name not in skip:
                out.append((p.stem, p))

    return out


def run_final_pipeline() -> None:
    """Runs ONE serialized downstream pass after all parallel scrapers finish."""
    log_path = (
        Path("/app/data/reports/sheet_sync.log")
        if Path("/app/data/reports").exists()
        else Path("/tmp/sheet_sync.log")
    )
    cmds = [
        [sys.executable, "-u", str(ROOT_DIR / "tools" / "spapi_upc_matcher.py"), "--max-rows", "15000"],
        [sys.executable, "-u", str(ROOT_DIR / "tools" / "auto_cross_catalog_matcher_daemon.py"), "--run-once"],
        [sys.executable, "-u", str(ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"), "--batch-size", "75", "--max-modeled", "10500"],
    ]

    with open(log_path, "a", encoding="utf-8") as fp:
        for cmd in cmds:
            script_path = Path(cmd[2])
            if not script_path.exists():
                continue
            if is_script_running(script_path.name):
                print(f"[PIPELINE] Skipping {script_path.name} (already running)", flush=True)
                continue
            print(f"[PIPELINE] Running {script_path.name} -> {log_path}", flush=True)
            fp.write(f"\n=== [{time.strftime('%Y-%m-%d %H:%M:%S')}] START {script_path.name} ===\n")
            fp.flush()
            subprocess.run(cmd, stdout=fp, stderr=fp, check=False)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run all distributor scrapers in parallel batches (v3.7)")
    parser.add_argument("--concurrency", type=int, default=4, help="Max concurrent scraper processes")
    parser.add_argument("--timeout", type=int, default=2700, help="Per-scraper max runtime in seconds")
    parser.add_argument("--include-ingestors", action="store_true", help="Also run ingest_*.py catalog scripts")
    parser.add_argument("--skip", type=str, default="", help="Comma-separated extra script filenames to skip")
    parser.add_argument("--skip-final-pipeline", action="store_true", help="Skip the final SP-API/matcher/sheet pass")
    args = parser.parse_args()

    lock_fp = open(RUNNER_LOCK, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[INFO] Another run_all_distributors_parallel.py instance is already active; exiting.", flush=True)
        lock_fp.close()
        return

    try:
        extra_skip = {s.strip() for s in args.skip.split(",") if s.strip()}
        jobs = discover_jobs(extra_skip=extra_skip, include_ingestors=args.include_ingestors)
        print(
            f"[INFO] Discovered {len(jobs)} distributor jobs (concurrency={args.concurrency}, "
            f"include_ingestors={args.include_ingestors})...",
            flush=True,
        )

        queue = list(jobs)
        active: List[Tuple[str, subprocess.Popen, float, object]] = []
        completed = 0

        while queue or active:
            while queue and len(active) < max(1, args.concurrency):
                name, path = queue.pop(0)
                log_fp = open(f"/tmp/{name}.log", "w")
                cmd = [sys.executable, "-u", str(path), "--skip-pipeline"]
                proc = subprocess.Popen(cmd, stdout=log_fp, stderr=log_fp)
                active.append((name, proc, time.time(), log_fp))
                print(f"  [START] {name} (PID {proc.pid}) -> /tmp/{name}.log", flush=True)
                time.sleep(3)

            still_running = []
            for name, proc, started, log_fp in active:
                ret = proc.poll()
                elapsed = time.time() - started
                if ret is not None:
                    log_fp.close()
                    completed += 1
                    print(f"  [DONE]  {name} exited with code {ret} in {elapsed:.0f}s ({completed}/{len(jobs)})", flush=True)
                elif elapsed > args.timeout:
                    proc.terminate()
                    try:
                        proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                    log_fp.close()
                    completed += 1
                    print(f"  [TIME]  {name} terminated after {elapsed:.0f}s timeout ({completed}/{len(jobs)})", flush=True)
                else:
                    still_running.append((name, proc, started, log_fp))

            active = still_running
            if active:
                time.sleep(10)

        if not args.skip_final_pipeline:
            print("[DONE] All scrapers finished; running single serialized SP-API -> Matcher -> Sheet pipeline.", flush=True)
            run_final_pipeline()
        else:
            print("[DONE] All scrapers finished (--skip-final-pipeline set).", flush=True)
    finally:
        try:
            fcntl.flock(lock_fp, fcntl.LOCK_UN)
            lock_fp.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
