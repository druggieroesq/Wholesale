#!/usr/bin/env python3
"""
tools/run_all_distributors_parallel.py
---------------------------------------------------------------------------
Runs all distributor scrapers in controlled parallel batches (default 4
concurrent workers) instead of blocking sequentially for 12+ hours, logs
each distributor to `/tmp/scrape_<vendor>.log`, and triggers an incremental
Google Sheet sync as each batch finishes.
"""

import argparse
import glob
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import List, Tuple

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


def discover_scrapers() -> List[Tuple[str, Path]]:
    skip = {"scrape_template.py", "scrape_contarmarket_deals.py"}
    out: List[Tuple[str, Path]] = []
    for p_str in sorted(glob.glob(str(ROOT_DIR / "tools" / "scrape_*.py"))):
        p = Path(p_str)
        if p.name in skip or not p.is_file():
            continue
        out.append((p.stem, p))
    return out


def trigger_sheet_sync() -> None:
    push_script = ROOT_DIR / "tools" / "push_full_backlog_to_sheet.py"
    if not push_script.exists():
        return
    log_path = Path("/app/data/reports/sheet_sync.log") if Path("/app/data/reports").exists() else Path("/tmp/sheet_sync.log")
    with open(log_path, "a") as fp:
        subprocess.Popen(
            [sys.executable, "-u", str(push_script), "--batch-size", "60", "--max-modeled", "30000"],
            stdout=fp,
            stderr=fp,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run all distributor scrapers in parallel batches")
    parser.add_argument("--concurrency", type=int, default=4, help="Max concurrent scraper processes")
    parser.add_argument("--timeout", type=int, default=2700, help="Per-scraper max runtime in seconds")
    args = parser.parse_args()

    scrapers = discover_scrapers()
    print(f"[INFO] Discovered {len(scrapers)} distributor scrapers; running with concurrency={args.concurrency}...", flush=True)

    queue = list(scrapers)
    active: List[Tuple[str, subprocess.Popen, float, object]] = []
    completed = 0

    while queue or active:
        while queue and len(active) < max(1, args.concurrency):
            name, path = queue.pop(0)
            log_fp = open(f"/tmp/{name}.log", "w")
            proc = subprocess.Popen(
                [sys.executable, "-u", str(path)],
                stdout=log_fp,
                stderr=log_fp,
            )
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
                print(f"  [DONE]  {name} exited with code {ret} in {elapsed:.0f}s ({completed}/{len(scrapers)})", flush=True)
                trigger_sheet_sync()
            elif elapsed > args.timeout:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                log_fp.close()
                completed += 1
                print(f"  [TIME]  {name} terminated after {elapsed:.0f}s timeout ({completed}/{len(scrapers)})", flush=True)
                trigger_sheet_sync()
            else:
                still_running.append((name, proc, started, log_fp))

        active = still_running
        if active:
            time.sleep(10)

    print("[DONE] All distributor scrapers finished; triggering final sheet sync.", flush=True)
    trigger_sheet_sync()


if __name__ == "__main__":
    main()
