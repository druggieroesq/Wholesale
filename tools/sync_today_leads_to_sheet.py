#!/usr/bin/env python3
"""Routed daily/scout sheet sync — forwards all appends to Code.gs webhook via push_full_backlog_to_sheet.py."""
import subprocess
import sys
from pathlib import Path

def run_pipeline_sync(*args, **kwargs):
    script = Path("/app/tools/push_full_backlog_to_sheet.py")
    if script.exists():
        subprocess.Popen([sys.executable, "-u", str(script), "--batch-size", "250", "--max-leads", "50000"])
    return {"status": "forwarded", "target": "push_full_backlog_to_sheet.py"}

def main():
    run_pipeline_sync()

if __name__ == "__main__":
    main()
