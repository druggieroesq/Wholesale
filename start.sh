#!/usr/bin/env bash
set -e

mkdir -p /app/data/catalogs/wholesale_catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/indexed \
         /app/data/reports

# 1. Permanently merge repo + volume IP blocklists (954+ brands) and sync legacy ip_blacklist.json
python3 - << 'EOF'
import json
from pathlib import Path

repo_f = Path("/app/data/ip_blocklist.json")
alt_repo_f = Path("data/ip_blocklist.json")
vol_f = Path("/app/data/ip_blocklist.json")
legacy_f = Path("/app/data/ip_blacklist.json")

brands = set()
for p in (repo_f, alt_repo_f, vol_f, legacy_f):
    if p.exists():
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(data, list):
                brands.update(str(b).upper().strip() for b in data if b)
        except Exception:
            pass

if brands:
    merged = sorted(brands)
    vol_f.write_text(json.dumps(merged, indent=2), encoding="utf-8")
    legacy_f.write_text(json.dumps(merged, indent=2), encoding="utf-8")
    print(f"[Boot] IP blocklist synchronized: {len(merged)} brands", flush=True)
EOF

# 2. Sync all incoming wholesale CSV catalogs into indexed/
cp -f /app/data/catalogs/wholesale_catalogs/incoming/*.csv /app/data/catalogs/wholesale_catalogs/indexed/ 2>/dev/null || true

# 3. Defensive guards for typing.Optional, unlocked_at schema safety, and permanent catalog parity
grep -q "Optional" /app/tools/auto_cross_catalog_matcher_daemon.py 2>/dev/null || \
  sed -i '1i from typing import Optional' /app/tools/auto_cross_catalog_matcher_daemon.py

if [ -f /app/tools/sp_api_restrictions_daemon.py ]; then
  python3 - << 'EOF'
from pathlib import Path
p = Path("/app/tools/sp_api_restrictions_daemon.py")
txt = p.read_text()
old = 'prev["unlocked_at"] if prev else 0'
new = '(prev["unlocked_at"] if (prev and "unlocked_at" in prev.keys() and prev["unlocked_at"]) else 0)'
if old in txt:
    p.write_text(txt.replace(old, new))
EOF
fi

if [ -f /app/tools/install_permanent_parity_guards.py ]; then
  python3 -u /app/tools/install_permanent_parity_guards.py >> /app/data/reports/parity_guard.log 2>&1 || true
fi

if [ -f /app/tools/refresh_clean_sheet_bci.py ]; then
  python3 -u /app/tools/refresh_clean_sheet_bci.py >> /app/data/reports/sheet_sync.log 2>&1 || true
fi

# 4. Launch background daemons cleanly with trap cleanup on container shutdown
python3 -u /app/tools/auto_cross_catalog_matcher_daemon.py --interval 1800 > /app/data/reports/cross_catalog_daemon.log 2>&1 &
MATCHER_PID=$!

RESTRICTIONS_PID=""
if [ -f /app/tools/sp_api_restrictions_daemon.py ]; then
  python3 -u /app/tools/sp_api_restrictions_daemon.py --loop --max-brands 100 > /app/data/reports/sp_api_restrictions.log 2>&1 &
  RESTRICTIONS_PID=$!
fi

VERIFIED_SYNC_PID=""
(
  while true; do
    sleep 1800
    if [ -f /app/tools/refresh_clean_sheet_bci.py ]; then
      python3 -u /app/tools/refresh_clean_sheet_bci.py >> /app/data/reports/sheet_sync.log 2>&1 || true
    elif [ -f /app/tools/sync_verified_hits_to_sheets.py ]; then
      python3 -u /app/tools/sync_verified_hits_to_sheets.py >> /app/data/reports/sheet_sync.log 2>&1 || true
    fi
  done
) &
VERIFIED_SYNC_PID=$!

SHEET_PID=""
if [ -f /app/tools/push_full_backlog_to_sheet.py ]; then
  (while true; do sleep 7200; python3 -u /app/tools/push_full_backlog_to_sheet.py >> /app/data/reports/sheet_sync.log 2>&1 || true; done) &
  SHEET_PID=$!
fi

trap "kill $MATCHER_PID $RESTRICTIONS_PID $VERIFIED_SYNC_PID $SHEET_PID 2>/dev/null || true" EXIT INT TERM

# 5. Launch primary foreground orchestrator
exec python3 -u /app/master_orchestrator.py
