#!/usr/bin/env bash
set -e

mkdir -p /app/data/catalogs/wholesale_catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/indexed \
         /app/data/catalogs/manufacturer_catalogs/incoming \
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

# 2. Defensive guards for typing.Optional, unlocked_at schema safety, and permanent catalog parity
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

if [ -f /app/tools/fix_and_sync_all.py ]; then
  python3 -u /app/tools/fix_and_sync_all.py >> /app/data/reports/parity_guard.log 2>&1 || true
fi

# 3. Launch weekly catalog refresh & periodic parity guard (all other daemons supervised by master_orchestrator.py)
WEEKLY_PID=""
if [ -f /app/tools/weekly_catalog_refresh.py ]; then
  python3 -u /app/tools/weekly_catalog_refresh.py >> /app/data/reports/weekly_refresh.log 2>&1 &
  WEEKLY_PID=$!
fi

VERIFIED_SYNC_PID=""
(
  while true; do
    sleep 1800
    if [ -f /app/tools/fix_and_sync_all.py ]; then
      python3 -u /app/tools/fix_and_sync_all.py >> /app/data/reports/parity_guard.log 2>&1 || true
    fi
  done
) &
VERIFIED_SYNC_PID=$!

trap "kill $WEEKLY_PID $VERIFIED_SYNC_PID 2>/dev/null || true" EXIT INT TERM

# 4. Launch primary foreground orchestrator
exec python3 -u /app/master_orchestrator.py
