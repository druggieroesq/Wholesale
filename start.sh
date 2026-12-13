#!/usr/bin/env bash
set -e

mkdir -p /app/data/catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/incoming \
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

# 2. Launch Universal Priority Catalog & Scraper Watcher in background
GATE_PID=""
if [ -f /app/tools/catalog_priority_gate.py ]; then
  python3 -u /app/tools/catalog_priority_gate.py --watch >> /app/data/reports/priority_gate.log 2>&1 &
  GATE_PID=$!
fi

# 3. Launch weekly catalog refresh in background (all other daemons supervised by master_orchestrator.py)
WEEKLY_PID=""
if [ -f /app/tools/weekly_catalog_refresh.py ]; then
  python3 -u /app/tools/weekly_catalog_refresh.py >> /app/data/reports/weekly_refresh.log 2>&1 &
  WEEKLY_PID=$!
fi

trap "kill $GATE_PID $WEEKLY_PID 2>/dev/null || true" EXIT INT TERM

# 4. Launch primary foreground orchestrator
exec python3 -u /app/master_orchestrator.py
