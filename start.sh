#!/usr/bin/env bash
set -e

mkdir -p /app/data/catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/indexed \
         /app/data/catalogs/manufacturer_catalogs/incoming \
         /app/data/reports

# 1. Permanently merge repo + volume IP blocklists (supports both list & dict schemas)
#    and seed distributor-specific restricted brands in SQLite on boot.
python3 - << 'EOF'
import json
import os
import sqlite3
from pathlib import Path

repo_f = Path("/app/data/ip_blocklist.json")
alt_repo_f = Path("data/ip_blocklist.json")
vol_f = Path("/app/data/ip_blocklist.json")
legacy_f = Path("/app/data/ip_blacklist.json")

brands = set()
for p in (repo_f, alt_repo_f, vol_f, legacy_f):
    if not p.exists():
        continue
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(data, list):
            for b in data:
                if isinstance(b, str) and b.strip():
                    brands.add(b.upper().strip())
                elif isinstance(b, dict) and b.get("brand"):
                    brands.add(str(b["brand"]).upper().strip())
        elif isinstance(data, dict):
            for key in ("permanent_blocks", "brands"):
                vals = data.get(key, [])
                if isinstance(vals, list):
                    for b in vals:
                        if isinstance(b, str) and b.strip():
                            brands.add(b.upper().strip())
                        elif isinstance(b, dict) and b.get("brand"):
                            brands.add(str(b["brand"]).upper().strip())
    except Exception as e:
        print(f"[Boot] Warning: could not parse {p}: {e}", flush=True)

if brands:
    merged = sorted(brands)
    vol_f.write_text(json.dumps(merged, indent=2), encoding="utf-8")
    legacy_f.write_text(json.dumps(merged, indent=2), encoding="utf-8")
    print(f"[Boot] IP blocklist synchronized (list + dict safe): {len(merged)} brands", flush=True)

# 1b. Ensure distributor_restricted_brands table exists and enforce BCI restrictions
db = os.getenv("DB_PATH") or os.getenv("MRO_DB_PATH") or "/app/data/hunter_engine.db"
if Path(db).exists():
    try:
        conn = sqlite3.connect(db, timeout=30)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS distributor_restricted_brands (
                vendor TEXT NOT NULL,
                brand TEXT NOT NULL,
                reason TEXT,
                added_at TEXT DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (vendor, brand)
            )
        """)
        bci_restricted = [
            ("BCI", "ZYMOX", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
            ("BCI", "AQUEON", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
            ("BCI", "FOXFARM", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
            ("BCI", "FOX FARM", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
            ("BCI", "EARTHBATH", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
            ("BCI", "WEE-WEE", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
            ("BCI", "WEE WEE", "RESTRICTED VENDOR (PO feedback 2026-12-17)"),
            ("BCI", "FOUR PAWS", "RESTRICTED VENDOR parent of WEE-WEE (2026-12-17)"),
        ]
        cur.executemany(
            "INSERT OR IGNORE INTO distributor_restricted_brands (vendor, brand, reason) VALUES (?, ?, ?)",
            bci_restricted,
        )
        cur.execute("""
            SELECT name FROM sqlite_master WHERE type='table' AND name='verified_deals'
        """)
        if cur.fetchone():
            for _, b, _ in bci_restricted:
                cur.execute("""
                    UPDATE verified_deals
                    SET status = 'BCI_RESTRICTED'
                    WHERE UPPER(COALESCE(vendor,'')) = 'BCI'
                      AND UPPER(COALESCE(brand,'')) LIKE ?
                      AND status != 'BCI_RESTRICTED'
                """, (f"%{b}%",))
            cur.execute("""
                UPDATE verified_deals
                SET status = 'BCI_OOS_DISCONTINUED'
                WHERE UPPER(COALESCE(vendor,'')) = 'BCI'
                  AND (asin IN ('B000Z3ODTG') OR UPPER(COALESCE(mpn,'')) IN ('02720', '1PB-470BL12'))
                  AND status != 'BCI_OOS_DISCONTINUED'
            """)
        conn.commit()
        conn.close()
        print("[Boot] distributor_restricted_brands verified & BCI blocks applied", flush=True)
    except Exception as e:
        print(f"[Boot] Warning: DB blocklist sync skipped: {e}", flush=True)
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

# 4. Launch AI Distributor Scout loop in background (60s startup delay, repeats every 6 hours)
AI_SCOUT_PID=""
if [ -f /app/tools/ai_distributor_scout.py ]; then
  (
    sleep 60
    while true; do
      echo "[$(date -u '+%Y-%m-%d %H:%M:%S UTC')] Starting ai_distributor_scout.py..." >> /app/data/reports/ai_discovery.log
      python3 -u /app/tools/ai_distributor_scout.py >> /app/data/reports/ai_discovery.log 2>&1 || true
      echo "[$(date -u '+%Y-%m-%d %H:%M:%S UTC')] Cycle finished. Sleeping 6h..." >> /app/data/reports/ai_discovery.log
      sleep 21600
    done
  ) &
  AI_SCOUT_PID=$!
fi

trap "kill $GATE_PID $WEEKLY_PID $AI_SCOUT_PID 2>/dev/null || true" EXIT INT TERM

# 5. Launch primary foreground orchestrator
exec python3 -u /app/master_orchestrator.py
