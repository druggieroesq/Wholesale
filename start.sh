#!/usr/bin/env bash
set -e

mkdir -p /app/data/catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/indexed \
         /app/data/catalogs/manufacturer_catalogs/incoming \
         /app/data/reports

# 1. Preserve full dict schema of ip_blocklist.json (brands + bci_restricted_vendor_numbers),
#    ensure missing BCI-restricted brand aliases are present, and sync legacy ip_blacklist.json.
python3 - << 'EOF'
import json
import os
import sqlite3
from pathlib import Path

blocklist_f = Path("/app/data/ip_blocklist.json")
legacy_f = Path("/app/data/ip_blacklist.json")

MISSING_BCI_BRANDS = [
    ("ZYMOX", "BCI 3rd-Party Restricted (parent: Pet King Brands) - PO feedback 2026-12-17"),
    ("AQUEON", "BCI 3rd-Party Restricted - PO feedback 2026-12-17"),
    ("FOXFARM", "BCI 3rd-Party Restricted (alias of FOX FARMS) - PO feedback 2026-12-17"),
    ("FOX FARM", "BCI 3rd-Party Restricted (alias of FOX FARMS) - PO feedback 2026-12-17"),
    ("EARTHBATH", "BCI 3rd-Party Restricted - PO feedback 2026-12-17"),
    ("WEE-WEE", "BCI 3rd-Party Restricted (parent: Four Paws) - PO feedback 2026-12-17"),
    ("WEE WEE", "BCI 3rd-Party Restricted (alias of WEE-WEE) - PO feedback 2026-12-17"),
    ("FOUR PAWS", "BCI 3rd-Party Restricted (parent of WEE-WEE) - PO feedback 2026-12-17"),
]

vendor_numbers = set()
brands_by_name = {}
version = "2026.12.16"
matching_mode = "EXACT_NORMALIZED_BRAND_FIELD"

if blocklist_f.exists():
    try:
        raw = json.loads(blocklist_f.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            version = raw.get("version", version)
            matching_mode = raw.get("matching_mode", matching_mode)
            vendor_numbers.update(str(v).strip() for v in raw.get("bci_restricted_vendor_numbers", []) if v)
            for item in raw.get("brands", []):
                if isinstance(item, dict) and item.get("brand"):
                    b = str(item["brand"]).upper().strip()
                    brands_by_name[b] = item
                elif isinstance(item, str) and item.strip():
                    b = item.upper().strip()
                    brands_by_name[b] = {"brand": b, "reason": "IP Blocklist", "status": "PERMANENT_BLOCK"}
        elif isinstance(raw, list):
            for item in raw:
                if isinstance(item, str) and item.strip():
                    b = item.upper().strip()
                    brands_by_name[b] = {"brand": b, "reason": "Legacy Blocklist", "status": "PERMANENT_BLOCK"}
    except Exception as e:
        print(f"[Boot] Warning: failed to read {blocklist_f}: {e}", flush=True)

for b_name, reason in MISSING_BCI_BRANDS:
    if b_name not in brands_by_name:
        brands_by_name[b_name] = {"brand": b_name, "reason": reason, "status": "PERMANENT_BLOCK"}

merged_dict = {
    "version": version,
    "matching_mode": matching_mode,
    "bci_restricted_vendor_numbers": sorted(vendor_numbers),
    "brands": [brands_by_name[k] for k in sorted(brands_by_name.keys())],
}
blocklist_f.write_text(json.dumps(merged_dict, indent=2), encoding="utf-8")

flat_perm = sorted(k for k, v in brands_by_name.items() if v.get("status", "PERMANENT_BLOCK") == "PERMANENT_BLOCK")
legacy_f.write_text(json.dumps(flat_perm, indent=2), encoding="utf-8")
print(
    f"[Boot] IP blocklist preserved: {len(brands_by_name)} brands "
    f"({len(flat_perm)} PERMANENT_BLOCK) + {len(vendor_numbers)} BCI vendor numbers",
    flush=True,
)

# 1b. Seed distributor_restricted_brands & enforce BCI blocks in SQLite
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
        rows = [("BCI", b, r) for b, r in MISSING_BCI_BRANDS]
        cur.executemany(
            "INSERT OR IGNORE INTO distributor_restricted_brands (vendor, brand, reason) VALUES (?, ?, ?)",
            rows,
        )
        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='verified_deals'")
        if cur.fetchone():
            for _, b, _ in rows:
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
        print("[Boot] distributor_restricted_brands synced & BCI blocks enforced", flush=True)
    except Exception as e:
        print(f"[Boot] Warning: DB blocklist sync skipped: {e}", flush=True)
EOF

# 2. Launch Universal Priority Catalog & Scraper Watcher in background
GATE_PID=""
if [ -f /app/tools/catalog_priority_gate.py ]; then
  python3 -u /app/tools/catalog_priority_gate.py --watch >> /app/data/reports/priority_gate.log 2>&1 &
  GATE_PID=$!
fi

# 3. Launch weekly catalog refresh in background
WEEKLY_PID=""
if [ -f /app/tools/weekly_catalog_refresh.py ]; then
  python3 -u /app/tools/weekly_catalog_refresh.py >> /app/data/reports/weekly_refresh.log 2>&1 &
  WEEKLY_PID=$!
fi

# 4. Launch AI Distributor Scout loop in background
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
