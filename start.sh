#!/usr/bin/env bash
set -e

mkdir -p /app/data/catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/incoming \
         /app/data/catalogs/wholesale_catalogs/indexed \
         /app/data/catalogs/manufacturer_catalogs/incoming \
         /app/data/reports

# 1. Preserve & upgrade /app/data/ip_blocklist.json (safe for persistent volumes,
#    mixed str/dict entries, and restores all 217 bci_restricted_vendor_numbers),
#    sync legacy ip_blacklist.json, and enforce BCI restrictions in SQLite.
python3 - << 'EOF'
import json
import os
import sqlite3
from pathlib import Path

blocklist_f = Path("/app/data/ip_blocklist.json")
legacy_f = Path("/app/data/ip_blacklist.json")

BCI_RESTRICTED_VENDOR_NUMBERS = [
    "100510", "100899", "100911", "11800", "11900", "11950", "12000", "12200", "12300", "12335",
    "12400", "1380", "1390", "1400", "1410", "1430", "14400", "1460", "1465", "14700", "14780",
    "15000", "15600", "15750", "15900", "16920", "1700", "17040", "17050", "17060", "1710", "1725",
    "17600", "17800", "17900", "18400", "18600", "19500", "22500", "22520", "22530", "22900", "23100",
    "23500", "23540", "23550", "23560", "23660", "25100", "25230", "25330", "26110", "26130", "27200",
    "27210", "27230", "27240", "27250", "27260", "27270", "27280", "27290", "27295", "27300", "27490",
    "27700", "28400", "28500", "29000", "29610", "30300", "30305", "30320", "30400", "30410", "31000",
    "31100", "31500", "32500", "32600", "32700", "33300", "33500", "3400", "35200", "35320", "35770",
    "35900", "36760", "37110", "3740", "37450", "3800", "38000", "38200", "39200", "400", "40200",
    "41210", "43600", "44300", "44500", "44660", "45200", "45210", "4600", "46500", "46700", "46900",
    "48000", "4900", "49790", "49800", "49850", "52200", "52800", "52810", "53500", "56500", "57170",
    "57180", "604", "61320", "61800", "62000", "63500", "65300", "65400", "66080", "66300", "66400",
    "66500", "66510", "66550", "66800", "66850", "66900", "67000", "67900", "68000", "68620", "68800",
    "6900", "69100", "69500", "69580", "70", "72100", "72110", "72120", "72200", "72320", "72500",
    "72600", "73000", "73600", "74300", "74600", "74900", "75100", "75105", "75600", "75710", "75820",
    "7630", "76800", "78000", "78200", "78480", "79000", "79400", "79480", "80400", "81205", "81700",
    "82010", "82011", "82110", "82400", "82600", "82730", "8300", "8310", "83200", "8350", "83500",
    "8400", "84100", "84120", "85100", "8550", "85900", "86000", "86600", "86720", "87000", "87005",
    "87380", "87400", "89100", "91500", "91600", "91900", "91950", "9200", "9210", "92300", "9300",
    "93000", "93300", "94100", "94200", "9500", "95700", "95800", "95810", "9700",
]

MISSING_BCI_BRANDS = [
    ("AQUEON", "BCI 3rd-Party Restricted - PO feedback 2026-12-17"),
    ("EARTHBATH", "BCI 3rd-Party Restricted - PO feedback 2026-12-17"),
    ("FOUR PAWS", "BCI 3rd-Party Restricted (parent of WEE-WEE) - PO feedback 2026-12-17"),
    ("FOX FARM", "BCI 3rd-Party Restricted (alias of FOX FARMS) - PO feedback 2026-12-17"),
    ("FOXFARM", "BCI 3rd-Party Restricted (alias of FOX FARMS) - PO feedback 2026-12-17"),
    ("WEE WEE", "BCI 3rd-Party Restricted (alias of WEE-WEE) - PO feedback 2026-12-17"),
    ("WEE-WEE", "BCI 3rd-Party Restricted (parent: Four Paws) - PO feedback 2026-12-17"),
    ("ZYMOX", "BCI 3rd-Party Restricted (parent: Pet King Brands) - PO feedback 2026-12-17"),
]

vendor_numbers = set(BCI_RESTRICTED_VENDOR_NUMBERS)
brands_by_name = {}
version = "2026.12.17"
matching_mode = "EXACT_NORMALIZED_BRAND_FIELD"

if blocklist_f.exists():
    try:
        raw = json.loads(blocklist_f.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            matching_mode = raw.get("matching_mode", matching_mode)
            vendor_numbers.update(
                str(v).strip() for v in raw.get("bci_restricted_vendor_numbers", []) if v
            )
            for item in raw.get("brands", []):
                if isinstance(item, dict) and item.get("brand"):
                    b = str(item["brand"]).upper().strip()
                    brands_by_name[b] = item
                elif isinstance(item, str) and item.strip():
                    b = item.upper().strip()
                    brands_by_name[b] = {
                        "brand": b,
                        "reason": "IP Blocklist",
                        "status": "PERMANENT_BLOCK",
                    }
            for item in raw.get("permanent_blocks", []):
                if isinstance(item, str) and item.strip():
                    b = item.upper().strip()
                    brands_by_name.setdefault(
                        b,
                        {"brand": b, "reason": "IP Blocklist", "status": "PERMANENT_BLOCK"},
                    )
        elif isinstance(raw, list):
            for item in raw:
                if isinstance(item, dict) and item.get("brand"):
                    b = str(item["brand"]).upper().strip()
                    brands_by_name[b] = item
                elif isinstance(item, str) and item.strip():
                    b = item.upper().strip()
                    brands_by_name[b] = {
                        "brand": b,
                        "reason": "Legacy Blocklist",
                        "status": "PERMANENT_BLOCK",
                    }
    except Exception as e:
        print(f"[Boot] Warning: failed to read {blocklist_f}: {e}", flush=True)

for b_name, reason in MISSING_BCI_BRANDS:
    if b_name not in brands_by_name:
        brands_by_name[b_name] = {
            "brand": b_name,
            "reason": reason,
            "status": "PERMANENT_BLOCK",
        }

merged_dict = {
    "version": version,
    "matching_mode": matching_mode,
    "bci_restricted_vendor_numbers": sorted(vendor_numbers),
    "brands": [brands_by_name[k] for k in sorted(brands_by_name.keys())],
}
blocklist_f.parent.mkdir(parents=True, exist_ok=True)
blocklist_f.write_text(json.dumps(merged_dict, indent=2), encoding="utf-8")

flat_perm = sorted(
    k for k, v in brands_by_name.items()
    if isinstance(v, dict) and v.get("status", "PERMANENT_BLOCK") == "PERMANENT_BLOCK"
)
legacy_f.write_text(json.dumps(flat_perm, indent=2), encoding="utf-8")
print(
    f"[Boot] IP blocklist synchronized: version={version} | "
    f"{len(brands_by_name)} brands ({len(flat_perm)} PERMANENT_BLOCK) | "
    f"{len(vendor_numbers)} BCI restricted vendor IDs",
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
        print("[Boot] distributor_restricted_brands verified & BCI blocks enforced", flush=True)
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
