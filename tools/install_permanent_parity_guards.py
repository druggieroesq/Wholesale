cat << 'EOF' > /app/tools/install_permanent_parity_guards.py
import os
import re
import json
import sqlite3
import subprocess
import urllib.request
from pathlib import Path

DB_PATH = "/app/data/hunter_engine.db"
WEBHOOK_URL = os.getenv(
    "BUY_LIST_WEBHOOK_URL",
    os.getenv(
        "WEBHOOK_URL",
        "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
    ),
)

GUARD_IMPORT = "from core.lead_parity_guard import enforce_catalog_parity, sanitize_webhook_lead, is_blocked_media_or_heavy, extract_pack_qty\n"


def ensure_import(text: str) -> str:
    if "from core.lead_parity_guard import" in text:
        return text
    lines = text.splitlines(keepends=True)
    insert_idx = 0
    for idx, line in enumerate(lines):
        if line.startswith("import ") or line.startswith("from "):
            insert_idx = idx + 1
    lines.insert(insert_idx, "import sys\nsys.path.insert(0, '/app')\n" + GUARD_IMPORT)
    return "".join(lines)


def patch_reverse_amazon_finder():
    p = Path("/app/tools/reverse_amazon_finder.py")
    if not p.exists():
        return
    src = ensure_import(p.read_text(encoding="utf-8"))
    target = '        wholesale_cost = round(cat_match["unit_cost"] * amazon_pack_qty, 2)'
    replacement = (
        '        ok_parity, parity_reason, parity_metrics = enforce_catalog_parity(\n'
        '            amz_title=title,\n'
        '            dist_title=dist_title,\n'
        '            unit_cost=float(cat_match["unit_cost"]),\n'
        '            buy_box=buy_box_price,\n'
        '            pack_qty=amazon_pack_qty,\n'
        '            amz_weight_lb=float(base_meta.get("weight_lbs") or 0),\n'
        '            dist_weight_lb=float(cat_match.get("weight_lbs") or 0),\n'
        '            referral_pct=float(base_meta.get("referral_pct") or 0.15),\n'
        '            fba_fee=float(base_meta.get("fba_fee") or 0),\n'
        '        )\n'
        '        if not ok_parity:\n'
        '            self.db.cache_candidate(asin, base_meta, "FILTERED", f"Parity Reject: {parity_reason}")\n'
        '            return None\n'
        '        amazon_pack_qty = int(parity_metrics["pack_count"])\n'
        '        wholesale_cost = round(cat_match["unit_cost"] * amazon_pack_qty, 2)'
    )
    if target in src and "enforce_catalog_parity(" not in src:
        src = src.replace(target, replacement, 1)
        p.write_text(src, encoding="utf-8")
        print("Patched /app/tools/reverse_amazon_finder.py")


def patch_cross_catalog_matcher():
    p = Path("/app/tools/auto_cross_catalog_matcher_daemon.py")
    if not p.exists():
        return
    src = ensure_import(p.read_text(encoding="utf-8"))
    marker = '"wholesale_cost": round(dist_cost, 2),'
    guard_snippet = (
        '"wholesale_cost": round(dist_cost, 2),\n'
        '            "parity_ok": not is_blocked_media_or_heavy(title),\n'
    )
    if marker in src and '"parity_ok":' not in src:
        src = src.replace(marker, guard_snippet, 1)

    insert_marker = 'exists = cur.execute("SELECT id FROM verified_deals WHERE asin = ?", (asin,)).fetchone()'
    insert_guard = (
        'if is_blocked_media_or_heavy(row.get("title", "")):\n'
        '                    continue\n'
        '                exists = cur.execute("SELECT id FROM verified_deals WHERE asin = ?", (asin,)).fetchone()'
    )
    if insert_marker in src and "if is_blocked_media_or_heavy(" not in src:
        src = src.replace(insert_marker, insert_guard, 1)
        p.write_text(src, encoding="utf-8")
        print("Patched /app/tools/auto_cross_catalog_matcher_daemon.py")


def patch_multipack_hunter():
    p = Path("/app/tools/multipack_reverse_upc_hunter.py")
    if not p.exists():
        return
    src = ensure_import(p.read_text(encoding="utf-8"))
    marker = "INSERT OR REPLACE INTO verified_deals"
    guard = (
        'if is_blocked_media_or_heavy(deal.get("title", "")):\n'
        '                            continue\n'
        '                        INSERT OR REPLACE INTO verified_deals'
    )
    if marker in src and "if is_blocked_media_or_heavy(" not in src:
        src = src.replace(marker, guard, 1)
        p.write_text(src, encoding="utf-8")
        print("Patched /app/tools/multipack_reverse_upc_hunter.py")


def patch_sheet_sync_scripts():
    sync_files = [
        Path("/app/sync_today_leads_to_sheet.py"),
        Path("/app/tools/sync_today_leads_to_sheet.py"),
        Path("/app/tools/push_full_backlog_to_sheet.py"),
        Path("/app/tools/sync_verified_hits_to_sheets.py"),
    ]
    for p in sync_files:
        if not p.exists():
            continue
        src = ensure_import(p.read_text(encoding="utf-8"))
        # Filter payload leads right before JSON post
        new_src = re.sub(
            r'("leads"\s*:\s*)([a-zA-Z0-9_]+)',
            r'\1[x for x in (sanitize_webhook_lead(i) for i in \2) if x is not None]',
            src,
        )
        if new_src != src and "sanitize_webhook_lead" in new_src:
            p.write_text(new_src, encoding="utf-8")
            print(f"Patched webhook payload sanitizer in {p}")


def purge_database_media_and_mismatches():
    if not Path(DB_PATH).exists():
        return
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("""
        DELETE FROM verified_deals
        WHERE LOWER(title) LIKE '%blu-ray%'
           OR LOWER(title) LIKE '%bluray%'
           OR LOWER(title) LIKE '%dvd%'
           OR LOWER(title) LIKE '%4k uhd%'
           OR LOWER(title) LIKE '%soundtrack%'
           OR LOWER(title) LIKE '%vinyl lp%'
           OR LOWER(title) LIKE '%potting soil%'
           OR wholesale_cost >= buy_box_price
           OR net_profit < 2.25
    """)
    deleted = cur.rowcount
    conn.commit()
    conn.close()
    print(f"Purged {deleted} media/soil/negative-margin rows from verified_deals.")


def trigger_sheet_purge():
    try:
        req = urllib.request.Request(f"{WEBHOOK_URL}?action=PURGE_TRAPS", method="GET")
        with urllib.request.urlopen(req, timeout=30) as resp:
            print("Live Sheet PURGE_TRAPS response:", resp.read().decode("utf-8"))
    except Exception as e:
        print("Webhook PURGE_TRAPS skipped/timeout (run MRO Tools -> Repair All Tabs in Sheet):", e)


def persist_git_if_repo():
    if Path("/app/.git").exists():
        subprocess.run(["git", "-C", "/app", "status", "-s"], check=False)


if __name__ == "__main__":
    patch_reverse_amazon_finder()
    patch_cross_catalog_matcher()
    patch_multipack_hunter()
    patch_sheet_sync_scripts()
    purge_database_media_and_mismatches()
    trigger_sheet_purge()
    persist_git_if_repo()
EOF
python3 /app/tools/install_permanent_parity_guards.py
