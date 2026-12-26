#!/usr/bin/env python3
"""Harmonize scraper scripts to emit REJECTED_PACK_AMBIGUOUS instead of QUARANTINED_PACK_CHECK.
Dry run by default; pass --apply to back up and patch files."""
import argparse
import re
import shutil
from pathlib import Path

TARGET_FILES = [
    "tools/scrape_petedge.py",
    "tools/scrape_jb_tools.py",
    "tools/scrape_prime_national.py",
    "tools/scrape_atlantic_spice.py",
    "tools/scrape_lollicupstore.py",
    "tools/scrape_motion_industries.py",
    "tools/scrape_marlo_beauty.py",
    "tools/scrape_global_industrial.py",
    "tools/scrape_ferguson_deals.py",
    "tools/scrape_fastenal_deals.py",
    "tools/ingest_affirma_catalog.py",
    "tools/multipack_reverse_upc_hunter.py",
]

# Only rewrite direct status assignments, NOT SQL WHERE filters or PRESERVED_STATUSES tuples
REPLACEMENTS = [
    (
        re.compile(r'((?:lead_)?status\s*=\s*)"QUARANTINED_PACK_CHECK"'),
        r'\1"REJECTED_PACK_AMBIGUOUS"',
    ),
    (
        re.compile(r'(!=\s*)"QUARANTINED_PACK_CHECK"'),
        r'\1"REJECTED_PACK_AMBIGUOUS"',
    ),
    (
        re.compile(r'(==\s*)"QUARANTINED_PACK_CHECK"'),
        r'\1"REJECTED_PACK_AMBIGUOUS"',
    ),
]

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="Write backups and patch files")
    args = ap.parse_args()

    total_changes = 0
    for rel in TARGET_FILES:
        p = Path(rel)
        if not p.exists():
            print(f"[SKIP] Missing: {rel}")
            continue

        orig = p.read_text(encoding="utf-8")
        new = orig
        file_hits = 0
        for pat, repl in REPLACEMENTS:
            new, n = pat.subn(repl, new)
            file_hits += n

        if file_hits == 0:
            print(f"[OK]   No direct QUARANTINED_PACK_CHECK assignments: {rel}")
            continue

        total_changes += file_hits
        if args.apply:
            bak = p.with_suffix(p.suffix + ".pre_v39.bak")
            if not bak.exists():
                shutil.copy2(p, bak)
            p.write_text(new, encoding="utf-8")
            print(f"[PATCHED] {rel}: {file_hits} replacements (backup -> {bak.name})")
        else:
            print(f"[DRY RUN] {rel}: would make {file_hits} replacements")

    print(f"\nTotal replacements {'applied' if args.apply else 'found'}: {total_changes}")
    if not args.apply and total_changes > 0:
        print("Re-run with --apply to write the changes.")

if __name__ == "__main__":
    main()
EOF
