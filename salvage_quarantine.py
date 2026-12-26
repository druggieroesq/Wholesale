#!/usr/bin/env python3
"""Audit QUARANTINED_* / MANUAL_REVIEW rows. Dry run unless --apply.
Run from the repo root with the patched daemon in tools/."""
import argparse, sqlite3, sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

for d in (Path.cwd(), Path.cwd() / "tools", Path(__file__).resolve().parent):
    sys.path.insert(0, str(d))
import auto_cross_catalog_matcher_daemon as m

ap = argparse.ArgumentParser()
ap.add_argument("--db", default=m.DB_PATH)
ap.add_argument("--apply", action="store_true")
ap.add_argument("--asins", nargs="*", help="limit --apply to ASINs you have checked")
a = ap.parse_args()

conn = sqlite3.connect(a.db, timeout=60)
conn.row_factory = sqlite3.Row

fees = {}
cols = {r["name"] for r in conn.execute("PRAGMA table_info(candidate_cache)")}
if {"asin", "fba_fee"} <= cols:
    fees = {r["asin"]: r["fba_fee"] for r in conn.execute("SELECT asin, fba_fee FROM candidate_cache")}

rows = conn.execute("""SELECT * FROM verified_deals
    WHERE UPPER(COALESCE(status,'')) LIKE 'QUARANTINED%' OR UPPER(COALESCE(status,''))='MANUAL_REVIEW'""").fetchall()

buckets, salvage = Counter(), []
for r in rows:
    cost, bb = float(r["wholesale_cost"] or 0), float(r["buy_box_price"] or 0)
    title, notes = r["title"] or "", r["notes"] or ""
    qty, applied = m.extract_pack_count(title), m.pack_already_applied(notes)
    ratio = cost / bb if bb > 0 else 0
    fee = float(fees.get(r["asin"]) or 0)
    real_fee = fee > 0.5
    if not real_fee:
        fee = round(min(7.50, max(3.68, bb * 0.18)), 2)

    if cost <= 0.05 or bb < 12:
        b = "placeholder/corrupt price or BB < $12"
    elif "weight" in notes.lower():
        b = "weight mismatch in notes (manual)"
    elif str(r["status"]).upper() == "QUARANTINED_MISSING_UPC" and not m.has_valid_upc(r["upc"]):
        b = "missing UPC"
    elif ratio < 0.15 and qty > 1 and applied == 1:
        b = "sub-15%, explicit pack count in title"
    elif ratio < 0.15 and m.has_pack_signal(title):
        b = "sub-15%, weak or conflicting pack wording"
    elif ratio < 0.15:
        b = "sub-15%, no pack wording (suspect UPC/MPN match or cost)"
    elif ratio > 0.75:
        b = "over 75% (suspect case price or bad match)"
    else:
        b = "cost in band (other hold reason)"
    buckets[b] += 1

    if b != "sub-15%, explicit pack count in title":
        continue
    ok, new_cost, _, note = m.validate_and_normalize_deal(
        title, cost, bb, r["upc"] or "", r["vendor"] or "", fba_fee=fee)
    if ok:
        net = round(bb * 0.85 - fee - new_cost, 2)
        salvage.append((r["asin"], r["status"], qty, cost, new_cost, bb, fee, real_fee, net, note, title))

print(f"{len(rows)} rows")
for b, n in buckets.most_common():
    print(f"  {n:5d}  {b}")
print(f"\n{len(salvage)} candidates (check each title against the supplier's sell unit):")
for asin, st, qty, c, nc, bb, fee, real, net, note, title in salvage:
    print(f"{asin} [{st}] {title[:70]}\n"
          f"   before: ${c:.2f}/${bb:.2f} = {c/bb:.1%} COGS, net ${bb*0.85-fee-c:.2f}\n"
          f"   after:  {qty} x ${c:.2f} = ${nc:.2f}, {nc/bb:.1%} COGS, "
          f"${bb:.2f} - ${bb*0.15:.2f} ref - ${fee:.2f} FBA{'' if real else ' (ESTIMATED)'} - ${nc:.2f} = ${net:.2f}")

if not a.apply:
    print("\nDRY RUN: nothing written.")
    sys.exit()
if not a.asins:
    sys.exit("--apply requires --asins (the ones you verified).")

backup = f"{a.db}.bak-{datetime.now():%Y%m%d-%H%M%S}"
dst = sqlite3.connect(backup)
conn.backup(dst)
dst.close()
now = datetime.now(timezone.utc).isoformat()
done = 0
with conn:
    for asin, st, qty, c, nc, bb, fee, real, net, note, title in salvage:
        if asin not in a.asins:
            continue
        roi = round(net / nc * 100, 2)
        # Staged, not ACTIVE: the daemon re-checks live price and velocity.
        done += conn.execute("""UPDATE verified_deals SET status='NEEDS_KEEPA_HYDRATION',
            wholesale_cost=?, net_profit=?, roi_pct=?, roi_percent=?,
            notes=? || ' ' || COALESCE(notes,''), updated_at=?
            WHERE asin=? AND status=?""", (nc, net, roi, roi, note, now, asin, st)).rowcount
print(f"\nUpdated {done} rows. Backup: {backup}")
