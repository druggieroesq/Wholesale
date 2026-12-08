cat << 'EOF' > /app/data/build_bci_po_fast.py
import csv
import math
import sqlite3
import sys

sys.path.insert(0, "/app")
from core.lead_parity_guard import enforce_catalog_parity, extract_pack_qty

DB_PATH = "/app/data/hunter_engine.db"
BCI_CSV = "/app/data/catalogs/wholesale_catalogs/indexed/bci_normalized_index.csv"
CLEAN_CSV = "/app/data/bci_clean_verified.csv"
PO_CSV = "/app/data/bci_5000_purchase_order.csv"
BUDGET_CAP = 5000.00
MAX_LINE_SPEND = 550.00


def main():
    bci_by_upc = {}
    bci_rows = []
    with open(BCI_CSV, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            u = "".join(c for c in str(r.get("upc") or "") if c.isdigit()).lstrip("0")
            if u:
                bci_by_upc[u] = r
            bci_rows.append(r)

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cache = {str(r["asin"]).strip().upper(): dict(r) for r in conn.execute("SELECT * FROM candidate_cache").fetchall()}
    deals = [dict(r) for r in conn.execute("SELECT * FROM verified_deals WHERE UPPER(COALESCE(vendor,'')) LIKE '%BCI%'").fetchall()]
    conn.close()

    stop = {"for", "and", "with", "the", "pack", "count", "inch", "dogs", "cats", "pet", "all", "new", "natural", "organic"}
    clean = []
    seen = set()

    for d in deals:
        asin = str(d["asin"]).strip().upper()
        if asin in seen:
            continue
        m_rec = {**cache.get(asin, {}), **d}
        u = "".join(c for c in str(m_rec.get("upc") or "") if c.isdigit()).lstrip("0")
        cat = bci_by_upc.get(u)
        if not cat:
            brand = (m_rec.get("brand") or "").strip().upper()
            tokens = [t for t in str(m_rec.get("title") or "").lower().split() if len(t) >= 3 and t.isalnum() and t not in stop][:5]
            matches = [
                (sum(1 for t in tokens if t in str(r.get("title") or "").lower()), r)
                for r in bci_rows
                if brand and (brand in str(r.get("brand") or "").upper() or str(r.get("brand") or "").upper() in brand)
            ]
            matches = [x for x in matches if x[0] >= 2]
            matches.sort(key=lambda x: -x[0])
            cat = matches[0][1] if matches else None
        if not cat:
            continue

        qoh = int(float(cat.get("qty_on_hand") or 0))
        case_qty = max(1, int(float(cat.get("case_qty") or 1)))
        if qoh < 10:
            continue

        ok, _, metrics = enforce_catalog_parity(
            amz_title=str(m_rec.get("title") or ""),
            dist_title=str(cat.get("title") or ""),
            unit_cost=float(cat.get("unit_cost") or 0),
            buy_box=float(m_rec.get("buy_box_price") or m_rec.get("current_bb") or 0),
            pack_qty=extract_pack_qty(str(m_rec.get("title") or ""), m_rec.get("amazon_pack_qty") or 1),
            amz_weight_lb=float(m_rec.get("weight_lbs") or 0),
            dist_weight_lb=float(cat.get("weight_lbs") or 0),
            referral_pct=float(m_rec.get("referral_pct") or 0.15),
            fba_fee=float(m_rec.get("fba_fee") or 0),
        )
        if not ok:
            continue

        seen.add(asin)
        clean.append({
            "bci_item": str(cat.get("bci_item") or "").strip(),
            "brand": m_rec.get("brand"),
            "asin": asin,
            "pack_count": int(metrics["pack_count"]),
            "case_qty": case_qty,
            "qoh": qoh,
            "vendor_unit_cost": metrics["vendor_unit_cost"],
            "landed_bundle_cogs": metrics["landed_bundle_cogs"],
            "buy_box_price": float(m_rec.get("buy_box_price") or m_rec.get("current_bb") or 0),
            "net_profit": metrics["net_profit"],
            "roi_pct": metrics["roi_pct"],
            "title": m_rec.get("title"),
        })

    clean.sort(key=lambda x: (-x["roi_pct"], -x["net_profit"]))
    with open(CLEAN_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(clean[0].keys()) if clean else ["asin"])
        w.writeheader()
        w.writerows(clean)

    po_lines = []
    total_spend = 0.0
    total_profit = 0.0
    for r in clean:
        if total_spend >= BUDGET_CAP - 25.0:
            break
        u_cost = float(r["vendor_unit_cost"])
        pk = int(r["pack_count"])
        cs = int(r["case_qty"])
        qoh = int(r["qoh"])
        max_units = min(qoh, max(cs, int(qoh * 0.60)))
        if max_units < pk:
            continue
        cases = max(1, int(min(MAX_LINE_SPEND, BUDGET_CAP - total_spend) // (u_cost * cs)))
        units = cases * cs
        while units > max_units and cases > 1:
            cases -= 1
            units = cases * cs
        if units > qoh:
            units = (qoh // pk) * pk
            cases = math.ceil(units / cs)
        bundles = units // pk
        if bundles < 1:
            continue
        spend = round(units * u_cost, 2)
        if total_spend + spend > BUDGET_CAP:
            continue
        profit = round(bundles * float(r["net_profit"]), 2)
        total_spend = round(total_spend + spend, 2)
        total_profit = round(total_profit + profit, 2)
        po_lines.append({
            "bci_item": r["bci_item"],
            "brand": r["brand"],
            "asin": r["asin"],
            "cases": cases,
            "case_qty": cs,
            "total_units": units,
            "pack_qty": pk,
            "fba_bundles": bundles,
            "qoh": qoh,
            "unit_cost": f"{u_cost:.2f}",
            "line_spend": f"{spend:.2f}",
            "net_per_bundle": f"{r['net_profit']:.2f}",
            "line_profit": f"{profit:.2f}",
            "roi_pct": f"{r['roi_pct']:.1f}%",
            "title": r["title"],
        })

    with open(PO_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(po_lines[0].keys()) if po_lines else ["asin"])
        w.writeheader()
        w.writerows(po_lines)

    print(f"Verified SKUs: {len(clean)} | PO SKUs: {len(po_lines)} | Total Spend: ${total_spend:,.2f} | Est Profit: ${total_profit:,.2f}")
    for line in po_lines:
        print(line)


if __name__ == "__main__":
    main()
EOF
python3 /app/data/build_bci_po_fast.py
