python3 -c '
import pathlib, shutil, sqlite3, re

p = pathlib.Path("/app/tools/catalog_priority_gate.py")
shutil.copy2(p, "/app/tools/catalog_priority_gate.py.bak")
src = p.read_text(encoding="utf-8")

# 1. Select q.title AS q_title in _score_verified_deals_for_vendor
old_sel = "q.vendor, q.gtin14, q.mpn AS q_mpn, q.wholesale_cost, q.pack_qty, q.direct_url,"
new_sel = "q.vendor, q.gtin14, q.mpn AS q_mpn, q.title AS q_title, q.wholesale_cost, q.pack_qty, q.direct_url,"
assert old_sel in src, "SELECT block not found"
src = src.replace(old_sel, new_sel, 1)

# 2. Inject size/capacity mismatch guard + MPN/UPC persistence before INSERT
old_ins = """        notes = f"[{v_name} CATALOG] UPC {r[\x27gtin14\x27]} | COGS ${cogs:.2f} | {gate_suffix}"

        cur.execute(\"\"\"
            INSERT INTO verified_deals (
                asin, title, brand, vendor, confidence_tier, sales_rank,
                monthly_velocity, monthly_profit_pool, buy_box_price,
                wholesale_cost, max_allowable_buy_cost, net_profit,
                roi_pct, roi_percent, notes, direct_url, status, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""

new_ins = """        amz_sizes = set(re.findall(r"\\b(\\d+(?:\\.\\d+)?)\\s*(?:gal|gallon|qt|quart|lb|pound|oz|pack|pk)\\b", str(r["title"] or ""), flags=re.I))
        cat_sizes = set(re.findall(r"\\b(\\d+(?:\\.\\d+)?)\\s*(?:gal|gallon|qt|quart|lb|pound|oz|pack|pk)\\b", str(r["q_title"] or ""), flags=re.I))
        size_flag = " | VERIFY PACK SIZE / CAPACITY" if (amz_sizes and not amz_sizes.issubset(cat_sizes)) else ""
        if size_flag:
            deal_status = "NEEDS_REVIEW"
        notes = f"[{v_name} CATALOG] UPC {r[\x27gtin14\x27]} | MPN {r[\x27q_mpn\x27]} | COGS ${cogs:.2f} | {gate_suffix}{size_flag}"

        cur.execute(\"\"\"
            INSERT INTO verified_deals (
                asin, mpn, upc, title, brand, vendor, confidence_tier, sales_rank,
                monthly_velocity, monthly_profit_pool, buy_box_price,
                wholesale_cost, max_allowable_buy_cost, net_profit,
                roi_pct, roi_percent, notes, direct_url, status, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""

assert old_ins in src, "INSERT header not found"
src = src.replace(old_ins, new_ins, 1)

old_vals = """        \"\"\", (
            asin, str(r["title"] or "")[:180], brand, v_name, "[VERIFIED 90%+]", rank,
            vel, monthly_pool, bb, cogs, cogs,
            net_profit, roi_pct, roi_pct, notes, str(r["direct_url"] or ""), deal_status, now_iso
        ))"""

new_vals = """        \"\"\", (
            asin, str(r["q_mpn"] or ""), str(r["gtin14"] or ""), str(r["title"] or "")[:180], brand, v_name, "[VERIFIED 90%+]", rank,
            vel, monthly_pool, bb, cogs, cogs,
            net_profit, roi_pct, roi_pct, notes, str(r["direct_url"] or ""), deal_status, now_iso
        ))"""

assert old_vals in src, "VALUES tuple not found"
src = src.replace(old_vals, new_vals, 1)
p.write_text(src, encoding="utf-8")

# 3. Clean up stale FoxFarm Trio & FARM-TUFF size mismatch in verified_deals
conn = sqlite3.connect("/app/data/hunter_engine.db", timeout=30.0)
conn.execute("UPDATE verified_deals SET status=\x27REJECTED\x27, notes=COALESCE(notes,\x27\x27)||\x27 | PHANTOM SKU NOT IN BCI PARQUET\x27 WHERE UPPER(vendor) LIKE \x27%BCI%\x27 AND UPPER(brand) LIKE \x27%FOXFARM%\x27 AND ROUND(wholesale_cost,2)=12.83")
conn.execute("UPDATE verified_deals SET status=\x27NEEDS_REVIEW\x27, notes=COALESCE(notes,\x27\x27)||\x27 | VERIFY PACK SIZE / CAPACITY (2-GAL VS 8-GAL)\x27 WHERE asin=\x27B00CH27L74\x27")
conn.commit()
conn.close()
print("PATCHED catalog_priority_gate.py + CLEANED verified_deals SUCCESSFULLY")
'
