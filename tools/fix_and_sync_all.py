import csv
import os
import re
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
import requests

sys.path.insert(0, "/app")

DB_PATH = "/app/data/hunter_engine.db"
BCI_CSV = "/app/data/catalogs/wholesale_catalogs/indexed/bci_normalized_index.csv"
CLEAN_CSV = "/app/data/bci_clean_verified.csv"
GUARD_PATH = Path("/app/core/lead_parity_guard.py")

GUARD_CODE = '''import re
from typing import Any, Dict, Optional, Tuple

MEDIA_TITLE_RE = re.compile(
    r"\\b(blu-?ray|dvd|4k\\s*uhd|ultra\\s*hd|box\\s*set|complete\\s*series|season\\s*\\d+|feature\\s*film|widescreen|soundtrack|vinyl\\s*lp)\\b",
    re.I,
)
HEAVY_TITLE_RE = re.compile(
    r"\\b(50\\s*lb|60\\s*lb|70\\s*lb|80\\s*lb|100\\s*lb|3\\s*cu\\s*ft|5\\s*gal|55\\s*gal)\\b",
    re.I,
)
SIZE_UNIT_RE = re.compile(
    r"(\\d+(?:\\.\\d+)?)\\s*(oz|fl\\s*oz|lb|lbs|pound|gal|gallon|qt|quart)\\b",
    re.I,
)
PACK_TITLE_RE = re.compile(
    r"(?:(\\d{1,2})\\s*[- ]*(?:pack|pk|count|ct|pcs|pieces|set|bundle)|pack\\s*of\\s*(\\d{1,2})|set\\s*of\\s*(\\d{1,2}))",
    re.I,
)


def extract_pack_qty(title: str, explicit_qty: Any = 1) -> int:
    try:
        eq = int(float(explicit_qty or 1))
    except (TypeError, ValueError):
        eq = 1
    if 2 <= eq <= 48:
        return eq
    m = PACK_TITLE_RE.search(str(title or ""))
    if m:
        val = int(m.group(1) or m.group(2) or m.group(3))
        if 2 <= val <= 48:
            return val
    return 1


def extract_oz_equivalent(text: str) -> float:
    m = SIZE_UNIT_RE.search(str(text or ""))
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).lower().replace(" ", "")
    if unit in ("oz", "floz"):
        return val
    if unit in ("lb", "lbs", "pound"):
        return val * 16.0
    if unit in ("gal", "gallon"):
        return val * 128.0
    if unit in ("qt", "quart"):
        return val * 32.0
    return 0.0


def is_blocked_media_or_heavy(title: str, category: str = "") -> bool:
    t = str(title or "")
    c = str(category or "").lower()
    if "movies & tv" in c or "cds & vinyl" in c:
        return True
    if MEDIA_TITLE_RE.search(t) or HEAVY_TITLE_RE.search(t):
        return True
    return False


def enforce_catalog_parity(
    amz_title: str,
    dist_title: str,
    unit_cost: float,
    buy_box: float,
    pack_qty: int = 1,
    amz_weight_lb: float = 0.0,
    dist_weight_lb: float = 0.0,
    referral_pct: float = 0.15,
    fba_fee: float = 0.0,
    category: str = "",
) -> Tuple[bool, str, Dict[str, float]]:
    if is_blocked_media_or_heavy(amz_title, category) or is_blocked_media_or_heavy(dist_title, ""):
        return False, "Blocked media/heavy item", {}

    pk = extract_pack_qty(amz_title, pack_qty)
    u_cost = float(unit_cost or 0.0)
    bb = float(buy_box or 0.0)
    if u_cost <= 0.05 or bb < 12.00:
        return False, "Out-of-bounds unit cost or Buy Box < $12.00", {}

    # Volume/size parity: allow Amazon title to state either per-unit size OR total multipack size
    amz_oz = extract_oz_equivalent(amz_title)
    dist_oz = extract_oz_equivalent(dist_title)
    if amz_oz > 0.0 and dist_oz > 0.0:
        unit_ratio = amz_oz / dist_oz
        pack_ratio = amz_oz / (dist_oz * pk)
        unit_ok = 0.65 <= unit_ratio <= 1.45
        pack_ok = pk >= 2 and (0.65 <= pack_ratio <= 1.45)
        if not (unit_ok or pack_ok):
            return False, f"Volume/size mismatch ({amz_oz}oz vs {dist_oz}oz x {pk})", {}

    # Standard FBA non-heavy-bulky cap is 50 lb; enforce 45 lb cap & account for multipack weight
    a_wt = float(amz_weight_lb or 0.0)
    d_wt = float(dist_weight_lb or 0.0)
    expected_wt = round(d_wt * pk, 2)
    if a_wt > 45.0 or expected_wt > 45.0:
        return False, f"Exceeds 45lb parcel cap (amz={a_wt}lb, exp={expected_wt}lb)", {}
    if a_wt > 0.50 and expected_wt > 0.50:
        wt_ratio = a_wt / expected_wt
        if wt_ratio < 0.45 or wt_ratio > 2.20:
            return False, f"Weight parity mismatch ({a_wt}lb vs {expected_wt}lb)", {}

    prep_fee = 1.25 if pk >= 2 else 0.0
    landed_cogs = round((u_cost * pk) + prep_fee, 2)
    if landed_cogs >= bb:
        return False, f"Landed COGS ${landed_cogs} >= Buy Box ${bb}", {}

    ref = bb * (float(referral_pct) if referral_pct else 0.15)
    eff_wt = max(a_wt, expected_wt)
    fba = float(fba_fee) if fba_fee and float(fba_fee) > 0 else max(4.25, 4.75 + max(0.0, eff_wt - 1.0) * 0.45, bb * 0.17)
    net_profit = round(bb - ref - fba - landed_cogs, 2)
    roi_pct = round((net_profit / landed_cogs) * 100.0, 1)

    if net_profit < 2.00 or roi_pct < 15.0 or roi_pct > 450.0:
        return False, f"Below net/ROI floor (Net=${net_profit}, ROI={roi_pct}%)", {}

    return True, "OK", {
        "pack_count": pk,
        "vendor_unit_cost": round(u_cost, 2),
        "landed_bundle_cogs": landed_cogs,
        "net_profit": net_profit,
        "roi_pct": roi_pct,
        "effective_weight_lb": eff_wt,
    }


def sanitize_webhook_lead(lead: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    title = str(lead.get("title") or "")
    category = str(lead.get("category") or "")
    if is_blocked_media_or_heavy(title, category):
        return None

    pk = extract_pack_qty(title, lead.get("pack_count") or lead.get("amazon_pack_qty") or lead.get("pack_size") or 1)
    raw_ws = float(lead.get("wholesale_cost") or lead.get("landed_bundle_cogs") or lead.get("cost") or 0.0)
    unit_ws = float(lead.get("vendor_unit_cost") or 0.0)

    if unit_ws > 0.0 and pk >= 2 and raw_ws < (unit_ws * pk * 0.90):
        raw_ws = round((unit_ws * pk) + 1.25, 2)
    elif unit_ws <= 0.0 and raw_ws > 0.0:
        unit_ws = round(raw_ws / pk, 2)

    bb = float(lead.get("buy_box_price") or lead.get("effective_bb") or lead.get("current_bb") or 0.0)
    if raw_ws > 0.0 and bb > 0.0 and raw_ws >= bb:
        return None

    out = dict(lead)
    out["pack_count"] = pk
    if unit_ws > 0.0:
        out["vendor_unit_cost"] = unit_ws
    if raw_ws > 0.0:
        out["wholesale_cost"] = raw_ws
        out["landed_bundle_cogs"] = raw_ws
    return out
'''


def step1_write_clean_guard():
    GUARD_PATH.parent.mkdir(parents=True, exist_ok=True)
    GUARD_PATH.write_text(GUARD_CODE.strip() + "\n", encoding="utf-8")
    print("[1/5] Wrote clean /app/core/lead_parity_guard.py", flush=True)


def step2_patch_daemons():
    matcher_p = Path("/app/tools/auto_cross_catalog_matcher_daemon.py")
    if matcher_p.exists():
        m_txt = matcher_p.read_text(encoding="utf-8")
        if "enforce_catalog_parity" not in m_txt:
            header = (
                "import sys\n"
                "sys.path.insert(0, '/app')\n"
                "from core.lead_parity_guard import enforce_catalog_parity, is_blocked_media_or_heavy, extract_pack_qty\n"
            )
            m_txt = header + m_txt
            old_block = 'exists = cur.execute("SELECT id FROM verified_deals WHERE asin = ?", (asin,)).fetchone()'
            new_block = (
                'if is_blocked_media_or_heavy(row.get("title", "")):\n'
                '                    continue\n'
                '                ok_p, _, p_met = enforce_catalog_parity(\n'
                '                    amz_title=str(row.get("title") or ""),\n'
                '                    dist_title=str(row.get("dist_title") or row.get("title") or ""),\n'
                '                    unit_cost=float(row.get("unit_cost") or row.get("wholesale_cost") or 0),\n'
                '                    buy_box=float(row.get("buy_box") or row.get("buy_box_price") or 0),\n'
                '                    pack_qty=extract_pack_qty(str(row.get("title") or ""), row.get("pack_qty") or 1),\n'
                '                    amz_weight_lb=float(row.get("weight_lbs") or 0),\n'
                '                    dist_weight_lb=float(row.get("dist_weight_lbs") or 0),\n'
                '                )\n'
                '                if not ok_p:\n'
                '                    continue\n'
                '                row["wholesale_cost"] = p_met["landed_bundle_cogs"]\n'
                '                row["net_profit"] = p_met["net_profit"]\n'
                '                exists = cur.execute("SELECT id FROM verified_deals WHERE asin = ?", (asin,)).fetchone()'
            )
            if old_block in m_txt:
                m_txt = m_txt.replace(old_block, new_block, 1)
            matcher_p.write_text(m_txt, encoding="utf-8")
            print("[2/5] Patched /app/tools/auto_cross_catalog_matcher_daemon.py", flush=True)

    finder_p = Path("/app/tools/reverse_amazon_finder.py")
    if finder_p.exists():
        f_txt = finder_p.read_text(encoding="utf-8")
        target = '        wholesale_cost = round(cat_match["unit_cost"] * amazon_pack_qty, 2)'
        if target in f_txt and "enforce_catalog_parity(" not in f_txt:
            header = (
                "import sys\n"
                "sys.path.insert(0, '/app')\n"
                "from core.lead_parity_guard import enforce_catalog_parity\n"
            )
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
            finder_p.write_text(header + f_txt.replace(target, replacement, 1), encoding="utf-8")
            print("[2/5] Patched /app/tools/reverse_amazon_finder.py", flush=True)


def step3_restart_matcher_daemon():
    for pid in os.listdir("/proc"):
        if pid.isdigit() and int(pid) > 1:
            try:
                cmd = Path(f"/proc/{pid}/cmdline").read_bytes().decode("utf-8", "ignore")
                if "auto_cross_catalog_matcher_daemon.py" in cmd:
                    os.kill(int(pid), signal.SIGTERM)
            except Exception:
                pass

    time.sleep(1)
    Path("/app/data/reports").mkdir(parents=True, exist_ok=True)
    log_f = open("/app/data/reports/cross_catalog_daemon.log", "a")
    proc = subprocess.Popen(
        ["python3", "-u", "/app/tools/auto_cross_catalog_matcher_daemon.py", "--interval", "1800"],
        stdout=log_f,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    print(f"[3/5] Running patched matcher daemon PID {proc.pid}", flush=True)


def step4_recover_and_audit_bci():
    from core.lead_parity_guard import enforce_catalog_parity, extract_pack_qty

    stop = {"for", "and", "with", "the", "pack", "count", "inch", "dogs", "cats", "pet", "all", "new", "natural", "organic"}
    by_upc, by_brand, all_rows = {}, {}, []
    with open(BCI_CSV, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            u = "".join(c for c in str(r.get("upc") or "") if c.isdigit()).lstrip("0")
            if u:
                by_upc[u] = r
            b = (r.get("brand") or "").strip().upper()
            if b:
                by_brand.setdefault(b, []).append(r)
            all_rows.append(r)

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    vd_cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    cache_rows = [dict(r) for r in cur.execute("SELECT * FROM candidate_cache").fetchall()]
    cache_map = {str(r["asin"]).strip().upper(): r for r in cache_rows if r.get("asin")}
    vd_by_asin = {str(r["asin"]).strip().upper(): dict(r) for r in cur.execute("SELECT * FROM verified_deals").fetchall() if r.get("asin")}

    def find_bci_match(rec: dict):
        u = "".join(c for c in str(rec.get("upc") or "") if c.isdigit()).lstrip("0")
        if u and u in by_upc:
            return by_upc[u]
        brand = (rec.get("brand") or "").strip().upper()
        if not brand:
            return None
        pool = []
        for kb, rows in by_brand.items():
            if brand == kb or brand in kb or kb in brand:
                pool.extend(rows)
        if not pool:
            return None
        tokens = [t for t in str(rec.get("title") or "").lower().split() if len(t) >= 3 and t.isalnum() and t not in stop][:7]
        if len(tokens) < 2:
            return None
        best = []
        for r in pool:
            rt = str(r.get("title") or "").lower()
            ov = sum(1 for t in tokens if t in rt)
            if ov >= 2:
                best.append((ov, r))
        if not best:
            return None
        best.sort(key=lambda x: -x[0])
        return best[0][1]

    # Re-evaluate existing BCI verified_deals AND recover any valid BCI matches from candidate_cache
    candidate_asins = set()
    for asin, vd in vd_by_asin.items():
        if "bci" in str(vd.get("vendor") or "").lower():
            candidate_asins.add(asin)
    for asin, cc in cache_map.items():
        if "bci" in str(cc.get("matched_vendor") or "").lower() or "bci" in str(cc.get("drop_reason") or "").lower():
            candidate_asins.add(asin)
        elif find_bci_match(cc) is not None:
            candidate_asins.add(asin)

    valid_asins = set()
    clean_bci_rows = []
    now_ts = int(time.time())

    for asin in sorted(candidate_asins):
        vd = vd_by_asin.get(asin, {})
        cc = cache_map.get(asin, {})
        m = {**cc, **vd}
        cat = find_bci_match(m)
        if not cat:
            if vd.get("id"):
                cur.execute("DELETE FROM verified_deals WHERE id = ?", (vd["id"],))
            continue

        bb = float(m.get("buy_box_price") or m.get("current_bb") or 0.0)
        ok, _, met = enforce_catalog_parity(
            amz_title=str(m.get("title") or ""),
            dist_title=str(cat.get("title") or ""),
            unit_cost=float(cat.get("unit_cost") or 0.0),
            buy_box=bb,
            pack_qty=extract_pack_qty(str(m.get("title") or ""), m.get("amazon_pack_qty") or 1),
            amz_weight_lb=float(m.get("weight_lbs") or 0.0),
            dist_weight_lb=float(cat.get("weight_lbs") or 0.0),
            referral_pct=float(m.get("referral_pct") or 0.15),
            fba_fee=float(m.get("fba_fee") or 0.0),
        )
        if not ok:
            if vd.get("id"):
                cur.execute("DELETE FROM verified_deals WHERE id = ?", (vd["id"],))
            cur.execute(
                "UPDATE candidate_cache SET matched_vendor=NULL, wholesale_cost=NULL, status='FILTERED' WHERE UPPER(asin)=?",
                (asin,),
            )
            continue

        valid_asins.add(asin)
        cur.execute(
            "UPDATE candidate_cache SET matched_vendor='BCI', wholesale_cost=?, status='VERIFIED' WHERE UPPER(asin)=?",
            (met["landed_bundle_cogs"], asin),
        )

        if vd.get("id"):
            cur.execute(
                "UPDATE verified_deals SET vendor='BCI', buy_box_price=?, wholesale_cost=?, net_profit=?, roi_percent=? WHERE id=?",
                (bb, met["landed_bundle_cogs"], met["net_profit"], met["roi_pct"], vd["id"]),
            )
        else:
            row_data = {
                "asin": asin,
                "title": m.get("title") or "",
                "brand": m.get("brand") or cat.get("brand") or "",
                "vendor": "BCI",
                "buy_box_price": bb,
                "wholesale_cost": met["landed_bundle_cogs"],
                "net_profit": met["net_profit"],
                "roi_percent": met["roi_pct"],
                "sales_rank": int(m.get("sales_rank") or 0),
                "monthly_sold": int(m.get("monthly_sold") or 0),
                "num_sellers": int(m.get("num_sellers") or 3),
                "status": m.get("status") or "VERIFIED",
                "discovered_at": now_ts,
            }
            ins_cols = [k for k in row_data.keys() if k in vd_cols]
            cur.execute(
                f"INSERT INTO verified_deals ({','.join(ins_cols)}) VALUES ({','.join('?' for _ in ins_cols)})",
                [row_data[k] for k in ins_cols],
            )

        clean_bci_rows.append({
            "bci_item": str(cat.get("bci_item") or "").strip(),
            "brand": m.get("brand") or cat.get("brand"),
            "asin": asin,
            "pack_count": int(met["pack_count"]),
            "case_qty": max(1, int(float(cat.get("case_qty") or 1))),
            "qoh": int(float(cat.get("qty_on_hand") or 0)),
            "vendor_unit_cost": met["vendor_unit_cost"],
            "landed_bundle_cogs": met["landed_bundle_cogs"],
            "buy_box_price": bb,
            "net_profit": met["net_profit"],
            "roi_pct": met["roi_pct"],
            "title": m.get("title"),
        })

    # Purge any remaining media traps
    cur.execute("""
        DELETE FROM verified_deals
        WHERE LOWER(title) LIKE '%blu-ray%' OR LOWER(title) LIKE '%dvd%'
           OR LOWER(title) LIKE '%vinyl lp%' OR wholesale_cost >= buy_box_price
    """)
    conn.commit()
    conn.close()

    if clean_bci_rows:
        with open(CLEAN_CSV, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(clean_bci_rows[0].keys()))
            w.writeheader()
            w.writerows(clean_bci_rows)

    print(f"[4/5] Restored & verified {len(valid_asins)} BCI leads in verified_deals: {sorted(valid_asins)}", flush=True)


def step5_sync_full_google_sheet():
    from core.lead_parity_guard import extract_pack_qty, is_blocked_media_or_heavy, sanitize_webhook_lead

    try:
        from config import get_verified_webhook_url
        webhook_url = get_verified_webhook_url()
    except Exception:
        webhook_url = (
            os.getenv("BUY_LIST_WEBHOOK_URL")
            or os.getenv("GOOGLE_SHEET_WEBHOOK_URL")
            or os.getenv("SHEET_WEBHOOK_URL")
            or os.getenv("WEBHOOK_URL")
        )

    if not webhook_url:
        print("[5/5] No webhook URL found; skipping Google Sheet sync.", flush=True)
        return

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    vd_all = [dict(r) for r in cur.execute("SELECT * FROM verified_deals").fetchall()]
    cc_all = [dict(r) for r in cur.execute("SELECT * FROM candidate_cache").fetchall()]
    conn.close()

    cache_map = {str(r["asin"]).strip().upper(): r for r in cc_all if r.get("asin")}
    leads, seen = [], set()

    # 1. All verified_deals first (including all restored BCI deals)
    for vd in vd_all:
        asin = str(vd.get("asin") or "").strip().upper()
        if not asin or asin in seen:
            continue
        m = {**cache_map.get(asin, {}), **vd}
        title = str(m.get("title") or "")
        if is_blocked_media_or_heavy(title, str(m.get("category") or "")):
            continue
        pk = extract_pack_qty(title, m.get("amazon_pack_qty") or 1)
        ws = float(m.get("wholesale_cost") or 0.0)
        bb = float(m.get("buy_box_price") or m.get("current_bb") or 0.0)
        tot = int(m.get("num_sellers") or 3)
        fba = int(m.get("competitive_fba") or (0 if tot >= 3 else 2))
        item = sanitize_webhook_lead({
            "asin": asin,
            "title": title,
            "brand": m.get("brand") or "",
            "pack_count": pk,
            "vendor": m.get("vendor") or m.get("matched_vendor") or "Unmapped (Needs Catalog Match)",
            "wholesale_cost": ws,
            "landed_bundle_cogs": ws,
            "buy_box_price": bb,
            "net_profit": float(m.get("net_profit") or 0.0),
            "monthly_velocity": int(m.get("monthly_sold") or 0),
            "drops_90": int(m.get("drops_90") or 0),
            "sales_rank": int(m.get("sales_rank") or 0),
            "competitive_fba": fba,
            "fbm_sellers": max(0, tot - fba),
            "total_sellers": tot,
            "is_ungated": "YES" if str(m.get("status") or "").upper() == "UNGATED_READY" else "NO",
        })
        if item:
            seen.add(asin)
            leads.append(item)

    # 2. All qualified candidate_cache backlog rows so the full sourcing pipeline stays populated
    for cc in cc_all:
        asin = str(cc.get("asin") or "").strip().upper()
        if not asin or asin in seen:
            continue
        status = str(cc.get("status") or "").upper()
        if status in ("REJECTED", "IP_BLOCKED", "HAZMAT", "AMAZON_DOMINATED"):
            continue
        title = str(cc.get("title") or "")
        if is_blocked_media_or_heavy(title, str(cc.get("category") or "")):
            continue
        bb = float(cc.get("current_bb") or cc.get("buy_box_price") or 0.0)
        ws = float(cc.get("wholesale_cost") or 0.0)
        if bb < 12.0:
            continue
        pk = extract_pack_qty(title, cc.get("amazon_pack_qty") or 1)
        tot = int(cc.get("num_sellers") or 3)
        fba = int(cc.get("competitive_fba") or (0 if tot >= 3 else 2))
        est_net = float(cc.get("net_profit") or (round(bb * 0.65 - ws, 2) if ws > 0 else round(bb * 0.25, 2)))
        item = sanitize_webhook_lead({
            "asin": asin,
            "title": title,
            "brand": cc.get("brand") or "",
            "pack_count": pk,
            "vendor": cc.get("matched_vendor") or "Unmapped (Needs Catalog Match)",
            "wholesale_cost": ws,
            "landed_bundle_cogs": ws,
            "buy_box_price": bb,
            "net_profit": est_net,
            "monthly_velocity": int(cc.get("monthly_sold") or 0),
            "drops_90": int(cc.get("drops_90") or 0),
            "sales_rank": int(cc.get("sales_rank") or 0),
            "competitive_fba": fba,
            "fbm_sellers": max(0, tot - fba),
            "total_sellers": tot,
            "is_ungated": "YES" if status == "UNGATED_READY" else "NO",
        })
        if item:
            seen.add(asin)
            leads.append(item)

    bci_count = sum(1 for x in leads if "bci" in str(x.get("vendor") or "").lower())
    print(f"[5/5] Syncing {len(leads)} total pipeline leads ({bci_count} BCI) to Google Sheet in 250-row batches...", flush=True)

    chunk_size = 250
    for i in range(0, len(leads), chunk_size):
        chunk = leads[i:i + chunk_size]
        action = "BATCH_UPDATE_LEADS" if i == 0 else "APPEND_LEADS"
        for attempt in range(1, 4):
            try:
                resp = requests.post(webhook_url, json={"action": action, "leads": chunk}, timeout=90, allow_redirects=True)
                print(f"      Batch {i // chunk_size + 1}/{(len(leads) - 1) // chunk_size + 1} ({action}) HTTP {resp.status_code}: {resp.text[:160]}", flush=True)
                break
            except Exception as e:
                print(f"      Batch {i // chunk_size + 1} attempt {attempt} retry: {e}", flush=True)
                time.sleep(3)


if __name__ == "__main__":
    step1_write_clean_guard()
    step2_patch_daemons()
    step3_restart_matcher_daemon()
    step4_recover_and_audit_bci()
    step5_sync_full_google_sheet()
EOF
python3 -u /app/tools/fix_and_sync_all.py | tee -a /app/data/reports/parity_guard.log
