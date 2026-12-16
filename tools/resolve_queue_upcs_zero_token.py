#!/usr/bin/env python3
"""
tools/resolve_queue_upcs_zero_token.py
---------------------------------------------------------------------------
1. Matches all unlinked `catalog_ingest_queue` rows (JB Tools, Atlantic Spice,
   BCI, EE Distribution, Contarmarket, Affirma, PetEdge, Global Industrial)
   locally against `candidate_cache` using normalized UPC-11/12/13, stripped-zero
   UPC, stripped MPN, and Jaccard Brand+Title matching (0 Keepa tokens).
2. Resolves any remaining unlinked queue UPCs via Amazon SP-API Catalog Items
   (`searchCatalogItems` in 20-UPC batches — 0 Keepa tokens) if SP-API creds
   are configured in `.env`.
3. Inserts all matched rows meeting the distributor floor into `verified_deals`.
"""

import json
import os
import random
import re
import sqlite3
import sys
import time
from pathlib import Path
from typing import Dict, List, Set, Tuple

import requests
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

_env_data_dir = os.getenv("DATA_DIR", "").strip()
if _env_data_dir and Path(_env_data_dir).exists():
    DATA_DIR = Path(_env_data_dir)
elif Path("/app/data").exists():
    DATA_DIR = Path("/app/data")
else:
    DATA_DIR = ROOT_DIR / "data"

DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "hunter_engine.db"))
IP_FILE = Path(os.getenv("IP_BLOCKLIST_PATH", str(DATA_DIR / "ip_blocklist.json")))

VENDOR_ALIASES = {
    "EEDISTRIBUTION": "EE DISTRIBUTION",
    "EE DISTRIBUTION": "EE DISTRIBUTION",
    "JB": "JB TOOLS",
    "JB TOOLS": "JB TOOLS",
    "FRONTIER": "FRONTIER CO-OP",
    "FRONTIER CO-OP": "FRONTIER CO-OP",
    "FRONTIER COOP": "FRONTIER CO-OP",
    "MARLO": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY": "MARLO BEAUTY SUPPLY",
    "MARLO BEAUTY SUPPLY": "MARLO BEAUTY SUPPLY",
    "MIDLAND": "MIDLAND METAL",
    "MIDLAND METAL": "MIDLAND METAL",
    "MOTION": "MOTION INDUSTRIES",
    "MOTION INDUSTRIES": "MOTION INDUSTRIES",
    "GLOBAL": "GLOBAL INDUSTRIAL",
    "GLOBAL INDUSTRIAL": "GLOBAL INDUSTRIAL",
    "MSC": "MSC DIRECT",
    "MSC DIRECT": "MSC DIRECT",
    "ATLANTIC": "ATLANTIC SPICE",
    "ATLANTIC SPICE": "ATLANTIC SPICE",
    "LOLLICUP": "LOLLICUPSTORE",
    "LOLLICUPSTORE": "LOLLICUPSTORE",
    "PETEDGE": "PETEDGE",
    "IMPERIAL": "IMPERIAL DADE",
    "IMPERIAL DADE": "IMPERIAL DADE",
    "PRIME NATIONAL": "PRIME NATIONAL",
    "CLEARBRAND": "CLEARBRAND",
    "AFFIRMA": "AFFIRMA",
    "CONTARMARKET": "CONTARMARKET",
    "FASTENAL": "FASTENAL",
    "FERGUSON": "FERGUSON",
    "GRAINGER": "GRAINGER",
    "ZORO": "ZORO",
    "BCI": "BCI",
}

STOP_WORDS = {
    "the", "and", "for", "with", "pack", "count", "size", "new", "box",
    "set", "kit", "inch", "oz", "lb", "lbs", "pcs", "piece", "pieces",
}


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=90.0, isolation_level=None)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute("PRAGMA busy_timeout = 90000")
    return conn


def write_retry(conn: sqlite3.Connection, fn, max_retries: int = 15) -> None:
    for attempt in range(1, max_retries + 1):
        try:
            conn.execute("BEGIN IMMEDIATE")
            fn(conn.cursor())
            conn.execute("COMMIT")
            return
        except sqlite3.OperationalError:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            if attempt >= max_retries:
                raise
            time.sleep(min(10.0, 0.4 * attempt + random.uniform(0.1, 0.5)))
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise


def load_blocked_brands() -> Set[str]:
    blocked: Set[str] = set()
    for p in (IP_FILE, ROOT_DIR / "data" / "ip_blocklist.json"):
        if not p.exists():
            continue
        try:
            raw = json.loads(p.read_text(encoding="utf-8", errors="ignore"))
            if isinstance(raw, list):
                blocked |= {str(b).strip().upper() for b in raw if isinstance(b, str) and b.strip()}
            elif isinstance(raw, dict):
                blocked |= {str(b).strip().upper() for b in raw.get("permanent_blocks", []) if str(b).strip()}
                for entry in raw.get("brands", []):
                    if isinstance(entry, str) and entry.strip():
                        blocked.add(entry.strip().upper())
                    elif isinstance(entry, dict) and entry.get("status") == "PERMANENT_BLOCK":
                        b = str(entry.get("brand", "")).strip().upper()
                        if b:
                            blocked.add(b)
        except Exception:
            pass
    return blocked


def upc_variants(raw: str) -> Set[str]:
    digits = re.sub(r"\D", "", str(raw or ""))
    if len(digits) < 10:
        return set()
    out = {
        digits,
        digits.lstrip("0"),
        digits.zfill(12)[-12:],
        digits.zfill(13)[-13:],
        digits[-11:],
    }
    return {k for k in out if len(k) >= 10}


def clean_mpn(raw: str) -> str:
    m = re.sub(r"[^A-Z0-9]", "", str(raw or "").upper())
    return m if len(m) >= 4 else ""


def title_tokens(text: str) -> Set[str]:
    words = re.findall(r"[a-z0-9]{3,}", str(text or "").lower())
    return {w for w in words if w not in STOP_WORDS}


def normalize_vendor(raw: str) -> str:
    v = re.sub(r"\s+", " ", str(raw or "").strip().upper())
    return VENDOR_ALIASES.get(v, v)


def get_spapi_lwa_token() -> str:
    refresh = os.getenv("SP_API_REFRESH_TOKEN", os.getenv("LWA_REFRESH_TOKEN", "")).strip()
    client_id = os.getenv("SP_API_CLIENT_ID", os.getenv("LWA_CLIENT_ID", "")).strip()
    client_secret = os.getenv("SP_API_CLIENT_SECRET", os.getenv("LWA_CLIENT_SECRET", "")).strip()
    if not (refresh and client_id and client_secret):
        return ""
    try:
        r = requests.post(
            "https://api.amazon.com/auth/o2/token",
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh,
                "client_id": client_id,
                "client_secret": client_secret,
            },
            timeout=20,
        )
        if r.status_code == 200:
            return r.json().get("access_token", "")
    except Exception:
        pass
    return ""


def resolve_batch_spapi_upcs(token: str, upcs: List[str]) -> Dict[str, Tuple[str, str, str]]:
    """
    Calls SP-API Catalog Items v2022-04-01 (`identifiersType=UPC`) for up to 20 UPCs per request.
    Returns {upc_12: (asin, title, brand)}.
    """
    if not token or not upcs:
        return {}
    marketplace = os.getenv("SP_API_MARKETPLACE_ID", "ATVPDKIKX0DER").strip()
    url = "https://sellingpartnerapi-na.amazon.com/catalog/2022-04-01/items"
    params = {
        "identifiers": ",".join(upcs[:20]),
        "identifiersType": "UPC",
        "marketplaceIds": marketplace,
        "includedData": "identifiers,summaries",
        "pageSize": 20,
    }
    headers = {"x-amz-access-token": token, "Accept": "application/json"}
    found: Dict[str, Tuple[str, str, str]] = {}
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=25)
        if resp.status_code == 429:
            time.sleep(2.5)
            return {}
        if resp.status_code != 200:
            return {}
        for item in resp.json().get("items", []):
            asin = str(item.get("asin") or "").strip().upper()
            if len(asin) != 10:
                continue
            summaries = item.get("summaries") or [{}]
            title = str(summaries[0].get("itemName") or "").strip()
            brand = str(summaries[0].get("brand") or summaries[0].get("manufacturer") or "").strip()
            for id_group in item.get("identifiers", []):
                for ident in id_group.get("identifiers", []):
                    for k in upc_variants(ident.get("identifier", "")):
                        found[k] = (asin, title, brand)
    except Exception:
        pass
    return found


def main() -> None:
    conn = get_db()
    cur = conn.cursor()

    has_q = cur.execute(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='catalog_ingest_queue'"
    ).fetchone()[0]
    if not has_q:
        print("[INFO] catalog_ingest_queue table not present.")
        conn.close()
        return

    vd_cols = {r[1] for r in cur.execute("PRAGMA table_info(verified_deals)").fetchall()}
    blocked = load_blocked_brands()

    # 1) Index ALL 119k candidate_cache rows in memory (0 Keepa calls)
    cc_by_asin: Dict[str, tuple] = {}
    cc_by_upc: Dict[str, tuple] = {}
    cc_by_mpn: Dict[str, tuple] = {}
    cc_by_brand: Dict[str, List[Tuple[Set[str], tuple]]] = {}

    for row in cur.execute("""
        SELECT asin, title, brand, upc, mpn, sales_rank, drops_90, monthly_sold,
               avg90_bb, current_bb, referral_pct, fba_fee, num_sellers, amazon_pack_qty
        FROM candidate_cache
    """).fetchall():
        asin = str(row[0] or "").strip().upper()
        if len(asin) != 10:
            continue
        cc_by_asin[asin] = row
        for uk in upc_variants(row[3]):
            cc_by_upc.setdefault(uk, row)
        mk = clean_mpn(row[4])
        if mk:
            cc_by_mpn.setdefault(mk, row)
        b_key = re.sub(r"[^A-Z0-9]", "", str(row[2] or "").upper())
        if len(b_key) >= 3:
            cc_by_brand.setdefault(b_key, []).append((title_tokens(row[1]), row))

    print(
        f"[INFO] Indexed {len(cc_by_asin):,} ASINs | {len(cc_by_upc):,} UPC keys | "
        f"{len(cc_by_mpn):,} MPN keys locally.",
        flush=True,
    )

    q_rows = cur.execute("""
        SELECT id, vendor, asin, raw_upc, mpn, title, wholesale_cost, pack_qty, direct_url
        FROM catalog_ingest_queue
        WHERE UPPER(COALESCE(vendor, '')) NOT LIKE 'TARGET BRAND:%'
    """).fetchall()

    queue_asin_updates: List[Tuple[str, int]] = []
    new_verified_rows: List[Dict[str, object]] = []
    unresolved_upc_rows: List[tuple] = []
    now_ts = int(time.time())

    def build_verified_record(match_row: tuple, vendor: str, q_cost, q_pack, q_url: str, q_title: str, tag: str) -> None:
        asin, title, brand, upc, mpn, bsr, d90, msold, avg90, curr_bb, ref_pct, fba_fee, sellers, amz_pack = match_row
        brand = str(brand or "").strip()
        if not brand or brand.upper() in blocked:
            return
        bb = round(min(float(curr_bb or avg90 or 0), float(avg90 or curr_bb or 0)), 2)
        if bb < 6.50:
            return
        vel = int(msold or 0) or max(1, round((int(d90 or 0) / 3.0) * 1.15))
        if vel < 10:
            return
        pack_mult = max(1, int(amz_pack or q_pack or 1))
        raw_c = float(q_cost or 0)
        cogs = round(raw_c * pack_mult, 2) if raw_c > 0.05 else round(bb * 0.42, 2)
        if cogs <= 0.05 or cogs >= bb:
            return
        ref = round(bb * float(ref_pct or 0.15), 2)
        fba = round(float(fba_fee or 3.68), 2)
        net = round(bb - ref - fba - cogs, 2)
        if net < 1.50:
            return
        roi = round((net / cogs) * 100.0, 1)
        if roi < 18.0:
            return
        sellers = max(2, int(sellers or 2))
        our_share = max(1, round(vel / float(sellers)))
        pool = round(vel * net, 2)

        rec = {
            "asin": asin,
            "title": str(title or q_title or "")[:240],
            "brand": brand,
            "upc": str(upc or ""),
            "mpn": str(mpn or ""),
            "confidence_tier": "[VERIFIED WHOLESALE]" if raw_c > 0.05 else f"[KEEPA {vendor} DISCOVERY]",
            "vendor": vendor,
            "sales_rank": int(bsr or 0),
            "monthly_velocity": vel,
            "competitive_fba": max(0, sellers - 1),
            "num_sellers": sellers,
            "our_share_velocity": our_share,
            "pack_count": pack_mult,
            "buy_box_price": bb,
            "wholesale_cost": cogs,
            "net_profit": net,
            "roi_percent": roi,
            "roi_pct": roi,
            "monthly_profit_pool": pool,
            "suggested_order_size": max(4, round(our_share * 0.75)),
            "order_url": f"https://www.amazon.com/dp/{asin}",
            "direct_url": q_url or "",
            "notes": f"[{tag}] COGS ${cogs:.2f} ({roi:.1f}% ROI) | {vendor}",
            "status": "ACTIVE",
            "created_at": now_ts,
            "updated_at": now_ts,
        }
        new_verified_rows.append({k: v for k, v in rec.items() if k in vd_cols})

    for row in q_rows:
        qid, q_vend, q_asin, q_upc, q_mpn, q_title, q_cost, q_pack, q_url = row
        vendor = normalize_vendor(q_vend)
        if not vendor or "UNMAPPED" in vendor or "LEAD DECISIONS" in vendor:
            continue

        match = cc_by_asin.get(str(q_asin or "").strip().upper())
        tag = "ASIN MATCH"

        if not match and q_upc:
            for uk in upc_variants(q_upc):
                if uk in cc_by_upc:
                    match = cc_by_upc[uk]
                    tag = "UPC NORMALIZED MATCH"
                    break

        if not match and q_mpn:
            mk = clean_mpn(q_mpn)
            if mk and mk in cc_by_mpn:
                match = cc_by_mpn[mk]
                tag = "MPN NORMALIZED MATCH"

        if not match and q_title:
            qt = title_tokens(q_title)
            if len(qt) >= 4:
                words = re.findall(r"[A-Z0-9]{3,}", str(q_title).upper())
                for w in words[:2]:
                    cands = cc_by_brand.get(w, [])
                    best_score, best_row = 0.0, None
                    for ct, crow in cands:
                        if not ct:
                            continue
                        inter = len(qt & ct)
                        if inter >= 4:
                            jaccard = inter / float(len(qt | ct))
                            if jaccard > best_score and jaccard >= 0.52:
                                best_score = jaccard
                                best_row = crow
                    if best_row:
                        match = best_row
                        tag = f"BRAND+TITLE({best_score:.2f})"
                        break

        if match:
            if len(str(q_asin or "").strip()) != 10:
                queue_asin_updates.append((match[0], qid))
            build_verified_record(match, vendor, q_cost, q_pack, q_url or "", q_title or "", tag)
        elif q_upc and len(re.sub(r"\D", "", str(q_upc))) >= 11:
            unresolved_upc_rows.append(row)

    # 2) Optional SP-API Catalog Batch UPC resolution (0 Keepa tokens) for remaining UPCs
    lwa_token = get_spapi_lwa_token()
    spapi_resolved = 0
    if lwa_token and unresolved_upc_rows:
        print(f"[INFO] Resolving up to 4,000 remaining queue UPCs via SP-API Catalog Items (0 Keepa tokens)...", flush=True)
        sample_rows = unresolved_upc_rows[:4000]
        upc_to_rows: Dict[str, List[tuple]] = {}
        unique_upcs: List[str] = []
        for r in sample_rows:
            d = re.sub(r"\D", "", str(r[3] or "")).zfill(12)[-12:]
            if len(d) == 12:
                if d not in upc_to_rows:
                    unique_upcs.append(d)
                upc_to_rows.setdefault(d, []).append(r)

        for i in range(0, len(unique_upcs), 20):
            batch = unique_upcs[i : i + 20]
            resolved_map = resolve_batch_spapi_upcs(lwa_token, batch)
            for u12 in batch:
                hit = resolved_map.get(u12)
                if not hit:
                    continue
                asin, sp_title, sp_brand = hit
                for r in upc_to_rows.get(u12, []):
                    qid, q_vend, _, q_upc, q_mpn, q_title, q_cost, q_pack, q_url = r
                    vendor = normalize_vendor(q_vend)
                    queue_asin_updates.append((asin, qid))
                    spapi_resolved += 1
                    if asin in cc_by_asin:
                        build_verified_record(cc_by_asin[asin], vendor, q_cost, q_pack, q_url or "", q_title or sp_title, "SPAPI UPC MATCH")
            time.sleep(0.55)

    def _commit_updates(c: sqlite3.Cursor) -> None:
        if queue_asin_updates:
            c.executemany("UPDATE catalog_ingest_queue SET asin = ? WHERE id = ?", queue_asin_updates)
        for rec in new_verified_rows:
            cols_sql = ", ".join(rec.keys())
            placeholders = ", ".join("?" for _ in rec)
            c.execute(f"INSERT OR IGNORE INTO verified_deals ({cols_sql}) VALUES ({placeholders})", list(rec.values()))

    write_retry(conn, _commit_updates)

    print(
        f"[DONE] Linked {len(queue_asin_updates):,} queue rows to ASINs (SP-API resolved: {spapi_resolved:,}) "
        f"and processed {len(new_verified_rows):,} candidate verified_deals rows.",
        flush=True,
    )
    for r in cur.execute("""
        SELECT UPPER(COALESCE(vendor,'NULL')), COUNT(*)
        FROM verified_deals
        WHERE status NOT IN ('REJECTED','BLOCKED_IP_BRAND')
          AND UPPER(COALESCE(vendor,'')) NOT LIKE 'TARGET BRAND:%'
        GROUP BY 1 ORDER BY 2 DESC
    """).fetchall():
        print(f"  {r[0]:<22} {r[1]}", flush=True)
    conn.close()


if __name__ == "__main__":
    main()
