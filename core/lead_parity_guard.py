mkdir -p /app/core
cat << 'EOF' > /app/core/lead_parity_guard.py
import re
from typing import Any, Dict, Optional, Tuple

MEDIA_TITLE_RE = re.compile(
    r"\b(blu-?ray|dvd|4k\s*uhd|ultra\s*hd|box\s*set|complete\s*series|season\s*\d+|feature\s*film|widescreen|soundtrack|vinyl\s*lp)\b",
    re.I,
)
HEAVY_TITLE_RE = re.compile(
    r"\b(50\s*lb|40\s*lb|35\s*lb|30\s*lb|25\s*lb|20\s*lb|15\s*lb|12\s*lb|2\s*cu\s*ft|3\s*cu\s*ft|5\s*gal|potting\s*soil|terrarium|enclosure|stand)\b",
    re.I,
)
SIZE_UNIT_RE = re.compile(
    r"(\d+(?:\.\d+)?)\s*(oz|fl\s*oz|lb|lbs|pound|gal|gallon|qt|quart)\b",
    re.I,
)
PACK_TITLE_RE = re.compile(
    r"(?:(\d{1,2})\s*[- ]*(?:pack|pk|count|ct|pcs|pieces|set|bundle)|pack\s*of\s*(\d{1,2})|set\s*of\s*(\d{1,2}))",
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
    if u_cost <= 0.05 or bb < 13.50:
        return False, "Out-of-bounds unit cost or Buy Box < $13.50", {}

    # 1. Size / Volume parity check (blocks 16oz matching 128oz gallon)
    amz_oz = extract_oz_equivalent(amz_title)
    dist_oz = extract_oz_equivalent(dist_title)
    if amz_oz > 0.0 and dist_oz > 0.0:
        ratio = amz_oz / dist_oz
        if ratio < 0.70 or ratio > 1.40:
            return False, f"Volume/size mismatch ({amz_oz}oz vs {dist_oz}oz)", {}

    # 2. Weight parity check (blocks 4oz trial pouch matching 5lb bag)
    a_wt = float(amz_weight_lb or 0.0)
    d_wt = float(dist_weight_lb or 0.0)
    expected_wt = round(d_wt * pk, 2)
    if a_wt > 10.0 or expected_wt > 10.0:
        return False, f"Exceeds 10lb parcel cap (amz={a_wt}lb, exp={expected_wt}lb)", {}
    if a_wt > 0.25 and expected_wt > 0.25:
        wt_ratio = a_wt / expected_wt
        if wt_ratio < 0.60 or wt_ratio > 1.50:
            return False, f"Weight parity mismatch ({a_wt}lb vs {expected_wt}lb)", {}

    # 3. True multipack landed COGS
    prep_fee = 1.25 if pk >= 2 else 0.0
    landed_cogs = round((u_cost * pk) + prep_fee, 2)
    if landed_cogs >= bb:
        return False, f"Landed COGS ${landed_cogs} >= Buy Box ${bb}", {}

    ref = bb * (float(referral_pct) if referral_pct else 0.15)
    eff_wt = max(a_wt, expected_wt)
    fba = float(fba_fee) if fba_fee and float(fba_fee) > 0 else max(4.25, 4.75 + max(0.0, eff_wt - 1.0) * 0.45, bb * 0.17)
    net_profit = round(bb - ref - fba - landed_cogs, 2)
    roi_pct = round((net_profit / landed_cogs) * 100.0, 1)

    min_net = 2.25 if pk >= 2 else 3.00
    if net_profit < min_net or roi_pct < 20.0 or roi_pct > 350.0:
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
EOF
