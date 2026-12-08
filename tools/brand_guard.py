import json
import re
import unicodedata
from pathlib import Path
from typing import Dict, Tuple

BLOCKED_PREFIXES = (
    "AMAZON ",
    "PURINA ",
    "HILL'S ",
    "HILLS ",
    "ROYAL CANIN ",
    "SONY ",
    "WARNER ",
    "DISNEY ",
    "MARVEL ",
    "STAR WARS ",
)


def normalize_brand(name: str) -> str:
    """Normalize brand names: strip accents, apostrophes/periods, and collapse whitespace."""
    if not name:
        return ""
    s = unicodedata.normalize("NFKD", str(name)).encode("ascii", "ignore").decode("ascii")
    s = s.upper().strip()
    s = re.sub(r"['’.]", "", s)
    s = re.sub(r"[^A-Z0-9&+\s-]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def load_blocklist(
    volume_path: str = "/app/data/ip_blocklist.json",
    repo_fallback_path: str = "data/ip_blocklist.json",
) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Load structured or legacy list blocklist into (permanent_map, review_map)."""
    path = Path(volume_path) if Path(volume_path).exists() else Path(repo_fallback_path)
    if not path.exists():
        return {}, {}

    raw = json.loads(path.read_text(encoding="utf-8"))
    permanent: Dict[str, str] = {}
    review: Dict[str, str] = {}

    if isinstance(raw, list):
        for item in raw:
            nb = normalize_brand(item)
            if nb:
                permanent[nb] = "Legacy Blocklist Entry"
    elif isinstance(raw, dict):
        for entry in raw.get("brands", []):
            nb = normalize_brand(entry.get("brand", ""))
            if not nb:
                continue
            status = str(entry.get("status", "PERMANENT_BLOCK")).upper()
            reason = str(entry.get("reason", "Restricted Brand"))
            if status == "REVIEW_IF_AUTHORIZED":
                review[nb] = reason
            else:
                permanent[nb] = reason

    return permanent, review


def check_brand_policy(
    brand_field: str,
    permanent: Dict[str, str],
    review: Dict[str, str],
) -> Tuple[str, str]:
    """
    Evaluate an exact product brand field (never a title).
    Returns: ('BLOCK' | 'REVIEW' | 'ALLOW', reason_string)
    """
    nb = normalize_brand(brand_field)
    if not nb:
        return "BLOCK", "Missing / Empty Brand Field"
    if nb in permanent:
        return "BLOCK", permanent[nb]
    if any(nb.startswith(prefix) for prefix in BLOCKED_PREFIXES):
        return "BLOCK", "Blocked Parent / Sub-Brand Prefix"
    if nb in review:
        return "REVIEW", review[nb]
    return "ALLOW", "Approved for Wholesale Sourcing"
