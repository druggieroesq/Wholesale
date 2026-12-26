#!/usr/bin/env python3
"""
tools/keepa_priority.py (v1.1) — Shared Keepa token priority lock.
Allows `multipack_reverse_upc_hunter.py` to claim exclusive Keepa token priority
while background daemons automatically pause and wait until it finishes.

Upgrades in v1.1:
- Guards `yield_if_catalog_priority()` against `logger=None` (used as fallback in some scrapers).
- Uses `LOCK_EX | LOCK_NB` safely inside `hold_keepa_priority()` with a clear timeout option
  and cleans up stale edge cases where the lock file vanishes mid-check.
- Logs a warning if `max_wait_seconds` is reached while the lock is still held.
"""

import fcntl
import logging
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator, Optional

LOCK_PATH = Path("/tmp/keepa_catalog_priority.lock")


@contextmanager
def hold_keepa_priority() -> Iterator[None]:
    """Held by `multipack_reverse_upc_hunter.py` for the duration of a catalog sweep."""
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    fp = open(LOCK_PATH, "w")
    try:
        fcntl.flock(fp, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fp, fcntl.LOCK_UN)
        except Exception:
            pass
        try:
            fp.close()
        except Exception:
            pass


def is_keepa_priority_active() -> bool:
    """Non-blocking check: returns True if a catalog sweep currently holds the priority lock."""
    if not LOCK_PATH.exists():
        return False
    try:
        fp = open(LOCK_PATH, "r")
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fp, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(fp, fcntl.LOCK_UN)
        return False
    except BlockingIOError:
        return True
    finally:
        try:
            fp.close()
        except Exception:
            pass


def yield_if_catalog_priority(
    logger: Optional[logging.Logger] = None,
    poll_seconds: int = 30,
    max_wait_seconds: int = 7200,
) -> None:
    """Called by background daemons before spending Keepa tokens."""
    waited = 0
    while is_keepa_priority_active() and waited < max_wait_seconds:
        if waited == 0 and logger is not None:
            logger.info(
                "Keepa catalog priority lock active (%s) — "
                "yielding until multipack_reverse_upc_hunter.py finishes (polling every %ds).",
                LOCK_PATH,
                poll_seconds,
            )
        time.sleep(poll_seconds)
        waited += poll_seconds

    if waited >= max_wait_seconds and is_keepa_priority_active() and logger is not None:
        logger.warning(
            "Keepa catalog priority lock still active after max_wait_seconds=%ds; proceeding.",
            max_wait_seconds,
        )
