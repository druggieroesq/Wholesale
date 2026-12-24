#!/usr/bin/env python3
"""
tools/keepa_priority.py — Shared Keepa token priority lock.
Allows `multipack_reverse_upc_hunter.py` to claim exclusive Keepa token priority
while background daemons automatically pause and wait until it finishes.
"""

import fcntl
import logging
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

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
        fp.close()


def is_keepa_priority_active() -> bool:
    """Non-blocking check: returns True if a catalog sweep currently holds the priority lock."""
    if not LOCK_PATH.exists():
        return False
    fp = open(LOCK_PATH, "r")
    try:
        fcntl.flock(fp, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(fp, fcntl.LOCK_UN)
        return False
    except BlockingIOError:
        return True
    finally:
        fp.close()


def yield_if_catalog_priority(
    logger: logging.Logger,
    poll_seconds: int = 30,
    max_wait_seconds: int = 7200,
) -> None:
    """Called by background daemons before spending Keepa tokens."""
    waited = 0
    while is_keepa_priority_active() and waited < max_wait_seconds:
        if waited == 0:
            logger.info(
                "Keepa catalog priority lock active (/tmp/keepa_catalog_priority.lock) — "
                f"yielding until multipack_reverse_upc_hunter.py finishes (polling every {poll_seconds}s)."
            )
        time.sleep(poll_seconds)
        waited += poll_seconds
