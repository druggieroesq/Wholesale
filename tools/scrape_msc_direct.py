#!/usr/bin/env python3
"""
tools/scrape_msc_direct.py (v3.6 — MPN-First + 15% COGS Guard + SQLite Enqueue + Smart SP-API Hook)
-----------------------------------------------------------------------------------------------------
- Authenticates to MSC Industrial Supply (`mscdirect.com`) using universal `DISTRIBUTOR_USER` and
  `DISTRIBUTOR_PASS` environment variables (with optional `MSC_USER` / `MSC_PASS` fallback).
- Routes Playwright through `RESIDENTIAL_PROXY` (if set) to bypass bot-wall blocks; if unset,
  skips the blocked storefront crawl cleanly (unless `FORCE_NO_PROXY_SCRAPE=1`).
- Policy aligned with v3.3 matcher & v20.86 sheet pusher:
  * UPC is a BONUS (`[HAS UPC]`), NOT a requirement for MSC Direct — rows pass via MPN/SKU (`[ORDER BY MPN]`).
  * Hard `COGS / Buy Box >= 15%` guard routes sub-15% anomalies to `QUARANTINED_PACK_CHECK`.
- Ingest Hygiene: `clean_title()` (`html.unescape()` + shipping-warning strip), 13->12 EAN->UPC normalization,
  and `raw_upc` backfill in SQLite `catalog_ingest_queue`.
- Exports canonical `MSC_Direct_Catalog.csv` and `indexed/msc_direct_normalized.csv/.parquet`
  (no longer writes duplicate `msc_normalized.*`).
- Smart SP-API hook: only triggers `spapi_upc_matcher.py` when UPCs actually exist, then
  `auto_cross_catalog_matcher_daemon.py` and `push_full_backlog_to_sheet.py`.
"""

import argparse
import fcntl
import html
import json
import logging
import os
import re
import sqlite3
import subprocess
