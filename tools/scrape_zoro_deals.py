#!/usr/bin/env python3
"""
Zoro Public Guest-Price Scraper (Lowered ROI Floor to Account for Guest List Prices)
- Scrapes Zoro's public guest prices without requiring login/cookies.
- Uses a lowered --min-roi (default 5.0%) and --min-monthly-profit (default $350/mo)
  specifically for Zoro so SKUs that clear 15%+ ROI after your logged-in Reseller Program
  discount or 10-20% promo code are captured cleanly.
- Uses SCRAPE_API_KEY (e.g. Scrape.do free tier) when set so Railway's cloud IP never hits
  Akamai/DataDome 403s, or falls back to direct requests.
"""

import argparse
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Dict, List, Optional
import urllib.parse
import requests

WEBHOOK_URL = os.getenv(
    "WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbwwRsM3DWfYtE0D_Tr6cmayvo-twV8gXMLo0MzT8bvqbqsIRFbWIJpoQRW7TzDcxR9Y/exec",
)
KEEPA_API_KEY = os.getenv("KEEPA_API_KEY", "").strip()
SCRAPE_API_KEY = os.getenv("SCRAPE_API_
