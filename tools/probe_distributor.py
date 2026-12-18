#!/usr/bin/env python3
"""
tools/probe_distributor.py
--------------------------
Reusable Playwright & HTTP discovery probe for B2B distributor portals.

Discovers:
  - Real homepage links & common route probes (/login, /account, /catalog, /sitemap.xml, etc.)
  - Login form detection & optional auto-auth (via DISTRIBUTOR_USER / DISTRIBUTOR_PASS)
  - All internal JSON / GraphQL XHR endpoints fired during login & catalog navigation
  - First 350 characters of each unique JSON response to spot price/UPC/SKU keys quickly

Usage:
  python3 tools/probe_distributor.py --url https://www.example.com
  python3 tools/probe_distributor.py --url https://www.example.com --login-path /account --catalog-path /catalog
  python3 tools/probe_distributor.py --url https://www.example.com --user me@co.com --password secret
"""

import argparse
import os
import re
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from playwright.sync_api import sync_playwright

load_dotenv("/app/.env", override=True)

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

COMMON_PATHS = [
    "/login",
    "/signin",
    "/sign-in",
    "/account",
    "/account/login",
    "/buyer-login",
    "/portal",
    "/catalog",
    "/products",
    "/shop",
    "/brands",
    "/categories",
    "/products.json",
    "/robots.txt",
    "/sitemap.xml",
]

IGNORE_URL_PARTS = (
    "google-analytics",
    "googletagmanager",
    "doubleclick",
    "facebook",
    "hotjar",
    "segment",
    "sentry",
    "datadog",
    "intercom",
    "klaviyo",
    "stripe",
    "cloudflare",
    "favicon",
    "manifest.json",
)


def parse_proxy() -> Optional[Dict[str, str]]:
    """Parse RESIDENTIAL_PROXY or PLAYWRIGHT_PROXY into Playwright's proxy dict."""
    raw = (os.getenv("RESIDENTIAL_PROXY") or os.getenv("PLAYWRIGHT_PROXY") or "").strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"http://{raw}"
    parsed = urlparse(raw)
    if not parsed.hostname or not parsed.port:
        return None
    cfg: Dict[str, str] = {"server": f"{parsed.scheme or 'http'}://{parsed.hostname}:{parsed.port}"}
    if parsed.username and parsed.password:
        cfg["username"] = parsed.username
        cfg["password"] = parsed.password
    return cfg


def http_route_probe(base_url: str, proxy_cfg: Optional[Dict[str, str]]) -> None:
    """Perform fast HTTP checks on the root URL and common B2B portal routes."""
    print(f"\n=== [1] HTTP ROUTE PROBE: {base_url} ===")
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    if proxy_cfg:
        raw_proxy = os.getenv("RESIDENTIAL_PROXY") or os.getenv("PLAYWRIGHT_PROXY") or ""
        if "://" not in raw_proxy:
            raw_proxy = f"http://{raw_proxy}"
        session.proxies.update({"http": raw_proxy, "https": raw_proxy})

    try:
        r = session.get(base_url, timeout=15, allow_redirects=True)
        print(f"ROOT: HTTP {r.status_code} | Final URL: {r.url} | CT: {r.headers.get('content-type')}")
        soup = BeautifulSoup(r.text, "html.parser")
        print(f"Title: {soup.title.string.strip() if soup.title and soup.title.string else 'NONE'}")

        links = sorted({urljoin(r.url, a["href"]).split("#")[0] for a in soup.find_all("a", href=True)})
        interesting = [u for u in links if urlparse(u).netloc == urlparse(r.url).netloc]
        print(f"\nHomepage same-domain links (showing up to 25 of {len(interesting)}):")
        for lnk in interesting[:25]:
            print(f"  {lnk}")
    except Exception as exc:
        print(f"ROOT ERROR: {exc}")

    print("\nCommon route status codes:")
    for path in COMMON_PATHS:
        try:
            pr = session.get(base_url + path, timeout=8, allow_redirects=False)
            loc = f" -> {pr.headers.get('location')}" if pr.headers.get("location") else ""
            if pr.status_code < 404:
                print(f"  [HIT] {path:18s} HTTP {pr.status_code}{loc}")
            else:
                print(f"        {path:18s} HTTP {pr.status_code}")
        except Exception as exc:
            print(f"        {path:18s} ERR ({exc})")


def playwright_network_probe(
    base_url: str,
    login_path: str,
    catalog_path: str,
    user: str,
    password: str,
    proxy_cfg: Optional[Dict[str, str]],
) -> None:
    """Launch headless Chromium to intercept JSON/API/GraphQL endpoints during navigation."""
    print("\n=== [2] PLAYWRIGHT NETWORK & API PROBE ===")
    seen_endpoints: Set[str] = set()
    captured: List[Tuple[int, str, str, str]] = []

    def _on_response(resp) -> None:
        url = resp.url
        if any(bad in url.lower() for bad in IGNORE_URL_PARTS):
            return
        ct = (resp.headers.get("content-type") or "").lower()
        if "json" not in ct and "/api/" not in url.lower() and "graphql" not in url.lower():
            return
        key = f"{resp.status}:{url.split('?')[0]}"
        if key in seen_endpoints:
            return
        seen_endpoints.add(key)
        snippet = ""
        try:
            if "json" in ct and resp.status == 200:
                snippet = re.sub(r"\s+", " ", resp.text())[:350]
        except Exception:
            snippet = "<unreadable>"
        captured.append((resp.status, resp.request.method, url, snippet))

    with sync_playwright() as p:
        launch_kwargs: Dict[str, object] = {
            "headless": True,
            "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-http2"],
        }
        if proxy_cfg:
            launch_kwargs["proxy"] = proxy_cfg
        browser = p.chromium.launch(**launch_kwargs)
        ctx = browser.new_context(
            user_agent=USER_AGENT,
            viewport={"width": 1366, "height": 900},
            ignore_https_errors=True,
        )
        page = ctx.new_page()
        page.on("response", _on_response)

        if login_path:
            login_url = urljoin(base_url, login_path)
            print(f"\nOpening login route: {login_url}")
            page.goto(login_url, timeout=25000, wait_until="domcontentloaded")
            page.wait_for_timeout(1500)
            print(f"Landed on: {page.url} | Title: {page.title()}")
            if user and password:
                email_el = page.locator("input[type='email'], input[name*='email' i], input[name*='user' i]").first
                pass_el = page.locator("input[type='password']").first
                if email_el.count() > 0 and pass_el.count() > 0:
                    email_el.fill(user)
                    pass_el.fill(password)
                    pass_el.press("Enter")
                    page.wait_for_timeout(4000)
                    print(f"After login: {page.url} | Title: {page.title()}")
                else:
                    print(f"[WARN] Login inputs not found (email={email_el.count()}, pass={pass_el.count()})")

        cat_url = urljoin(base_url, catalog_path)
        print(f"\nOpening catalog route: {cat_url}")
        resp = page.goto(cat_url, timeout=30000, wait_until="domcontentloaded")
        page.wait_for_timeout(3000)
        print(f"Catalog HTTP {resp.status if resp else 'None'} | Landed on: {page.url} | Title: {page.title()}")

        if page.evaluate("() => !!document.getElementById('__NEXT_DATA__')"):
            print("[INFO] Detected Next.js __NEXT_DATA__ payload embedded in page HTML.")

        browser.close()

    print(f"\n=== [3] CAPTURED JSON / API ENDPOINTS ({len(captured)}) ===")
    if not captured:
        print("  (None captured — site may be pure SSR HTML or require scrolling/search to trigger XHR.)")
    for status, method, url, snippet in captured:
        print(f"\n  [{status}] {method} {url}")
        if snippet:
            print(f"       -> {snippet}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Reusable Playwright network/API discovery probe")
    parser.add_argument("--url", required=True, help="Base URL, e.g. https://www.mscdirect.com")
    parser.add_argument("--login-path", default="", help="Optional login path, e.g. /account or /login")
    parser.add_argument("--catalog-path", default="/catalog", help="Catalog or search path to visit")
    parser.add_argument("--user", default=os.getenv("DISTRIBUTOR_USER", ""), help="Login email/username")
    parser.add_argument("--password", default=os.getenv("DISTRIBUTOR_PASS", ""), help="Login password")
    args = parser.parse_args()

    base = args.url.strip().rstrip("/")
    proxy_cfg = parse_proxy()
    if proxy_cfg:
        print(f"[INFO] Using proxy: {proxy_cfg['server']}")

    http_route_probe(base, proxy_cfg)
    playwright_network_probe(base, args.login_path, args.catalog_path, args.user, args.password, proxy_cfg)


if __name__ == "__main__":
    main()
