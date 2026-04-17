"""
Noodlemagazine scraper (Playwright + HTML).

Same Airtable + MongoDB pipeline as eporner_scraper.py / tnaflix_scraper.py.

Search uses **client_name** only (not Airtable search_terms). For each client we open a
**headless** browser by default (``--headed`` for a visible window), load ``/video/<client_name>``, wait on the results grid,
**dwell** a few seconds so Cloudflare can settle, then keep only ``/watch/...`` URLs whose
card text contains the **client name** (case-insensitive substring).

Each client gets a **fresh browser** that is closed before the next client; **10 seconds**
between clients (configurable).

Contact email on new MongoDB rows: NOODLE_SITE_EMAIL below.

Requires: AIRTABLE_API_KEY, MONGO_URI in .env; playwright browsers installed
(`playwright install chromium`).

Batching: ``--client-offset`` and ``--client-limit`` for slices of active clients.
Default **headless**; use ``--headed`` for a visible window (e.g. Cloudflare debugging).
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import time
from urllib.parse import quote_plus

from bs4 import BeautifulSoup
from playwright.sync_api import Page, sync_playwright

from airtable_clients import fetch_airtable_records, get_active_clients
from .tnaflix_scraper import get_mongo_collection, upsert_links

NOODLE_SITE_EMAIL = "abuse@noodlemagazine.com"
NOODLE_BASE_URL = "https://noodlemagazine.com"

PAGE_LOAD_ATTEMPTS = 2
SELECTOR_TIMEOUT_FIRST_MS = 28_000
SELECTOR_TIMEOUT_RETRY_MS = 45_000
GOTO_TIMEOUT_MS = 60_000

# After results load: pause before parsing (headed browser / Cloudflare).
POST_LOAD_DWELL_SECONDS = 20.0
# After closing the browser for a client, wait before starting the next.
BETWEEN_CLIENTS_SLEEP_SECONDS = 10.0

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def _search_url(query: str) -> str:
    return f"{NOODLE_BASE_URL}/video/{quote_plus(query)}"


def _is_bad_serp(html: str) -> bool:
    """Cloudflare interstitial or obvious empty/error SERP — do not burn long retries."""
    if not html:
        return True
    head = html[:16_000].lower()
    if "just a moment" in head:
        return True
    if "cf-challenge" in head or "challenge-platform" in head:
        return True
    if "enable javascript" in head and "noscript" in head:
        return True
    if re.search(
        r"\b(no videos?|no results?|nothing found|0\s+videos?)\b", head, re.I
    ):
        return True
    return False


def _looks_like_empty_grid(html: str) -> bool:
    soup = BeautifulSoup(html, "lxml")
    if soup.select("div.item"):
        return False
    if soup.select('a.item_link[href^="/watch/"]'):
        return False
    return True


def scrape_client_name(
    page: Page,
    client_name: str,
    *,
    post_load_dwell_sec: float = POST_LOAD_DWELL_SECONDS,
) -> list[str]:
    """
    Load ``/video/<client_name>``, wait for grid, dwell, then return /watch/ URLs whose
    card text contains ``client_name`` (substring, case-insensitive).
    """
    url = _search_url(client_name)
    print(f'  [playwright] GET {url}')

    for attempt in range(1, PAGE_LOAD_ATTEMPTS + 1):
        timeout_ms = (
            SELECTOR_TIMEOUT_FIRST_MS
            if attempt == 1
            else SELECTOR_TIMEOUT_RETRY_MS
        )
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=GOTO_TIMEOUT_MS)
            html = page.content()
            if _is_bad_serp(html):
                print(
                    "  [!] Bad SERP (Cloudflare / block / empty message); skipping client."
                )
                return []

            page.wait_for_selector(
                'a[href^="/watch/"]',
                timeout=timeout_ms,
                state="attached",
            )
            break
        except Exception as e:
            print(f"  [attempt {attempt}/{PAGE_LOAD_ATTEMPTS}] {e}")
            try:
                html = page.content()
                if _is_bad_serp(html):
                    print(
                        "  [!] Bad SERP after failure; skipping retries for this client."
                    )
                    return []
                if _looks_like_empty_grid(html):
                    print(
                        "  [!] Empty grid after failure; skipping retries for this client."
                    )
                    return []
            except Exception:
                pass
            if attempt == PAGE_LOAD_ATTEMPTS:
                print("  [!] Page load or selector failed; skipping client.")
                return []
            time.sleep(3 * attempt)

    print(
        f"  [playwright] Dwell {post_load_dwell_sec:.0f}s after load (browser stays open)…"
    )
    time.sleep(post_load_dwell_sec)

    html = page.content()
    if _is_bad_serp(html):
        print("  [!] Bad SERP after dwell; skipping client.")
        return []

    soup = BeautifulSoup(html, "lxml")
    name_l = client_name.lower()
    all_rows: list[tuple[str, str]] = []
    for div in soup.select("div.item"):
        a = div.select_one('a.item_link[href^="/watch/"]')
        if not a or not a.get("href"):
            continue
        href = a["href"]
        full = href if href.startswith("http") else f"{NOODLE_BASE_URL}{href}"
        item_text = " ".join(div.get_text().split())
        all_rows.append((full, item_text))

    out = [u for u, t in all_rows if name_l in t.lower()]
    print(
        f"  [playwright] {len(all_rows)} on page, {len(out)} matched client name in card text"
    )
    return out


def _default_output_paths(
    client_offset: int, client_limit: int | None
) -> tuple[str, str]:
    if client_offset == 0 and client_limit is None:
        return "noodlemagazine_results.csv", "noodlemagazine_results.json"
    lim = client_limit if client_limit is not None else "all"
    base = f"noodlemagazine_results_offset_{client_offset}_limit_{lim}"
    return f"{base}.csv", f"{base}.json"


def run(
    client_offset: int = 0,
    client_limit: int | None = None,
    output_csv: str | None = None,
    output_json: str | None = None,
    headless: bool = True,
    post_load_dwell_sec: float = POST_LOAD_DWELL_SECONDS,
    between_clients_sec: float = BETWEEN_CLIENTS_SLEEP_SECONDS,
) -> None:
    print("=" * 60)
    print("Noodlemagazine Scraper — Airtable + MongoDB (client name search)")
    print("=" * 60)

    print("\n[1/4] Fetching records from Airtable...")
    records = fetch_airtable_records()
    print(f"      {len(records)} total records fetched.")

    print("\n[2/4] Filtering active clients...")
    all_clients = get_active_clients(records)
    print(f"      {len(all_clients)} active client(s) before chunking.")

    end = None if client_limit is None else client_offset + client_limit
    clients = all_clients[client_offset:end]
    if client_offset or client_limit is not None:
        print(
            f"      Chunk: offset={client_offset}, limit={client_limit!s} "
            f"→ {len(clients)} client(s) in this run."
        )
    else:
        print(f"      {len(clients)} active client(s) to process.")

    csv_path, json_path = _default_output_paths(client_offset, client_limit)
    if output_csv:
        csv_path = output_csv
    if output_json:
        json_path = output_json

    mode = "headless" if headless else "headed (visible window)"
    print(f"\n      Browser mode: {mode}")
    print(
        f"      Dwell after load: {post_load_dwell_sec:.0f}s | "
        f"Pause between clients: {between_clients_sec:.0f}s"
    )

    print("\n[3/4] Connecting to MongoDB + Playwright...")
    collection = get_mongo_collection()

    csv_rows: list[dict[str, str]] = []
    total_inserted = 0

    with sync_playwright() as p:
        for idx, client in enumerate(clients):
            name = client["client_name"]
            print(f"\n{'─' * 60}")
            print(f"CLIENT {idx + 1}/{len(clients)}: {name}")
            print(f'  ▸ Search query: client name only → "{name}"')

            browser = p.chromium.launch(
                headless=headless,
                args=["--disable-blink-features=AutomationControlled"],
            )
            try:
                ctx = browser.new_context(user_agent=USER_AGENT, locale="en-US")
                page = ctx.new_page()
                urls = scrape_client_name(
                    page,
                    name,
                    post_load_dwell_sec=post_load_dwell_sec,
                )
                print(f"  ▸ {len(urls)} URL(s) kept for this client")

                client_total_inserted = 0
                if urls:
                    inserted = upsert_links(
                        collection,
                        client,
                        urls,
                        site_email=NOODLE_SITE_EMAIL,
                    )
                    client_total_inserted = inserted
                    print(
                        f"  ▸ MongoDB: {inserted} new, "
                        f"{len(urls) - inserted} already existed"
                    )

                total_inserted += client_total_inserted
                deduped = list(dict.fromkeys(urls))
                print(
                    f"\n  Total for {name}: {len(deduped)} unique URL(s), "
                    f"{client_total_inserted} new in DB"
                )
                csv_rows.append({"Client": name, "Links": "\n".join(deduped)})
            finally:
                browser.close()
                print("  [playwright] Browser closed.")

            if idx < len(clients) - 1:
                print(
                    f"\n  … Waiting {between_clients_sec:.0f}s before next client…"
                )
                time.sleep(between_clients_sec)

    print(f"\n{'─' * 60}")
    print("[4/4] Writing CSV output...")

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["Client", "Links"])
        writer.writeheader()
        writer.writerows(csv_rows)
    print(f"      Saved to {csv_path}")

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(csv_rows, f, indent=2, ensure_ascii=False)
    print(f"      Saved to {json_path}")

    print(
        f"\nDone. {len(clients)} client(s) in this run, "
        f"{total_inserted} new MongoDB doc(s)."
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Noodlemagazine scraper: search by client name only (Airtable + MongoDB)."
    )
    parser.add_argument(
        "--client-offset",
        type=int,
        default=0,
        metavar="N",
        help="Skip the first N active clients (batching / sharding).",
    )
    parser.add_argument(
        "--client-limit",
        type=int,
        default=None,
        metavar="N",
        help="Process at most N active clients after the offset (default: all remaining).",
    )
    parser.add_argument(
        "--output-csv",
        type=str,
        default=None,
        help="Output CSV path (default: noodlemagazine_results.csv or chunk-specific name).",
    )
    parser.add_argument(
        "--output-json",
        type=str,
        default=None,
        help="Output JSON path (default: matches CSV basename with .json).",
    )
    parser.add_argument(
        "--headed",
        action="store_true",
        help="Show Chromium window (default: headless).",
    )
    parser.add_argument(
        "--dwell-seconds",
        type=float,
        default=POST_LOAD_DWELL_SECONDS,
        metavar="SEC",
        help=f"Seconds to keep the page open after results load before parsing (default: {POST_LOAD_DWELL_SECONDS:.0f}).",
    )
    parser.add_argument(
        "--between-clients-seconds",
        type=float,
        default=BETWEEN_CLIENTS_SLEEP_SECONDS,
        metavar="SEC",
        help=f"Seconds to wait after closing the browser before the next client (default: {BETWEEN_CLIENTS_SLEEP_SECONDS:.0f}).",
    )
    args = parser.parse_args()
    run(
        client_offset=args.client_offset,
        client_limit=args.client_limit,
        output_csv=args.output_csv,
        output_json=args.output_json,
        headless=not args.headed,
        post_load_dwell_sec=args.dwell_seconds,
        between_clients_sec=args.between_clients_seconds,
    )


if __name__ == "__main__":
    main()
