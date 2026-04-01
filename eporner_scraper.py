"""
Eporner scraper using the official JSON API (/api/v2/video/search/).

Same Airtable + MongoDB pipeline as tanflix_scraper.py but:
  - Calls the public JSON API (no HTML parsing).
  - Page 1 only (up to 100 results per query).
  - Matches search term against video title only (not API "keywords", which are SEO tags and
    often mention names that do not appear in the visible title/description).
  - Optional proxies from proxies.txt (random per search term); HTTPS uses the HTTP proxy URL.

Contact email stored on new MongoDB rows is EPORNER_SITE_EMAIL below (set per scraper).

Requires: AIRTABLE_API_KEY and MONGO_URI in .env.
"""
import csv
import json
import random
import time

import requests

from airtable_clients import fetch_airtable_records, get_active_clients
from proxy_utils import load_requests_proxy_list
from tanflix_scraper import BROWSER_HEADERS, get_mongo_collection, upsert_links

# DMCA / notice email for rows created by this scraper (distinct from other site scrapers).
EPORNER_SITE_EMAIL = "notice@dmcanow.io"

EPORNER_API_URL = "https://www.eporner.com/api/v2/video/search/"
EPORNER_PER_PAGE = 100


def fetch_eporner_search(session, query, retries=3):
    """GET the eporner search API for page 1; return parsed JSON."""
    params = {
        "query": query,
        "per_page": EPORNER_PER_PAGE,
        "page": 1,
        "format": "json",
    }
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(
                EPORNER_API_URL,
                params=params,
                headers=BROWSER_HEADERS,
                timeout=20,
            )
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException:
            if attempt == retries:
                raise
            wait = 5 * attempt
            print(f"  [retry] Attempt {attempt} failed, waiting {wait}s...")
            time.sleep(wait)


def filter_eporner_results(videos, search_term):
    """Return videos whose visible headline (API `title`) contains the search term.

    We intentionally ignore API `keywords`: those strings are often stuffed with unrelated
    search terms and do not match what users see on the video card / page title.
    """
    term_lower = search_term.lower()
    matched = []
    for v in videos:
        title = (v.get("title") or "").lower()
        if term_lower in title:
            matched.append(v)
    return matched


def scrape_term(query, proxy_list=None):
    """Search eporner for a single term (page 1), return matched video dicts."""
    session = requests.Session()
    if proxy_list:
        session.proxies.update(random.choice(proxy_list))
    print(f'  [api] Fetching eporner results for "{query}"')
    try:
        data = fetch_eporner_search(session, query)
    except requests.RequestException as e:
        print(f"  [!] Request failed: {e}")
        return []

    videos = data.get("videos") or []
    if not videos:
        print("  [api] No results returned.")
        return []

    matched = filter_eporner_results(videos, query)
    print(f"  [api] {len(videos)} total, {len(matched)} matched")
    return matched


def run():
    print("=" * 60)
    print("Eporner Scraper — Airtable + MongoDB Pipeline (JSON API)")
    print("=" * 60)

    print("\n[1/4] Fetching records from Airtable...")
    records = fetch_airtable_records()
    print(f"      {len(records)} total records fetched.")

    print("\n[2/4] Filtering active clients...")
    clients = get_active_clients(records)
    print(f"      {len(clients)} active client(s) to process.")

    print("\n[3/4] Connecting to MongoDB...")
    collection = get_mongo_collection()

    proxy_list = load_requests_proxy_list()
    if proxy_list:
        print(f"      Loaded {len(proxy_list)} proxy(ies) from proxies.txt")
    else:
        print("      [!] No proxies.txt (or empty) — using direct connection for Eporner")

    csv_rows = []
    total_inserted = 0

    for client in clients:
        name = client["client_name"]
        terms = client["search_terms"]
        print(f"\n{'─' * 60}")
        print(f"CLIENT: {name}")
        print(f"  Search terms: {terms}")

        client_total_inserted = 0
        client_all_urls = []

        for term in terms:
            print(f'\n  ▸ Searching: "{term}"')
            matched = scrape_term(term, proxy_list=proxy_list)
            urls = [v["url"] for v in matched]
            print(f'  ▸ {len(urls)} matched URL(s) for "{term}"')

            if urls:
                inserted = upsert_links(
                    collection, client, urls, site_email=EPORNER_SITE_EMAIL
                )
                client_total_inserted += inserted
                print(f"  ▸ MongoDB: {inserted} new, {len(urls) - inserted} already existed")

            client_all_urls.extend(urls)
            time.sleep(1.0)

        deduped = list(dict.fromkeys(client_all_urls))
        total_inserted += client_total_inserted
        print(f"\n  Total for {name}: {len(deduped)} unique URL(s), {client_total_inserted} new in DB")

        csv_rows.append({"Client": name, "Links": "\n".join(deduped)})

    print(f"\n{'─' * 60}")
    print("[4/4] Writing CSV output...")

    csv_path = "eporner_results.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["Client", "Links"])
        writer.writeheader()
        writer.writerows(csv_rows)
    print(f"      Saved to {csv_path}")

    json_path = "eporner_results.json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(csv_rows, f, indent=2, ensure_ascii=False)
    print(f"      Saved to {json_path}")

    print(f"\nDone. {len(clients)} client(s), {total_inserted} new MongoDB doc(s).")


if __name__ == "__main__":
    run()
