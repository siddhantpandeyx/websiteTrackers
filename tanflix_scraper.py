import csv
import json
import os
import random
import time

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

from airtable_clients import (
    fetch_airtable_records,
    fetch_client_channel_map,
    fetch_client_slack_routing,
    get_active_clients,
)
from proxy_utils import load_requests_proxy_list

# ── MongoDB config ────────────────────────────────────────────────────────────

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "websiteTrackers"
MONGO_COLLECTION = "scraper_table"
# DMCA / contact email stored on new rows from this scraper only (see upsert_links site_email).
SITE_EMAIL = "notice@dmcanow.io"

# Link lifecycle in scraper_table (future: Removed / Updated set by other jobs)
STATUS_DETECTED = "Detected"
STATUS_IN_PROGRESS = "In Progress"
STATUS_REMOVED = "Removed"
STATUS_UPDATED = "Updated"

# ── TnaFlix config ───────────────────────────────────────────────────────────

TNAFLIX_BASE_URL = "https://www.tnaflix.com"
TNAFLIX_SEARCH_URL = f"{TNAFLIX_BASE_URL}/search"
CONSECUTIVE_EMPTY_LIMIT = 2

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

# ── MongoDB helpers ──────────────────────────────────────────────────────────


def ensure_link_status_field(collection) -> None:
    """Backfill `status` for docs missing it (In Progress if already DMCA-sent, else Detected)."""
    collection.update_many(
        {
            "$or": [{"status": {"$exists": False}}, {"status": None}],
            "dmca_sent_at": {"$exists": True, "$nin": [None, ""]},
        },
        {"$set": {"status": STATUS_IN_PROGRESS}},
    )
    collection.update_many(
        {"$or": [{"status": {"$exists": False}}, {"status": None}]},
        {"$set": {"status": STATUS_DETECTED}},
    )


def get_mongo_collection():
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    collection = db[MONGO_COLLECTION]
    collection.create_index(
        [("client_name", 1), ("infringing_link", 1)],
        unique=True,
    )
    ensure_link_status_field(collection)
    return collection


def upsert_links(collection, client, urls, site_email=None):
    """
    Insert one document per infringing link, skip duplicates on re-runs.

    site_email: contact email stored on each new doc. If None, uses SITE_EMAIL (TnaFlix default).
    Other scrapers should pass their own address explicitly.
    """
    email = site_email if site_email is not None else SITE_EMAIL
    inserted = 0
    for url in urls:
        doc = {
            "client_name": client["client_name"],
            "onlyfans": client["onlyfans"],
            "tiktok": client["tiktok"],
            "instagram": client["instagram"],
            "infringing_link": url,
            "email": email,
            "screenshot": None,
            "status": STATUS_DETECTED,
        }
        result = collection.update_one(
            {"client_name": client["client_name"], "infringing_link": url},
            {"$setOnInsert": doc},
            upsert=True,
        )
        if result.upserted_id:
            inserted += 1
    return inserted


# ── TnaFlix scraping ─────────────────────────────────────────────────────────


def fetch_search_page(session, query, page, retries=3):
    params = {"what": query, "page": page}
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(
                TNAFLIX_SEARCH_URL, params=params, headers=BROWSER_HEADERS, timeout=20
            )
            resp.raise_for_status()
            return resp.text
        except requests.RequestException:
            if attempt == retries:
                raise
            wait = 5 * attempt
            print(f"  [retry] Attempt {attempt} failed, waiting {wait}s...")
            time.sleep(wait)


def parse_video_links(html):
    """Extract (title, url) pairs from a search results page."""
    soup = BeautifulSoup(html, "lxml")
    results = []
    for link in soup.select("a.video-title"):
        title = link.get_text(strip=True)
        href = link.get("href", "")
        if href and title:
            url = href if href.startswith("http") else TNAFLIX_BASE_URL + href
            results.append({"title": title, "url": url})
    return results


def has_next_page(html):
    soup = BeautifulSoup(html, "lxml")
    return soup.select_one("li.pagination-next a.page-link") is not None


def filter_by_search_term(results, search_term):
    term_lower = search_term.lower()
    return [r for r in results if term_lower in r["title"].lower()]


def scrape_term(query, max_pages=None, proxy_list=None):
    """Scrape TnaFlix for a single search term, return matched URLs."""
    session = requests.Session()
    if proxy_list:
        session.proxies.update(random.choice(proxy_list))
    all_matched = []
    page = 1
    consecutive_empty = 0

    while True:
        if max_pages and page > max_pages:
            break

        print(f"  [page {page}] Fetching results for \"{query}\"")
        try:
            html = fetch_search_page(session, query, page)
        except requests.RequestException as e:
            print(f"  [!] Request failed on page {page}: {e}")
            break

        page_results = parse_video_links(html)
        if not page_results:
            print(f"  [page {page}] No results, stopping.")
            break

        matched = filter_by_search_term(page_results, query)
        print(f"  [page {page}] {len(page_results)} total, {len(matched)} matched")

        all_matched.extend(matched)

        if matched:
            consecutive_empty = 0
        else:
            consecutive_empty += 1
            if consecutive_empty >= CONSECUTIVE_EMPTY_LIMIT:
                print(f"  [*] {CONSECUTIVE_EMPTY_LIMIT} consecutive empty pages, stopping.")
                break

        if not has_next_page(html):
            print("  [*] Last page reached.")
            break

        page += 1
        time.sleep(1.5)

    return all_matched


# ── Main pipeline ────────────────────────────────────────────────────────────


def run():
    print("=" * 60)
    print("TnaFlix Scraper — Airtable + MongoDB Pipeline")
    print("=" * 60)

    print("\n[1/4] Fetching records from Airtable...")
    records = fetch_airtable_records()
    print(f"      {len(records)} total records fetched.")

    print("\n[2/4] Filtering active clients...")
    clients = get_active_clients(records)
    print(f"      {len(clients)} active client(s) to process.")

    print("\n[3/4] Connecting to MongoDB...")
    collection = get_mongo_collection()
    print(f"      Connected: {MONGO_DB}.{MONGO_COLLECTION}")

    proxy_list = load_requests_proxy_list()
    if proxy_list:
        print(f"      Loaded {len(proxy_list)} proxy(ies) from proxies.txt")
    else:
        print("      [!] No proxies.txt (or empty) — using direct connection for TnaFlix")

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
            print(f"\n  ▸ Searching: \"{term}\"")
            matched = scrape_term(term, proxy_list=proxy_list)
            urls = [m["url"] for m in matched]
            print(f"  ▸ {len(urls)} matched URL(s) for \"{term}\"")

            if urls:
                inserted = upsert_links(collection, client, urls)
                client_total_inserted += inserted
                print(f"  ▸ MongoDB: {inserted} new, {len(urls) - inserted} already existed")

            client_all_urls.extend(urls)

        deduped = list(dict.fromkeys(client_all_urls))
        total_inserted += client_total_inserted
        print(f"\n  Total for {name}: {len(deduped)} unique URL(s), {client_total_inserted} new in DB")

        csv_rows.append({"Client": name, "Links": "\n".join(deduped)})

    print(f"\n{'─' * 60}")
    print(f"[4/4] Writing CSV output...")

    csv_path = "tnaflix_results.csv"
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["Client", "Links"])
        writer.writeheader()
        writer.writerows(csv_rows)

    print(f"      Saved to {csv_path}")

    json_path = "results.json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(csv_rows, f, indent=2, ensure_ascii=False)
    print(f"      Saved to {json_path}")

    print(f"\nDone. {len(clients)} client(s), {total_inserted} new MongoDB doc(s).")


if __name__ == "__main__":
    run()
