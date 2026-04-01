"""
Check infringing_link URLs for HTTP 404 (after redirects) and set status to Removed.

Uses GET with stream=True and only the final status code (no HTML parsing).
Does not mark Removed on non-404 codes (403/5xx/timeout) — those need separate handling.

Optional: proxies.txt (same format as site scrapers) — random proxy per URL check.

Requires: MONGO_URI in .env, same scraper_table as tanflix_scraper.
"""
from __future__ import annotations

import argparse
import os
import random
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

import requests
from dotenv import load_dotenv
from pymongo import MongoClient

from proxy_utils import load_requests_proxy_list
from tanflix_scraper import BROWSER_HEADERS, STATUS_IN_PROGRESS, STATUS_REMOVED

load_dotenv()

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "websiteTrackers"
MONGO_COLLECTION = "scraper_table"

# After the first HTTP 429, minimum interval between request starts (seconds).
SLEEP_AFTER_FIRST_429 = 2.0


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_collection():
    client = MongoClient(MONGO_URI)
    return client[MONGO_DB][MONGO_COLLECTION]


def fetch_in_progress_with_links(
    collection,
    client_name: Optional[str],
    limit: int,
) -> List[Dict[str, Any]]:
    q: Dict[str, Any] = {
        "status": STATUS_IN_PROGRESS,
        "infringing_link": {"$type": "string", "$ne": ""},
    }
    if client_name:
        q["client_name"] = client_name
    cur = collection.find(q)
    if limit > 0:
        cur = cur.limit(limit)
    return list(cur)


def check_url_final_status(
    session: requests.Session,
    url: str,
    timeout: float,
) -> Tuple[Optional[int], Optional[str]]:
    """
    GET with redirects; returns (final_status_code, error_string).
    Uses stream=True and closes immediately — body not downloaded.
    """
    try:
        r = session.get(url, allow_redirects=True, timeout=timeout, stream=True)
        try:
            code = r.status_code
        finally:
            r.close()
        return code, None
    except requests.RequestException as exc:
        return None, str(exc)[:500]


def _check_one_doc(
    args: Tuple[
        int, int, Dict[str, Any], float, Callable[[], None], Optional[List[Dict[str, str]]]
    ],
) -> Tuple[int, int, str, Any, str, Optional[int], Optional[str]]:
    """
    Worker: own Session per thread. Returns
    (index, total, client_name, _id, url, code, err). Empty url -> err empty.
    """
    i, total, doc, timeout, acquire_slot, proxy_list = args
    cid = doc.get("_id")
    cname = doc.get("client_name", "?")
    url = (doc.get("infringing_link") or "").strip()
    if not url:
        return i, total, cname, cid, url, None, "empty"
    session = requests.Session()
    session.headers.update(BROWSER_HEADERS)
    if proxy_list:
        session.proxies.update(random.choice(proxy_list))
    acquire_slot()
    code, err = check_url_final_status(session, url, timeout)
    return i, total, cname, cid, url, code, err


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Mark scraper_table rows Removed when infringing_link returns HTTP 404"
    )
    parser.add_argument(
        "--client",
        type=str,
        default=None,
        help="Only rows for this client_name (e.g. Breckie Hill)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Max documents to check (0 = no limit)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=25.0,
        help="Per-request timeout in seconds (default: 25)",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=0.75,
        help="Min seconds between request starts (global throttle; default: 0.75)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=2,
        help="Parallel HTTP threads (default: 2). Each worker uses its own Session.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print actions only; do not update MongoDB",
    )
    args = parser.parse_args()

    workers = max(1, args.workers)
    initial_sleep = max(0.0, args.sleep)
    current_interval = [initial_sleep]
    first_429_seen = [False]

    rate_lock = threading.Lock()
    next_allowed = [0.0]

    def acquire_slot() -> None:
        """Ensure at least current_interval seconds between HTTP request starts (all threads)."""
        with rate_lock:
            interval = current_interval[0]
            if interval <= 0:
                return
            now = time.monotonic()
            if now < next_allowed[0]:
                time.sleep(next_allowed[0] - now)
            next_allowed[0] = time.monotonic() + current_interval[0]

    collection = get_collection()

    proxy_list = load_requests_proxy_list()
    if proxy_list:
        print(f"Loaded {len(proxy_list)} proxy(ies) from proxies.txt (random per URL check)")
    else:
        print("[!] No proxies.txt (or empty) — using direct connection for HTTP checks")

    docs = fetch_in_progress_with_links(collection, args.client, args.limit)
    print(
        f"Rows to check (status In Progress): {len(docs)} "
        f"(workers={workers}, min interval {initial_sleep}s between request starts; "
        f"after first 429 -> {SLEEP_AFTER_FIRST_429}s)"
    )
    if not docs:
        return

    removed = 0
    unchanged = 0
    errors = 0
    response_counts: Counter = Counter()
    print_lock = threading.Lock()
    total = len(docs)

    def handle_result(
        i: int,
        cname: str,
        cid: Any,
        url: str,
        code: Optional[int],
        err: Optional[str],
    ) -> None:
        nonlocal removed, unchanged, errors
        prefix = f"[{i + 1}/{total}] {cname!r} "
        with print_lock:
            if err == "empty":
                response_counts["no_url"] += 1
                print(f"{prefix}skip (no URL)")
                return
            if err:
                response_counts["request_error"] += 1
                print(f"{prefix}ERROR {err!s}")
                errors += 1
            elif code == 404:
                response_counts[404] += 1
                msg = f"{prefix}404 -> Removed (would set)" if args.dry_run else f"{prefix}404 -> Removed"
                print(msg)
                if not args.dry_run:
                    collection.update_one(
                        {"_id": cid},
                        {
                            "$set": {
                                "status": STATUS_REMOVED,
                                "removal_detected_at": utc_now_iso(),
                            }
                        },
                    )
                removed += 1
            else:
                assert code is not None
                response_counts[code] += 1
                if code == 429 and not first_429_seen[0]:
                    first_429_seen[0] = True
                    current_interval[0] = SLEEP_AFTER_FIRST_429
                    print(
                        f"{prefix}HTTP 429 (no change); "
                        f"first 429: interval {initial_sleep}s -> {SLEEP_AFTER_FIRST_429}s"
                    )
                else:
                    print(f"{prefix}HTTP {code} (no change)")
                unchanged += 1

    if workers == 1:
        for i, doc in enumerate(docs):
            url = (doc.get("infringing_link") or "").strip()
            cid = doc.get("_id")
            cname = doc.get("client_name", "?")
            if not url:
                handle_result(i, cname, cid, url, None, "empty")
            else:
                session = requests.Session()
                session.headers.update(BROWSER_HEADERS)
                if proxy_list:
                    session.proxies.update(random.choice(proxy_list))
                acquire_slot()
                code, err = check_url_final_status(session, url, args.timeout)
                handle_result(i, cname, cid, url, code, err)
    else:
        work_items = [
            (i, total, doc, args.timeout, acquire_slot, proxy_list)
            for i, doc in enumerate(docs)
        ]
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(_check_one_doc, item): item[0] for item in work_items}
            for fut in as_completed(futures):
                i, _n, cname, cid, url, code, err = fut.result()
                handle_result(i, cname, cid, url, code, err)

    print(
        f"\nDone. removed={removed}, unchanged_http={unchanged}, request_errors={errors}"
        + (" (dry-run)" if args.dry_run else "")
    )
    print("\nResponse code summary:")
    if not response_counts:
        print("  (none)")
    else:
        int_keys = sorted(k for k in response_counts if isinstance(k, int))
        str_keys = sorted(k for k in response_counts if isinstance(k, str))
        for k in int_keys:
            print(f"  HTTP {k}: {response_counts[k]}")
        for k in str_keys:
            label = "no URL" if k == "no_url" else "request error (no HTTP status)" if k == "request_error" else k
            print(f"  {label}: {response_counts[k]}")


if __name__ == "__main__":
    main()
