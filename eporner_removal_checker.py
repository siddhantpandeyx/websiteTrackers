"""
Check Eporner infringing_link rows (status In Progress) via the official JSON API.

The public page often returns HTTP 200 even when a video is gone; removal is detected with:
  GET /api/v2/video/id/?id=VIDEO_ID&format=json
  - Response body []  -> removed from the index (treat as Removed in MongoDB)
  - Response object with id -> still present

Requires: MONGO_URI in .env, same scraper_table as other scrapers.
Only processes documents whose infringing_link contains eporner.com.

Optional: proxies.txt (same format as site scrapers) — random proxy per API check so
Eporner resolves when direct DNS is blocked.
"""
from __future__ import annotations

import argparse
import os
import random
import re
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

EPORNER_VIDEO_ID_API = "https://www.eporner.com/api/v2/video/id/"

# After the first HTTP 429, increase minimum interval between API calls (seconds).
SLEEP_AFTER_FIRST_429 = 2.0


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_collection():
    client = MongoClient(MONGO_URI)
    return client[MONGO_DB][MONGO_COLLECTION]


def extract_eporner_video_id(url: str) -> Optional[str]:
    """
    Parse video id from common eporner URL shapes:
      .../hd-porn/VIDEO_ID/...
      .../video-VIDEO_ID/...
    """
    u = (url or "").strip()
    if not u:
        return None
    m = re.search(r"/hd-porn/([A-Za-z0-9]+)/", u, re.I)
    if m:
        return m.group(1)
    m = re.search(r"/video-([A-Za-z0-9]+)(?:/|$)", u, re.I)
    if m:
        return m.group(1)
    return None


def fetch_eporner_in_progress(
    collection,
    client_name: Optional[str],
    limit: int,
) -> List[Dict[str, Any]]:
    q: Dict[str, Any] = {
        "status": STATUS_IN_PROGRESS,
        "infringing_link": {
            "$regex": r"eporner\.com",
            "$options": "i",
            "$type": "string",
            "$ne": "",
        },
    }
    if client_name:
        q["client_name"] = client_name
    cur = collection.find(q)
    if limit > 0:
        cur = cur.limit(limit)
    return list(cur)


def check_eporner_removed_via_api(
    session: requests.Session,
    video_id: str,
    timeout: float,
) -> Tuple[Optional[bool], Optional[int], Optional[str]]:
    """
    Returns (is_removed, http_status, error_message).
    is_removed True -> [] from API (removed); False -> video object still present.
    On error: (None, None or code, err string).
    """
    try:
        r = session.get(
            EPORNER_VIDEO_ID_API,
            params={"id": video_id, "format": "json"},
            headers=BROWSER_HEADERS,
            timeout=timeout,
        )
        code = r.status_code
        if code == 429:
            return None, 429, "HTTP 429"
        try:
            r.raise_for_status()
        except requests.RequestException as exc:
            return None, code, str(exc)[:500]
        data = r.json()
        if data == []:
            return True, code, None
        if isinstance(data, dict) and data.get("id"):
            return False, code, None
        return None, code, f"unexpected API body: {type(data).__name__}"
    except requests.RequestException as exc:
        return None, None, str(exc)[:500]
    except ValueError as exc:
        return None, None, f"invalid JSON: {exc}"


def _check_one_doc(
    args: Tuple[
        int, int, Dict[str, Any], float, Callable[[], None], Optional[List[Dict[str, str]]]
    ],
) -> Tuple[int, int, str, Any, str, str, Optional[bool], Optional[int], Optional[str]]:
    i, total, doc, timeout, acquire_slot, proxy_list = args
    cid = doc.get("_id")
    cname = doc.get("client_name", "?")
    url = (doc.get("infringing_link") or "").strip()
    if not url:
        return i, total, cname, cid, url, "empty", None, None, None
    vid = extract_eporner_video_id(url)
    if not vid:
        return i, total, cname, cid, url, "bad_id", None, None, None
    session = requests.Session()
    session.headers.update(BROWSER_HEADERS)
    if proxy_list:
        session.proxies.update(random.choice(proxy_list))
    acquire_slot()
    removed, code, err = check_eporner_removed_via_api(session, vid, timeout)
    return i, total, cname, cid, url, vid, removed, code, err


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Mark Eporner rows Removed when /api/v2/video/id/ returns []"
    )
    parser.add_argument("--client", type=str, default=None, help="Only this client_name")
    parser.add_argument("--limit", type=int, default=0, help="Max docs (0 = no limit)")
    parser.add_argument("--timeout", type=float, default=25.0, help="Per-request timeout")
    parser.add_argument(
        "--sleep",
        type=float,
        default=0.75,
        help="Min seconds between API request starts (global throttle; default 0.75)",
    )
    parser.add_argument("--workers", type=int, default=2, help="Parallel threads (default 2)")
    parser.add_argument("--dry-run", action="store_true", help="No MongoDB updates")
    args = parser.parse_args()

    workers = max(1, args.workers)
    initial_sleep = max(0.0, args.sleep)
    current_interval = [initial_sleep]
    first_429_seen = [False]

    rate_lock = threading.Lock()
    next_allowed = [0.0]

    def acquire_slot() -> None:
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
        print(f"Loaded {len(proxy_list)} proxy(ies) from proxies.txt (random per API check)")
    else:
        print("[!] No proxies.txt (or empty) — direct connection (Eporner may fail DNS without VPN)")

    docs = fetch_eporner_in_progress(collection, args.client, args.limit)
    print(
        f"Eporner rows to check (status In Progress, link contains eporner.com): {len(docs)} "
        f"(workers={workers}, min interval {initial_sleep}s; after first 429 -> {SLEEP_AFTER_FIRST_429}s)"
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
        vid_tag: str,
        is_removed: Optional[bool],
        http_code: Optional[int],
        err: Optional[str],
    ) -> None:
        nonlocal removed, unchanged, errors
        prefix = f"[{i + 1}/{total}] {cname!r} "
        with print_lock:
            if vid_tag == "empty":
                response_counts["no_url"] += 1
                print(f"{prefix}skip (no URL)")
                return
            if vid_tag == "bad_id":
                response_counts["bad_eporner_url"] += 1
                print(f"{prefix}skip (could not parse Eporner video id from URL)")
                return
            if err and is_removed is None:
                response_counts["request_error"] += 1
                if http_code == 429 and not first_429_seen[0]:
                    first_429_seen[0] = True
                    current_interval[0] = SLEEP_AFTER_FIRST_429
                    print(
                        f"{prefix}ERROR {err}; first 429: interval {initial_sleep}s -> {SLEEP_AFTER_FIRST_429}s"
                    )
                else:
                    print(f"{prefix}ERROR {err}")
                errors += 1
                return
            if is_removed is True:
                response_counts["removed_api"] += 1
                msg = (
                    f"{prefix}API [] -> Removed (would set)"
                    if args.dry_run
                    else f"{prefix}API [] -> Removed"
                )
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
            elif is_removed is False:
                response_counts["still_present"] += 1
                print(f"{prefix}video id {vid_tag!r} still in API (no change)")
                unchanged += 1

    if workers == 1:
        for i, doc in enumerate(docs):
            url = (doc.get("infringing_link") or "").strip()
            cid = doc.get("_id")
            cname = doc.get("client_name", "?")
            if not url:
                handle_result(i, cname, cid, url, "empty", None, None, None)
                continue
            vid = extract_eporner_video_id(url)
            if not vid:
                handle_result(i, cname, cid, url, "bad_id", None, None, None)
                continue
            session = requests.Session()
            session.headers.update(BROWSER_HEADERS)
            if proxy_list:
                session.proxies.update(random.choice(proxy_list))
            acquire_slot()
            rem, code, err = check_eporner_removed_via_api(session, vid, args.timeout)
            handle_result(i, cname, cid, url, vid, rem, code, err)
    else:
        work_items = [
            (i, total, doc, args.timeout, acquire_slot, proxy_list)
            for i, doc in enumerate(docs)
        ]
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(_check_one_doc, item): item[0] for item in work_items}
            for fut in as_completed(futures):
                i, _n, cname, cid, url, vid_tag, is_removed, code, err = fut.result()
                handle_result(i, cname, cid, url, vid_tag, is_removed, code, err)

    print(
        f"\nDone. removed={removed}, still_present={unchanged}, errors={errors}"
        + (" (dry-run)" if args.dry_run else "")
    )
    print("\nOutcome summary:")
    if not response_counts:
        print("  (none)")
    else:
        for k in sorted(response_counts.keys()):
            print(f"  {k}: {response_counts[k]}")


if __name__ == "__main__":
    main()
