"""
Check Noodlemagazine infringing_link rows (status In Progress only).

Removal is detected from the **document title** only (no HTML body scan):
  - ``Video deleted`` → mark row **Removed** in MongoDB.

**Default:** Playwright + **`playwright-stealth`** (navigator/webdriver evasions, patched launch args,
``sec-ch-ua``) — ``page.title()`` after load + dwell (**headless**; use ``--headed`` for a visible window).
Default dwell: **10** seconds after load (``--dwell-seconds``).

**Optional:** ``--http-only`` parses ``<title>`` from the response (often blocked by Cloudflare).

Rows with status **Removed** are never selected again (query requires **In Progress**).

Eligible rows also require ``dmca_sent_at`` in the rolling four-day window ``[now-4d, now)`` UTC
(see ``checkers.dmca_window``).

Requires: MONGO_URI in .env; ``pip install playwright playwright-stealth`` and ``playwright install chromium``.
Only processes documents whose ``infringing_link`` contains noodlemagazine.com.

Default: ~5 seconds between URL checks (``--sleep``).
"""
from __future__ import annotations

import argparse
import html as html_module
import os
import re
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

import requests
from dotenv import load_dotenv
from playwright.sync_api import Page, sync_playwright
from playwright_stealth import Stealth
from pymongo import MongoClient

from scrapers.noodlemagazine_scraper import USER_AGENT
from scrapers.tnaflix_scraper import BROWSER_HEADERS, STATUS_IN_PROGRESS, STATUS_REMOVED

from .dmca_window import dmca_sent_at_mongo_filter, dmca_sent_at_window_iso

load_dotenv()

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "websiteTrackers"
MONGO_COLLECTION = "scraper_table"

# As set by noodlemagazine on the deleted watch template (compare case-insensitively).
TITLE_DELETED = "Video deleted"

GOTO_TIMEOUT_MS = 60_000
DEFAULT_PLAYWRIGHT_DWELL_SEC = 10.0

SLEEP_AFTER_FIRST_429 = 10.0

# Extra Chromium flags (merged with playwright-stealth’s own patches).
_CHROMIUM_STEALTH_LAUNCH_ARGS = [
    "--disable-blink-features=AutomationControlled",
    "--disable-dev-shm-usage",
    "--disable-infobars",
    "--window-size=1920,1080",
]

_TITLE_TAG_RE = re.compile(
    r"<title[^>]*>(.*?)</title>",
    re.IGNORECASE | re.DOTALL,
)


def classify_document_title(title: str) -> Tuple[Optional[bool], Optional[str]]:
    """
    Classify removal from the document title string only.

    Returns (is_removed, reason_if_inconclusive).
    is_removed: True = deleted, False = still present, None = inconclusive (do not update Mongo).
    """
    raw = (title or "").strip()
    if not raw:
        return None, "empty_title"
    normalized = " ".join(raw.split())
    if normalized.casefold() == TITLE_DELETED.casefold():
        return True, None
    low = normalized.casefold()
    if "just a moment" in low:
        return None, "challenge_title"
    if "checking your browser" in low:
        return None, "challenge_title"
    if "verify you are human" in low:
        return None, "challenge_title"
    return False, None


def build_playwright_stealth() -> Stealth:
    """
    playwright-stealth: JS evasions (navigator.webdriver, chrome, plugins, WebGL, etc.),
    plus UA / platform / vendor aligned with ``USER_AGENT`` from noodlemagazine_scraper (macOS Chrome).
    """
    return Stealth(
        navigator_user_agent_override=USER_AGENT,
        navigator_platform_override="MacIntel",
        navigator_languages_override=("en-US", "en"),
        navigator_vendor_override="Google Inc.",
    )


def extract_title_from_html(html: str) -> Optional[str]:
    """First ``<title>...</title>`` contents, HTML entities unescaped."""
    if not html:
        return None
    m = _TITLE_TAG_RE.search(html)
    if not m:
        return None
    inner = m.group(1).strip()
    return html_module.unescape(inner) if inner else None


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_collection():
    client = MongoClient(MONGO_URI)
    return client[MONGO_DB][MONGO_COLLECTION]


def fetch_noodlemagazine_in_progress(
    collection,
    client_name: Optional[str],
    limit: int,
) -> List[Dict[str, Any]]:
    """
    Only **In Progress** rows with a noodlemagazine link and ``dmca_sent_at`` in the
    four-day lookback (see ``dmca_window``). After a run marks **Removed**, those documents
    no longer match and are not checked again.
    """
    q: Dict[str, Any] = {
        "status": STATUS_IN_PROGRESS,
        "infringing_link": {
            "$regex": r"noodlemagazine\.com",
            "$options": "i",
            "$type": "string",
            "$ne": "",
        },
        **dmca_sent_at_mongo_filter(),
    }
    if client_name:
        q["client_name"] = client_name
    cur = collection.find(q)
    if limit > 0:
        cur = cur.limit(limit)
    return list(cur)


def check_url_deleted_via_html(
    session: requests.Session,
    url: str,
    timeout: float,
) -> Tuple[Optional[bool], Optional[int], Optional[str]]:
    """GET URL; classify using parsed ``<title>`` only."""
    try:
        r = session.get(url, allow_redirects=True, timeout=timeout)
        code = r.status_code
        if code == 429:
            return None, 429, "HTTP 429"
        if code != 200:
            return None, code, f"HTTP {code}"
        doc_title = extract_title_from_html(r.text)
        if doc_title is None:
            return None, code, "no_title_in_html"
        removed, inconclusive_reason = classify_document_title(doc_title)
        if inconclusive_reason:
            return None, code, inconclusive_reason
        return removed, code, None
    except requests.RequestException as exc:
        return None, None, str(exc)[:500]


def check_url_deleted_via_playwright(
    page: Page,
    url: str,
    *,
    goto_timeout_ms: int,
    dwell_sec: float,
) -> Tuple[Optional[bool], Optional[int], Optional[str]]:
    """Load URL; after dwell, use ``page.title()`` only (no ``page.content()``)."""
    try:
        response = page.goto(
            url, wait_until="domcontentloaded", timeout=goto_timeout_ms
        )
        code = response.status if response else None
        if dwell_sec > 0:
            time.sleep(dwell_sec)
        doc_title = page.title()
        removed, inconclusive_reason = classify_document_title(doc_title)
        if inconclusive_reason:
            return None, code, inconclusive_reason
        return removed, code, None
    except Exception as exc:
        return None, None, str(exc)[:500]


def _check_one_doc(
    args: Tuple[int, int, Dict[str, Any], float, Callable[[], None]],
) -> Tuple[
    int,
    int,
    str,
    Any,
    str,
    Optional[bool],
    Optional[int],
    Optional[str],
]:
    i, total, doc, timeout, acquire_slot = args
    cid = doc.get("_id")
    cname = doc.get("client_name", "?")
    url = (doc.get("infringing_link") or "").strip()
    if not url:
        return i, total, cname, cid, url, None, None, "empty"
    session = requests.Session()
    session.headers.update(BROWSER_HEADERS)
    acquire_slot()
    removed, code, err = check_url_deleted_via_html(session, url, timeout)
    return i, total, cname, cid, url, removed, code, err


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Mark Noodlemagazine rows Removed when document title is "
            f"{TITLE_DELETED!r} (case-insensitive). Title-only; Playwright by default."
        )
    )
    parser.add_argument("--client", type=str, default=None, help="Only this client_name")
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
        help="Per-request timeout (seconds); Playwright goto uses ms = min(timeout*1000, 120000)",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=5.0,
        help="Seconds between checks (default: 5)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Parallel HTTP threads (HTTP mode only; default 1)",
    )
    parser.add_argument(
        "--http-only",
        action="store_true",
        help="Use requests only (no Playwright; often blocked by Cloudflare)",
    )
    parser.add_argument(
        "--headed",
        action="store_true",
        help="Show Chromium window (default: headless)",
    )
    parser.add_argument(
        "--dwell-seconds",
        type=float,
        default=DEFAULT_PLAYWRIGHT_DWELL_SEC,
        metavar="SEC",
        help=(
            f"Seconds after load before reading title (Playwright; default: {DEFAULT_PLAYWRIGHT_DWELL_SEC})"
        ),
    )
    parser.add_argument("--dry-run", action="store_true", help="No MongoDB updates")
    args = parser.parse_args()

    goto_ms = min(int(args.timeout * 1000), 120_000)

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
            next_allowed[0] = time.monotonic() + interval

    collection = get_collection()
    lo_iso, hi_iso = dmca_sent_at_window_iso()
    docs = fetch_noodlemagazine_in_progress(collection, args.client, args.limit)

    mode = "HTTP (requests)" if args.http_only else "Playwright+stealth (Chromium)"
    if not args.http_only and workers > 1:
        print(
            "Note: Playwright mode runs sequentially; --workers > 1 is ignored."
        )
        workers = 1

    print(
        f"Noodlemagazine rows to check: {len(docs)} | "
        f"dmca_sent_at in [{lo_iso}, {hi_iso}) UTC | mode={mode} | "
        f"interval {initial_sleep}s between checks"
        + (
            f" | Playwright dwell {args.dwell_seconds}s ({'headed' if args.headed else 'headless'})"
            if not args.http_only
            else f" | after first 429 -> {SLEEP_AFTER_FIRST_429}s throttle"
        )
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
        is_removed: Optional[bool],
        http_code: Optional[int],
        err: Optional[str],
    ) -> None:
        nonlocal removed, unchanged, errors
        prefix = f"[{i + 1}/{total}] {cname!r} "
        code_s = str(http_code) if http_code is not None else "?"
        with print_lock:
            if err == "empty":
                response_counts["no_url"] += 1
                print(f"{prefix}skip (no URL)")
                return
            if err and is_removed is None:
                response_counts["request_or_inconclusive"] += 1
                if http_code == 429 and not first_429_seen[0] and args.http_only:
                    first_429_seen[0] = True
                    current_interval[0] = SLEEP_AFTER_FIRST_429
                    print(
                        f"{prefix}ERROR {err}; first 429: interval {initial_sleep}s -> {SLEEP_AFTER_FIRST_429}s"
                    )
                else:
                    print(f"{prefix}ERROR/inconclusive {err}")
                errors += 1
                return
            if is_removed is True:
                response_counts["removed_by_title"] += 1
                msg = (
                    f"{prefix}title {TITLE_DELETED!r} -> Removed (would set)"
                    if args.dry_run
                    else f"{prefix}title {TITLE_DELETED!r} -> Removed"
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
                print(f"{prefix}title not deleted (HTTP {code_s}); no change")

    if args.http_only:
        if workers == 1:
            for i, doc in enumerate(docs):
                url = (doc.get("infringing_link") or "").strip()
                cid = doc.get("_id")
                cname = doc.get("client_name", "?")
                if not url:
                    handle_result(i, cname, cid, url, None, None, "empty")
                    continue
                session = requests.Session()
                session.headers.update(BROWSER_HEADERS)
                acquire_slot()
                rem, code, err = check_url_deleted_via_html(session, url, args.timeout)
                handle_result(i, cname, cid, url, rem, code, err)
        else:
            work_items = [
                (i, total, doc, args.timeout, acquire_slot)
                for i, doc in enumerate(docs)
            ]
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = {
                    executor.submit(_check_one_doc, item): item[0] for item in work_items
                }
                for fut in as_completed(futures):
                    i, _n, cname, cid, url, is_removed, code, err = fut.result()
                    handle_result(i, cname, cid, url, is_removed, code, err)
    else:
        headless = not args.headed
        stealth = build_playwright_stealth()
        with stealth.use_sync(sync_playwright()) as p:
            browser = p.chromium.launch(
                headless=headless,
                args=list(_CHROMIUM_STEALTH_LAUNCH_ARGS),
            )
            try:
                ctx = browser.new_context(
                    locale="en-US",
                    viewport={"width": 1920, "height": 1080},
                    timezone_id="America/New_York",
                    extra_http_headers={
                        "Accept-Language": "en-US,en;q=0.9",
                    },
                )
                for i, doc in enumerate(docs):
                    url = (doc.get("infringing_link") or "").strip()
                    cid = doc.get("_id")
                    cname = doc.get("client_name", "?")
                    if not url:
                        handle_result(i, cname, cid, url, None, None, "empty")
                        continue
                    acquire_slot()
                    page = ctx.new_page()
                    try:
                        rem, code, err = check_url_deleted_via_playwright(
                            page,
                            url,
                            goto_timeout_ms=goto_ms,
                            dwell_sec=args.dwell_seconds,
                        )
                        handle_result(i, cname, cid, url, rem, code, err)
                    finally:
                        page.close()
            finally:
                browser.close()

    print(
        f"\nDone. removed={removed}, still_present={unchanged}, errors_inconclusive={errors}"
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
