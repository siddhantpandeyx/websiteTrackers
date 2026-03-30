"""
Headless screenshot worker: captures infringing_link pages and stores PNGs in MongoDB GridFS.

Only processes rows with status "In Progress" that still need a GridFS screenshot (or --all).
Runs URLs grouped by client_name; pauses CLIENT_BATCH_SLEEP_SEC between clients.

Default: 1920x1080 desktop landscape viewport, viewport-only (not full-page scroll).

Each successful capture sets:
  screenshot_gridfs_id  : ObjectId (GridFS file id)
  screenshot_storage      : "gridfs"
  screenshot_filename     : logical filename (for download naming)
  screenshot_status       : "ok" | "failed"
  screenshot_taken_at     : ISO timestamp

Legacy field `screenshot` (disk path) is cleared when using GridFS.
"""
import argparse
import asyncio
import hashlib
import io
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from bson import ObjectId
from dotenv import load_dotenv
from gridfs import GridFSBucket
from playwright.async_api import Browser, BrowserContext, Page, async_playwright
from pymongo import MongoClient
from pymongo.database import Database

from scraper import STATUS_IN_PROGRESS

load_dotenv()

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "websiteTrackers"
MONGO_COLLECTION = "scraper_table"
GRIDFS_BUCKET_NAME = "screenshots"

# Standard desktop landscape — viewport-only capture (not full-page scroll)
DEFAULT_VIEWPORT_WIDTH = 1920
DEFAULT_VIEWPORT_HEIGHT = 1080

# Pause between finishing one client's URLs and starting the next
CLIENT_BATCH_SLEEP_SEC = 10.0


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def safe_slug(value: str) -> str:
    cleaned = "".join(ch.lower() if ch.isalnum() else "-" for ch in value.strip())
    while "--" in cleaned:
        cleaned = cleaned.replace("--", "-")
    return cleaned.strip("-") or "client"


def build_file_name(client_name: str, infringing_link: str) -> str:
    client_slug = safe_slug(client_name)
    digest = hashlib.md5(infringing_link.encode("utf-8")).hexdigest()[:12]
    return f"{client_slug}_{digest}.png"


def get_db() -> Database:
    mongo_client = MongoClient(MONGO_URI)
    return mongo_client[MONGO_DB]


def get_collection():
    return get_db()[MONGO_COLLECTION]


def get_gridfs_bucket(db: Database) -> GridFSBucket:
    return GridFSBucket(db, bucket_name=GRIDFS_BUCKET_NAME)


def delete_old_gridfs_file(bucket: GridFSBucket, file_id: Optional[ObjectId]) -> None:
    if not file_id:
        return
    try:
        bucket.delete(file_id)
    except Exception:
        pass


def group_docs_by_client(
    docs: List[Dict[str, Any]],
) -> List[Tuple[str, List[Dict[str, Any]]]]:
    """Partition docs by client_name; sorted by client name for stable order."""
    buckets: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for d in docs:
        cname = d.get("client_name") or "(unnamed)"
        buckets[cname].append(d)
    return [(k, buckets[k]) for k in sorted(buckets.keys())]


def fetch_target_docs(
    collection,
    limit: int,
    recapture_all: bool,
    client_name: Optional[str],
    doc_ids: Optional[List[Any]] = None,
) -> List[Dict[str, Any]]:
    base: Dict[str, Any] = {
        "infringing_link": {"$type": "string", "$ne": ""},
        "status": STATUS_IN_PROGRESS,
    }
    if client_name:
        base["client_name"] = client_name
    if doc_ids is not None:
        base["_id"] = {"$in": list(doc_ids)}

    if recapture_all:
        query = base
    else:
        query = {
            **base,
            "$or": [
                {"screenshot_gridfs_id": None},
                {"screenshot_gridfs_id": {"$exists": False}},
                {"screenshot_status": {"$in": ["failed", "timeout", "error"]}},
            ],
        }

    cursor = collection.find(
        query,
        {"client_name": 1, "infringing_link": 1, "screenshot_gridfs_id": 1},
    )
    if limit > 0:
        cursor = cursor.limit(limit)
    return list(cursor)


def upload_png_to_gridfs(
    bucket: GridFSBucket,
    filename: str,
    png_bytes: bytes,
    metadata: Dict[str, Any],
) -> ObjectId:
    stream = io.BytesIO(png_bytes)
    file_id = bucket.upload_from_stream(
        filename,
        stream,
        metadata=metadata,
    )
    return file_id


async def capture_one(
    doc: Dict[str, Any],
    context: BrowserContext,
    collection,
    bucket: GridFSBucket,
    nav_timeout_ms: int,
    viewport_width: int,
    viewport_height: int,
) -> bool:
    client_name = doc.get("client_name", "unknown")
    url = doc.get("infringing_link", "")
    if not url:
        return False

    filename = build_file_name(client_name, url)
    page: Page = await context.new_page()
    try:
        await page.set_viewport_size(
            {"width": viewport_width, "height": viewport_height}
        )
        await page.goto(url, wait_until="domcontentloaded", timeout=nav_timeout_ms)
        await page.wait_for_timeout(1200)
        await page.evaluate("window.scrollTo(0, 0)")
        await page.wait_for_timeout(200)
        png_bytes = await page.screenshot(
            full_page=False,
            type="png",
        )

        delete_old_gridfs_file(bucket, doc.get("screenshot_gridfs_id"))

        file_id = upload_png_to_gridfs(
            bucket,
            filename,
            png_bytes,
            metadata={
                "client_name": client_name,
                "infringing_link": url,
                "scraper_doc_id": str(doc["_id"]),
                "content_type": "image/png",
                "viewport_width": viewport_width,
                "viewport_height": viewport_height,
            },
        )

        collection.update_one(
            {"_id": doc["_id"]},
            {
                "$set": {
                    "screenshot_gridfs_id": file_id,
                    "screenshot_storage": "gridfs",
                    "screenshot_filename": filename,
                    "screenshot": None,
                    "screenshot_status": "ok",
                    "screenshot_taken_at": utc_now_iso(),
                    "screenshot_error": None,
                }
            },
        )
        print(f"[ok] {client_name} -> {url} (gridfs {file_id})")
        return True
    except Exception as exc:
        collection.update_one(
            {"_id": doc["_id"]},
            {
                "$set": {
                    "screenshot_status": "failed",
                    "screenshot_error": str(exc)[:500],
                    "screenshot_taken_at": utc_now_iso(),
                }
            },
        )
        print(f"[fail] {client_name} -> {url} | {exc}")
        return False
    finally:
        await page.close()


async def run_worker(
    docs: List[Dict[str, Any]],
    collection,
    bucket: GridFSBucket,
    concurrency: int,
    nav_timeout_ms: int,
    viewport_width: int,
    viewport_height: int,
) -> None:
    semaphore = asyncio.Semaphore(concurrency)

    async with async_playwright() as p:
        browser: Browser = await p.chromium.launch(headless=True)
        context = await browser.new_context(
            viewport={"width": viewport_width, "height": viewport_height},
            user_agent=(
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
        )

        async def wrapped_capture(doc: Dict[str, Any]) -> bool:
            async with semaphore:
                return await capture_one(
                    doc=doc,
                    context=context,
                    collection=collection,
                    bucket=bucket,
                    nav_timeout_ms=nav_timeout_ms,
                    viewport_width=viewport_width,
                    viewport_height=viewport_height,
                )

        results = await asyncio.gather(*(wrapped_capture(doc) for doc in docs))
        success = sum(1 for r in results if r)
        failed = len(results) - success
        print(f"\nDone. Total: {len(results)}, Success: {success}, Failed: {failed}")

        await context.close()
        await browser.close()


def run_worker_batches_grouped_by_client(
    docs: List[Dict[str, Any]],
    collection,
    bucket: GridFSBucket,
    concurrency: int,
    nav_timeout_ms: int,
    viewport_width: int,
    viewport_height: int,
) -> None:
    groups = group_docs_by_client(docs)
    for i, (cname, batch) in enumerate(groups):
        print(f"\n--- Client: {cname} ({len(batch)} URL(s)) ---")
        asyncio.run(
            run_worker(
                docs=batch,
                collection=collection,
                bucket=bucket,
                concurrency=max(1, concurrency),
                nav_timeout_ms=max(5000, nav_timeout_ms),
                viewport_width=viewport_width,
                viewport_height=viewport_height,
            )
        )
        if i < len(groups) - 1:
            print(
                f"Sleeping {CLIENT_BATCH_SLEEP_SEC:.0f}s before next client..."
            )
            time.sleep(CLIENT_BATCH_SLEEP_SEC)


def run_screenshots_for_doc_ids(
    doc_ids: List[Any],
    *,
    concurrency: int = 3,
    nav_timeout_ms: int = 25000,
    viewport_width: int = DEFAULT_VIEWPORT_WIDTH,
    viewport_height: int = DEFAULT_VIEWPORT_HEIGHT,
    recapture_all: bool = False,
) -> None:
    """
    Capture viewport PNGs for the given scraper_table _id values with status In Progress
    that still need screenshots (or all matching ids if recapture_all). Batches by client
    with CLIENT_BATCH_SLEEP_SEC between clients.
    """
    if not doc_ids:
        return
    db = get_db()
    collection = get_collection()
    bucket = get_gridfs_bucket(db)
    docs = fetch_target_docs(
        collection=collection,
        limit=0,
        recapture_all=recapture_all,
        client_name=None,
        doc_ids=list(doc_ids),
    )
    if not docs:
        print(
            f"[screenshots] No captures needed ({len(doc_ids)} doc(s) already ok or missing link)."
        )
        return
    vw = max(320, viewport_width)
    vh = max(240, viewport_height)
    print(
        f"[screenshots] Capturing {len(docs)} page(s) (viewport {vw}x{vh}, "
        f"concurrency={max(1, concurrency)})..."
    )
    run_worker_batches_grouped_by_client(
        docs=docs,
        collection=collection,
        bucket=bucket,
        concurrency=max(1, concurrency),
        nav_timeout_ms=max(5000, nav_timeout_ms),
        viewport_width=vw,
        viewport_height=vh,
    )


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Headless screenshot worker — In Progress rows needing GridFS PNGs; "
            "by client with pause between clients"
        )
    )
    parser.add_argument(
        "--client",
        type=str,
        default=None,
        help='Only process rows for this client_name (e.g. "Breckie Hill")',
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Max documents to process (0 = no limit)",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=3,
        help="Concurrent browser pages (default: 3; lower for heavy sites)",
    )
    parser.add_argument(
        "--timeout-ms",
        type=int,
        default=25000,
        help="Navigation timeout in milliseconds (default: 25000)",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Recapture even when screenshot_gridfs_id exists (still status In Progress only)",
    )
    parser.add_argument(
        "--viewport-width",
        type=int,
        default=DEFAULT_VIEWPORT_WIDTH,
        help=f"Browser viewport width in pixels (default: {DEFAULT_VIEWPORT_WIDTH})",
    )
    parser.add_argument(
        "--viewport-height",
        type=int,
        default=DEFAULT_VIEWPORT_HEIGHT,
        help=f"Browser viewport height in pixels (default: {DEFAULT_VIEWPORT_HEIGHT})",
    )
    args = parser.parse_args()

    vw = max(320, args.viewport_width)
    vh = max(240, args.viewport_height)

    db = get_db()
    collection = get_collection()
    bucket = get_gridfs_bucket(db)

    docs = fetch_target_docs(
        collection=collection,
        limit=args.limit,
        recapture_all=args.all,
        client_name=args.client,
        doc_ids=None,
    )

    if not docs:
        print("No documents need screenshots.")
        return

    client_note = f' for client "{args.client}"' if args.client else ""
    print(
        f"Processing {len(docs)} document(s){client_note} "
        f"(status In Progress, viewport {vw}x{vh}, GridFS: {GRIDFS_BUCKET_NAME}, "
        f"{CLIENT_BATCH_SLEEP_SEC:.0f}s between clients)..."
    )
    run_worker_batches_grouped_by_client(
        docs=docs,
        collection=collection,
        bucket=bucket,
        concurrency=max(1, args.concurrency),
        nav_timeout_ms=max(5000, args.timeout_ms),
        viewport_width=vw,
        viewport_height=vh,
    )


if __name__ == "__main__":
    main()
