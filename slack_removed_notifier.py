"""
Slack notifier for scraper_table rows with status \"Removed\".

Run after tnaflix_removal_checker has marked links Removed (e.g. HTTP 404). For each row:
  1. Resolve Slack channel from Airtable (client_name -> channel_id).
  2. Load PNG from GridFS (same bucket as export_screenshots.py) if present.
  3. Post one message per URL: Slack Files upload v2 (getUploadURLExternal + PUT + completeUploadExternal)
     or chat.postMessage if there is no screenshot.
  4. On success: set status to \"Updated\", delete the GridFS file, unset screenshot fields.

Requires: MONGO_URI, AIRTABLE_API_KEY. Slack bot token is chosen from Airtable column customer
(case-sensitive: MOXY, UNLEASH, Fanfix, Takedowns) via MOXY_SLACK_BOT_TOKEN, UNLEASH_SLACK_BOT_TOKEN,
FANFIX_SLACK_BOT_TOKEN, TAKEDOWNS_SLACK_BOT_TOKEN. Bot must be in each channel with chat:write and
scopes for external file upload (see Slack docs for files.getUploadURLExternal).
"""
from __future__ import annotations

import argparse
import io
import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests
from dotenv import load_dotenv
from gridfs import GridFSBucket
from pymongo import MongoClient

from airtable_clients import fetch_client_slack_routing
from scrapers.tnaflix_scraper import STATUS_REMOVED, STATUS_UPDATED

load_dotenv()

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "websiteTrackers"
MONGO_COLLECTION = "scraper_table"
GRIDFS_BUCKET_NAME = "screenshots"

SLACK_API_BASE = "https://slack.com/api"
DEBUG_LOG_PATH = "/Users/siddhantpandey/Documents/Venus Code/WebsiteTrackers/.cursor/debug-58da48.log"
DEBUG_SESSION_ID = "58da48"

# Airtable `customer` must match exactly (case-sensitive). Value -> env var name for the bot token.
CUSTOMER_TO_ENV = {
    "MOXY": "MOXY_SLACK_BOT_TOKEN",
    "UNLEASH": "UNLEASH_SLACK_BOT_TOKEN",
    "Fanfix": "FANFIX_SLACK_BOT_TOKEN",
    "Takedowns": "TAKEDOWNS_SLACK_BOT_TOKEN",
}

# Fields set by screenshot_worker when saving PNGs — clear after Slack + GridFS delete.
SCREENSHOT_UNSET_FIELDS = [
    "screenshot_gridfs_id",
    "screenshot_storage",
    "screenshot_filename",
    "screenshot",
    "screenshot_status",
    "screenshot_taken_at",
    "screenshot_error",
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# #region agent log
def debug_log(
    run_id: str,
    hypothesis_id: str,
    location: str,
    message: str,
    data: Dict[str, Any],
) -> None:
    try:
        payload = {
            "sessionId": DEBUG_SESSION_ID,
            "runId": run_id,
            "hypothesisId": hypothesis_id,
            "id": f"log_{int(time.time() * 1000)}_{os.getpid()}",
            "location": location,
            "message": message,
            "data": data,
            "timestamp": int(time.time() * 1000),
        }
        with open(DEBUG_LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=True) + "\n")
    except Exception:
        pass


# #endregion


def env_name_for_customer(customer: Optional[str]) -> Tuple[Optional[str], str]:
    """
    Map Airtable customer to env var name (exact key match after strip only).
    Returns (env_name_or_none, skip_reason).
    """
    if customer is None:
        return None, "no customer in Airtable for this client"
    c = str(customer).strip()
    if not c:
        return None, "no customer in Airtable for this client"
    env_name = CUSTOMER_TO_ENV.get(c)
    if env_name is None:
        return (
            None,
            f"unknown customer {c!r} (expected one of: {', '.join(sorted(CUSTOMER_TO_ENV))})",
        )
    return env_name, ""


def get_db():
    client = MongoClient(MONGO_URI)
    return client[MONGO_DB]


def build_message_text(client_name: str, infringing_link: str) -> str:
    return (
        "<!channel> Great news! :tada: We have removed the following link for "
        f"{client_name}. :muscle:\n\n"
        f"URL : {infringing_link}"
    )


def read_png_from_gridfs(
    db,
    doc: Dict[str, Any],
) -> Optional[Tuple[bytes, str]]:
    """Same GridFS read path as export_screenshots.py."""
    fid = doc.get("screenshot_gridfs_id")
    if not fid:
        return None
    fname = doc.get("screenshot_filename") or f"{fid}.png"
    try:
        bucket = GridFSBucket(db, bucket_name=GRIDFS_BUCKET_NAME)
        buf = io.BytesIO()
        bucket.download_to_stream(fid, buf)
        return buf.getvalue(), fname
    except Exception:
        return None


def delete_gridfs_file(db, file_id: Any) -> None:
    if not file_id:
        return
    try:
        bucket = GridFSBucket(db, bucket_name=GRIDFS_BUCKET_NAME)
        bucket.delete(file_id)
    except Exception:
        pass


def slack_post_json(token: str, method: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    url = f"{SLACK_API_BASE}/{method}"
    r = requests.post(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json; charset=utf-8",
        },
        data=json.dumps(payload),
        timeout=120,
    )
    r.raise_for_status()
    body = r.json()
    if not body.get("ok"):
        raise RuntimeError(body.get("error", r.text))
    return body


def slack_get_upload_url_external(
    token: str, filename: str, length: int, run_id: str, client_name: str, channel_id: str
) -> Tuple[str, str]:
    url = f"{SLACK_API_BASE}/files.getUploadURLExternal"
    r = requests.post(
        url,
        headers={"Authorization": f"Bearer {token}"},
        data={"filename": filename, "length": str(length)},
        timeout=60,
    )
    r.raise_for_status()
    body = r.json()
    if not body.get("ok"):
        raise RuntimeError(body.get("error", r.text))
    upload_url = body.get("upload_url")
    file_id = body.get("file_id")
    if not upload_url or not file_id:
        raise RuntimeError("files.getUploadURLExternal missing upload_url or file_id")
    # #region agent log
    debug_log(
        run_id,
        "H2",
        "slack_removed_notifier.py:slack_get_upload_url_external",
        "slack returned upload url",
        {
            "client_name": client_name,
            "channel_id": channel_id,
            "filename": filename,
            "length": length,
            "file_id": str(file_id),
            "ok": bool(body.get("ok")),
        },
    )
    # #endregion
    return upload_url, file_id


def slack_upload_bytes_to_url(upload_url: str, png_bytes: bytes, filename: str) -> None:
    r = requests.put(
        upload_url,
        data=png_bytes,
        headers={"Content-Type": "image/png"},
        timeout=120,
    )
    r.raise_for_status()


def slack_complete_upload_external(
    token: str,
    file_id: str,
    title: str,
    channel_id: str,
    initial_comment: str,
    run_id: str,
    client_name: str,
) -> Dict[str, Any]:
    """
    Complete external upload and share into a channel.
    Uses form-encoded body because Slack expects `files` as a JSON string.
    """
    url = f"{SLACK_API_BASE}/files.completeUploadExternal"
    r = requests.post(
        url,
        headers={"Authorization": f"Bearer {token}"},
        data={
            "files": json.dumps([{"id": file_id, "title": title}]),
            "channel_id": channel_id,
            "initial_comment": initial_comment,
        },
        timeout=60,
    )
    r.raise_for_status()
    body = r.json()
    if not body.get("ok"):
        raise RuntimeError(body.get("error", r.text))

    # Guard against false positives where upload completes but is not shared
    # into the requested channel.
    files = body.get("files") or []
    if files:
        shares = (files[0] or {}).get("shares") or {}
        shared_ids = set()
        for scope in ("public", "private"):
            channels = (shares.get(scope) or {}).keys()
            for ch in channels:
                shared_ids.add(str(ch))
        if shared_ids and str(channel_id) not in shared_ids:
            raise RuntimeError(
                f"upload completed but not shared to expected channel {channel_id}"
            )
        # #region agent log
        debug_log(
            run_id,
            "H1",
            "slack_removed_notifier.py:slack_complete_upload_external",
            "upload completion response",
            {
                "client_name": client_name,
                "channel_id": channel_id,
                "file_id": str(file_id),
                "has_files": bool(files),
                "shared_ids": sorted(shared_ids),
            },
        )
        # #endregion
    else:
        # #region agent log
        debug_log(
            run_id,
            "H1",
            "slack_removed_notifier.py:slack_complete_upload_external",
            "upload completion had no files payload",
            {
                "client_name": client_name,
                "channel_id": channel_id,
                "file_id": str(file_id),
            },
        )
        # #endregion
    return body


def slack_chat_post_message(token: str, channel_id: str, text: str) -> None:
    slack_post_json(
        token,
        "chat.postMessage",
        {"channel": channel_id, "text": text},
    )


def send_slack_for_removed_row(
    token: str,
    channel_id: str,
    client_name: str,
    infringing_link: str,
    png: Optional[Tuple[bytes, str]],
    run_id: str,
) -> None:
    text = build_message_text(client_name, infringing_link)
    # #region agent log
    debug_log(
        run_id,
        "H3",
        "slack_removed_notifier.py:send_slack_for_removed_row",
        "prepared slack payload",
        {
            "client_name": client_name,
            "channel_id": channel_id,
            "link": infringing_link,
            "png_present": bool(png),
        },
    )
    # #endregion
    if png:
        png_bytes, filename = png
        upload_url, file_id = slack_get_upload_url_external(
            token, filename, len(png_bytes), run_id, client_name, channel_id
        )
        slack_upload_bytes_to_url(upload_url, png_bytes, filename)
        slack_complete_upload_external(
            token, file_id, filename, channel_id, text, run_id, client_name
        )
    else:
        slack_chat_post_message(token, channel_id, text)


def fetch_removed_docs(
    collection,
    client_name: Optional[str],
    limit: int,
) -> List[Dict[str, Any]]:
    q: Dict[str, Any] = {
        "status": STATUS_REMOVED,
        "infringing_link": {"$type": "string", "$ne": ""},
    }
    if client_name:
        q["client_name"] = client_name
    cur = collection.find(q)
    if limit > 0:
        cur = cur.limit(limit)
    return list(cur)


def apply_success_update(
    collection,
    db,
    doc: Dict[str, Any],
    dry_run: bool,
) -> None:
    """After successful Slack: set Updated + unset screenshot fields, then delete GridFS file."""
    _id = doc["_id"]
    fid = doc.get("screenshot_gridfs_id")

    if dry_run:
        return

    unset = {k: "" for k in SCREENSHOT_UNSET_FIELDS}
    result = collection.update_one(
        {"_id": _id, "status": STATUS_REMOVED},
        {
            "$set": {
                "status": STATUS_UPDATED,
                "slack_notified_at": utc_now_iso(),
            },
            "$unset": unset,
        },
    )
    if result.modified_count and fid:
        delete_gridfs_file(db, fid)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Notify Slack for Removed rows; set Updated and delete screenshot on success"
    )
    parser.add_argument(
        "--client",
        type=str,
        default=None,
        help='Only rows for this client_name (e.g. "Breckie Hill")',
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Max documents to process (0 = no limit)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print actions only; do not call Slack or update MongoDB",
    )
    args = parser.parse_args()

    db = get_db()
    collection = db[MONGO_COLLECTION]

    try:
        slack_routing = fetch_client_slack_routing()
    except Exception as exc:
        raise SystemExit(f"Failed to load Airtable Slack routing: {exc}") from exc

    docs = fetch_removed_docs(collection, args.client, args.limit)
    run_id = f"run-{int(time.time())}"
    print(f"Removed rows to notify: {len(docs)}")
    # #region agent log
    debug_log(
        run_id,
        "H4",
        "slack_removed_notifier.py:main",
        "starting notifier run",
        {"removed_docs": len(docs), "client_filter": args.client or "", "limit": args.limit},
    )
    # #endregion

    ok_count = 0
    skip_count = 0
    err_count = 0

    for doc in docs:
        cname = doc.get("client_name") or "(unnamed)"
        link = (doc.get("infringing_link") or "").strip()
        info = slack_routing.get(cname)
        if not info:
            print(f"[skip] {cname!r} — no channel_id in Airtable for this client")
            skip_count += 1
            continue
        ch = info["channel_id"]
        cust = info.get("customer")
        env_name, cust_skip = env_name_for_customer(cust)
        if env_name is None:
            print(f"[skip] {cname!r} — {cust_skip}")
            skip_count += 1
            continue

        token = os.environ.get(env_name, "").strip()
        png = read_png_from_gridfs(db, doc)
        preview = "with PNG" if png else "text only"
        link_disp = link if len(link) <= 100 else link[:100] + "..."
        print(
            f"[notify] {cname} customer={cust!r} token_env={env_name} {preview} -> {link_disp}"
        )

        if args.dry_run:
            ok_count += 1
            continue

        if not token:
            print(f"[skip] {cname!r} — {env_name} is not set in environment")
            skip_count += 1
            continue

        try:
            send_slack_for_removed_row(token, ch, cname, link, png, run_id)
            apply_success_update(collection, db, doc, dry_run=False)
            ok_count += 1
            print(f"  -> Updated + screenshot cleanup (if any)")
            # #region agent log
            debug_log(
                run_id,
                "H5",
                "slack_removed_notifier.py:main",
                "row marked updated after slack send",
                {"client_name": cname, "channel_id": ch, "link": link},
            )
            # #endregion
        except Exception as exc:
            err_count += 1
            print(f"  -> ERROR: {exc}")

    if args.dry_run:
        print(
            f"\nDone. dry-run rows={ok_count}, skipped_no_channel={skip_count}, errors={err_count}"
        )
    else:
        print(
            f"\nDone. notified_ok={ok_count}, skipped_no_channel={skip_count}, errors={err_count}"
        )


if __name__ == "__main__":
    main()
