"""
Send DMCA notices via Gmail API, grouped by (client_name, email) from MongoDB scraper_table.

Requires:
  - authenticate.py + credentials.json + token.json in this directory
  - MONGO_URI in .env (repo root or email_service/.env)
  - GMAIL_USER or GMAIL_FROM: MIME From — must match Gmail "Send mail as" for the OAuth account

Optional env:
  - DMCA_REPLY_TO (e.g. dmca@contentarmour.com)
  - DMCA_SLEEP_MIN / DMCA_SLEEP_MAX (seconds between sends, default 45–60)
  - DMCA_TEST_TO: override recipient when using --test (default: siddhant@venustech.ai)
  - DMCA_RESEND_AFTER_HOURS: re-eligible In Progress rows after this many hours (default 36)

CLI:
  - --test: only clients "Breckie Hill" and "Melissa Mustafaa"; send to DMCA_TEST_TO only;
            never use document email; 30–40s random delay between sends; no dmca_sent_at update.

On Gmail send failure, skips the group (no Mongo update; status stays Detected), waits 10s, continues.

scraper_table.status: Detected + no dmca_sent_at → eligible. In Progress → eligible again only if
dmca_sent_at is strictly older than DMCA_RESEND_AFTER_HOURS. Removed / Updated are skipped (unless
--force-resend). See scraper.STATUS_*.
"""
from __future__ import annotations

import argparse
import base64
import html
import os
import random
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Any, DefaultDict, Dict, List, Tuple

from dotenv import load_dotenv
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from pymongo import MongoClient

_EMAIL_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _EMAIL_DIR.parent
if str(_EMAIL_DIR) not in sys.path:
    sys.path.insert(0, str(_EMAIL_DIR))
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

load_dotenv(_REPO_ROOT / ".env")
load_dotenv(_EMAIL_DIR / ".env")

from authenticate import authenticate_gmail  # noqa: E402
from scraper import (  # noqa: E402
    STATUS_IN_PROGRESS,
    STATUS_REMOVED,
    STATUS_UPDATED,
    ensure_link_status_field,
)

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "websiteTrackers"
MONGO_COLLECTION = "scraper_table"

# MIME From must match an address Gmail allows for the signed-in Google account.
GMAIL_USER = os.environ.get("GMAIL_USER", "").strip()
GMAIL_FROM = os.environ.get("GMAIL_FROM", "").strip()
GMAIL_FROM_ADDR = GMAIL_USER or GMAIL_FROM

DMCA_REPLY_TO = os.environ.get("DMCA_REPLY_TO", "").strip()

# Test sends only — never the site inbox from MongoDB
DEFAULT_TEST_RECIPIENT = "siddhant@venustech.ai"
DMCA_TEST_TO = os.environ.get("DMCA_TEST_TO", DEFAULT_TEST_RECIPIENT).strip() or DEFAULT_TEST_RECIPIENT

SLEEP_MIN = float(os.environ.get("DMCA_SLEEP_MIN", "45"))
SLEEP_MAX = float(os.environ.get("DMCA_SLEEP_MAX", "60"))

DMCA_RESEND_AFTER_HOURS = float(os.environ.get("DMCA_RESEND_AFTER_HOURS", "36"))

# --test only: these two clients, 30–40s between sends
TEST_CLIENT_ALLOWLIST = frozenset({"Breckie Hill", "Melissa Mustafaa"})
TEST_SLEEP_MIN = 30.0
TEST_SLEEP_MAX = 40.0

# Pause before next group after a failed Gmail send
SEND_FAILURE_SLEEP_SEC = 10.0

DMCA_SUBJECT_PREFIX = "URGENT ACTION REQUIRED - DMCA Copyright Notice"

# Legal body — wording fixed per product request
DMCA_TEMPLATE = """To whomsoever it may concern,

I am writing on behalf of my client, {name}, to notify you of the copyright infringement and unlawful use of their copyrighted material that appears on your website.

The infringing material, which belongs to my client, includes media (photos and videos) taken from their premium content on their OnlyFans account and other platforms.

The infringing material appears at the following location(s) on your website:

{formatted_links}

The original material is available at the following locations:

{formatted_original_links}

I demand that you immediately remove this infringing material from your website and inform the infringer to cease any further posting of the infringing material to your server in the future. Failure to do so will result in legal action being taken against you, including but not limited to an action for copyright infringement in accordance with the Digital Millennium Copyright Act (DMCA), 17 U.S.C. § 512, et seq.

I have a good faith belief that the use of the infringing material on your website is not authorized by the copyright owner, its agent, or the law. I swear, under penalty of perjury, that the information in this notification is accurate and that I am the authorized agent of the copyright owner.

Notice:

Please be advised that any unauthorized use of our client's copyrighted material on your website or any other platform, regardless of whether it is re-uploaded or newly obtained, will result in immediate and severe legal action being taken against you. Any damages incurred, including but not limited to statutory damages, attorney's fees, and any other costs associated with enforcing our client's rights under the DMCA will be sought. We will not hesitate to take all necessary measures to protect our client's rights, including but not limited to obtaining injunctive relief and seeking criminal prosecution. We strongly advise you to cease any unauthorized use of our client's copyrighted material immediately and refrain from any further infringement to avoid any legal repercussions.

If you have any questions, please contact me directly at dmca@contentarmour.com

Sincerely,
Garrett Keith
"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_dmca_sent_at(raw: Any) -> datetime | None:
    """Parse dmca_sent_at (ISO string or datetime) to aware UTC; None if missing or unparseable."""
    if raw is None or raw == "":
        return None
    if isinstance(raw, datetime):
        dt = raw
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None
        try:
            if s.endswith("Z"):
                s = s[:-1] + "+00:00"
            dt = datetime.fromisoformat(s)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except ValueError:
            return None
    return None


def doc_needs_dmca_send(doc: Dict[str, Any], now_utc: datetime) -> bool:
    """
    Whether this row should be included in a normal (non-force-resend) DMCA batch.
    Removed/Updated: never. No dmca_sent_at: yes. In Progress: yes only if last send
    was strictly more than DMCA_RESEND_AFTER_HOURS ago (or timestamp unparseable).
    Detected (or other) with dmca_sent_at set: no.
    """
    status = doc.get("status")
    if status in (STATUS_REMOVED, STATUS_UPDATED):
        return False

    sent_raw = doc.get("dmca_sent_at")
    if not sent_raw:
        return True

    if status == STATUS_IN_PROGRESS:
        sent = parse_dmca_sent_at(sent_raw)
        if sent is None:
            return True
        return (now_utc - sent) > timedelta(hours=DMCA_RESEND_AFTER_HOURS)

    return False


def get_collection():
    client = MongoClient(MONGO_URI)
    coll = client[MONGO_DB][MONGO_COLLECTION]
    ensure_link_status_field(coll)
    return coll


def fetch_and_group(
    collection,
    client_filter: str | None,
    force_resend: bool,
) -> List[Tuple[str, str, List[Dict[str, Any]]]]:
    """
    Returns list of (client_name, email, pending_docs) for groups that need a send.
    pending_docs: rows per doc_needs_dmca_send (or all in group if force_resend).
    """
    query: Dict[str, Any] = {
        "email": {"$type": "string", "$ne": ""},
        "infringing_link": {"$type": "string", "$ne": ""},
    }
    if client_filter:
        query["client_name"] = client_filter

    cursor = collection.find(query)

    raw_groups: DefaultDict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
    for doc in cursor:
        key = (doc.get("client_name") or "(unnamed)", doc.get("email") or "")
        raw_groups[key].append(doc)

    out: List[Tuple[str, str, List[Dict[str, Any]]]] = []
    for (cname, email), docs in raw_groups.items():
        if not email:
            continue
        if force_resend:
            pending = docs
        else:
            now_utc = datetime.now(timezone.utc)
            pending = [d for d in docs if doc_needs_dmca_send(d, now_utc)]
        if pending:
            out.append((cname, email, pending))
    return out


def _ordered_infringing_urls(docs: List[Dict[str, Any]]) -> List[str]:
    seen = set()
    ordered: List[str] = []
    for d in docs:
        u = (d.get("infringing_link") or "").strip()
        if u and u not in seen:
            seen.add(u)
            ordered.append(u)
    return ordered


def format_numbered_links(docs: List[Dict[str, Any]]) -> str:
    return "\n".join(
        f"{i}. {url}" for i, url in enumerate(_ordered_infringing_urls(docs), start=1)
    )


def pick_socials(docs: List[Dict[str, Any]]) -> Tuple[str, str, str]:
    """First non-empty onlyfans / tiktok / instagram across the group."""
    of, tt, ig = "", "", ""
    for d in docs:
        if not of and (d.get("onlyfans") or "").strip():
            of = d["onlyfans"].strip()
        if not tt and (d.get("tiktok") or "").strip():
            tt = d["tiktok"].strip()
        if not ig and (d.get("instagram") or "").strip():
            ig = d["instagram"].strip()
        if of and tt and ig:
            break
    return of, tt, ig


def _ordered_social_urls(onlyfans: str, tiktok: str, instagram: str) -> List[str]:
    out: List[str] = []
    for x in (onlyfans, tiktok, instagram):
        u = (x or "").strip()
        if u:
            out.append(u)
    return out


def format_numbered_socials(onlyfans: str, tiktok: str, instagram: str) -> str:
    lines = _ordered_social_urls(onlyfans, tiktok, instagram)
    return "\n".join(f"{i}. {url}" for i, url in enumerate(lines, start=1))


def _html_ol_link_block(urls: List[str]) -> str:
    parts: List[str] = []
    for u in urls:
        u = u.strip()
        if not u:
            continue
        esc_text = html.escape(u)
        if u.lower().startswith(("http://", "https://")):
            esc_attr = html.escape(u, quote=True)
            parts.append(f'<li><a href="{esc_attr}">{esc_text}</a></li>\n')
        else:
            parts.append(f"<li>{esc_text}</li>\n")
    inner = "".join(parts)
    return f"<ol>\n{inner}</ol>\n" if inner else "<p></p>\n"


def build_body(client_name: str, docs: List[Dict[str, Any]]) -> str:
    formatted_links = format_numbered_links(docs)
    onlyfans, tiktok, instagram = pick_socials(docs)
    formatted_original_links = format_numbered_socials(onlyfans, tiktok, instagram)
    return DMCA_TEMPLATE.format(
        name=client_name or "N/A",
        formatted_links=formatted_links,
        formatted_original_links=formatted_original_links,
    )


def build_body_html(client_name: str, docs: List[Dict[str, Any]]) -> str:
    name_esc = html.escape(client_name or "N/A")
    urls = _ordered_infringing_urls(docs)
    onlyfans, tiktok, instagram = pick_socials(docs)
    social_urls = _ordered_social_urls(onlyfans, tiktok, instagram)

    links_block = _html_ol_link_block(urls)
    social_block = _html_ol_link_block(social_urls)

    # Static legal copy — mirrors DMCA_TEMPLATE; § safe as UTF-8 in HTML
    body_inner = f"""<p>To whomsoever it may concern,</p>

<p>I am writing on behalf of my client, {name_esc}, to notify you of the copyright infringement and unlawful use of their copyrighted material that appears on your website.</p>

<p>The infringing material, which belongs to my client, includes media (photos and videos) taken from their premium content on their OnlyFans account and other platforms.</p>

<p>The infringing material appears at the following location(s) on your website:</p>

{links_block}
<p>The original material is available at the following locations:</p>

{social_block}
<p>I demand that you immediately remove this infringing material from your website and inform the infringer to cease any further posting of the infringing material to your server in the future. Failure to do so will result in legal action being taken against you, including but not limited to an action for copyright infringement in accordance with the Digital Millennium Copyright Act (DMCA), 17 U.S.C. § 512, et seq.</p>

<p>I have a good faith belief that the use of the infringing material on your website is not authorized by the copyright owner, its agent, or the law. I swear, under penalty of perjury, that the information in this notification is accurate and that I am the authorized agent of the copyright owner.</p>

<p><strong>Notice:</strong></p>

<p>Please be advised that any unauthorized use of our client's copyrighted material on your website or any other platform, regardless of whether it is re-uploaded or newly obtained, will result in immediate and severe legal action being taken against you. Any damages incurred, including but not limited to statutory damages, attorney's fees, and any other costs associated with enforcing our client's rights under the DMCA will be sought. We will not hesitate to take all necessary measures to protect our client's rights, including but not limited to obtaining injunctive relief and seeking criminal prosecution. We strongly advise you to cease any unauthorized use of our client's copyrighted material immediately and refrain from any further infringement to avoid any legal repercussions.</p>

<p>If you have any questions, please contact me directly at <a href="mailto:dmca@contentarmour.com">dmca@contentarmour.com</a></p>

<p>Sincerely,<br>Garrett Keith</p>
"""
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<style>
body {{ font-family: sans-serif; margin: 0; }}
</style>
</head>
<body>
{body_inner}
</body>
</html>
"""


def build_message(
    to_addr: str,
    from_addr: str,
    reply_to: str | None,
    subject: str,
    body_plain: str,
    body_html: str,
) -> EmailMessage:
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = from_addr
    msg["To"] = to_addr
    if reply_to:
        msg["Reply-To"] = reply_to
    msg.set_content(body_plain, charset="utf-8")
    msg.add_alternative(body_html, subtype="html")
    return msg


def send_gmail_raw(service, msg: EmailMessage) -> Dict[str, Any]:
    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode("utf-8")
    return (
        service.users()
        .messages()
        .send(userId="me", body={"raw": raw})
        .execute()
    )


def mark_sent(collection, doc_ids: List[Any], message_id: str | None) -> None:
    update = {
        "$set": {
            "dmca_sent_at": utc_now_iso(),
            "dmca_gmail_message_id": message_id or "",
            "status": STATUS_IN_PROGRESS,
        }
    }
    collection.update_many({"_id": {"$in": doc_ids}}, update)


def main() -> None:
    parser = argparse.ArgumentParser(description="Send DMCA emails via Gmail API (MongoDB scraper_table)")
    parser.add_argument("--dry-run", action="store_true", help="Print actions only; do not send")
    parser.add_argument("--client", type=str, default=None, help="Only this client_name")
    parser.add_argument("--limit", type=int, default=0, help="Max groups to process (0 = all)")
    parser.add_argument(
        "--force-resend",
        action="store_true",
        help="Include every row in each group (ignores 36h / status gating on dmca_sent_at)",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help=(
            f"Test mode: only {', '.join(sorted(TEST_CLIENT_ALLOWLIST))}; "
            f"To={DEFAULT_TEST_RECIPIENT} (or DMCA_TEST_TO); "
            f"{TEST_SLEEP_MIN:.0f}–{TEST_SLEEP_MAX:.0f}s between sends; no dmca_sent_at"
        ),
    )
    args = parser.parse_args()

    if not args.dry_run and not GMAIL_FROM_ADDR:
        raise SystemExit(
            "GMAIL_USER or GMAIL_FROM must be set in .env (must match Gmail 'Send mail as')."
        )

    collection = get_collection()
    groups = fetch_and_group(collection, args.client, args.force_resend)

    if args.test:
        before = len(groups)
        groups = [g for g in groups if g[0] in TEST_CLIENT_ALLOWLIST]
        print(
            f"Test allowlist: {sorted(TEST_CLIENT_ALLOWLIST)} "
            f"({before} -> {len(groups)} group(s) after filter)"
        )

    if args.limit > 0:
        groups = groups[: args.limit]

    print(f"Groups to process: {len(groups)}")
    if not groups:
        return

    service = None
    if not args.dry_run:
        creds = authenticate_gmail()
        service = build("gmail", "v1", credentials=creds)

    for idx, (cname, doc_email, pending_docs) in enumerate(groups):
        doc_ids = [d["_id"] for d in pending_docs]
        body = build_body(cname, pending_docs)
        subject = DMCA_SUBJECT_PREFIX
        if args.test:
            subject = f"[TEST] {subject}"
        link_count = len(format_numbered_links(pending_docs).splitlines())

        if args.test:
            to_addr = DMCA_TEST_TO
            print(
                f"\n[{idx + 1}/{len(groups)}] client={cname!r} "
                f"to={to_addr!r} (TEST — doc email {doc_email!r} not used) links={link_count}"
            )
        else:
            to_addr = doc_email
            print(f"\n[{idx + 1}/{len(groups)}] client={cname!r} to={to_addr!r} links={link_count}")

        body_html = build_body_html(cname, pending_docs)

        if args.dry_run:
            print(f"  subject: {subject}")
            print(f"  body chars (plain): {len(body)}")
            print(f"  body chars (html): {len(body_html)}")
            continue

        msg = build_message(
            to_addr=to_addr,
            from_addr=GMAIL_FROM_ADDR,
            reply_to=DMCA_REPLY_TO or None,
            subject=subject,
            body_plain=body,
            body_html=body_html,
        )
        send_ok = False
        try:
            result = send_gmail_raw(service, msg)
            mid = result.get("id", "")
            print(f"  sent message id: {mid}")
            if not args.test:
                mark_sent(collection, doc_ids, mid)
            else:
                print("  (test mode: dmca_sent_at not updated)")
            send_ok = True
        except HttpError as exc:
            # Gmail API rejection (quota, invalid From, etc.)
            print(f"  [send failed] {exc!s} — skipping group; status unchanged")
        except Exception as exc:
            # Unexpected errors while sending — do not abort the whole run
            print(f"  [send failed] {exc!s} — skipping group; status unchanged")

        if idx < len(groups) - 1:
            if send_ok:
                if args.test:
                    delay = random.uniform(TEST_SLEEP_MIN, TEST_SLEEP_MAX)
                else:
                    delay = random.uniform(SLEEP_MIN, SLEEP_MAX)
                print(f"  sleeping {delay:.1f}s...")
                time.sleep(delay)
            else:
                print(f"  sleeping {SEND_FAILURE_SLEEP_SEC:.0f}s after failure...")
                time.sleep(SEND_FAILURE_SLEEP_SEC)

    print("\nDone.")


if __name__ == "__main__":
    main()
