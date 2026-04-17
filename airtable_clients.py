"""
Shared Airtable access and scraper client selection.

All site scrapers should use :func:`fetch_airtable_records` and :func:`get_active_clients`
from this module so client filtering stays in one place.

Scraper client filters are **declarative**: each rule is ANDed. For a given field, use a
**string** for one allowed value, or a **tuple of strings** for OR (e.g. two agencies).
Edit :data:`SCRAPER_CLIENT_FILTERS` to change which rows are processed.

Requires: ``AIRTABLE_API_KEY`` in the environment.
"""
from __future__ import annotations

import os
from typing import Any, Dict, List, Optional, Tuple, Union

import requests
from dotenv import load_dotenv

load_dotenv()

AIRTABLE_API_KEY = os.environ.get("AIRTABLE_API_KEY", "")
AIRTABLE_BASE_ID = "appAj9t0FTPDTWDW4"
AIRTABLE_TABLE_ID = "tblG4ySfi13Qh0LDM"
AIRTABLE_URL = f"https://api.airtable.com/v0/{AIRTABLE_BASE_ID}/{AIRTABLE_TABLE_ID}"
AIRTABLE_FIELDS = [
    "client_name",
    "search_terms",
    "overall_status",
    "Plan",
    "agency",
    "onlyfans",
    "tiktok",
    "instagram",
    "channel_id",
    "customer",
]

# ── Declarative filters for scrapers ───────────────────────────────────────────
# Each rule is (field_name, expected). AND across rules.
#   expected is a str  -> field must equal that value exactly.
#   expected is a tuple of str -> field must equal one of them (OR).
# Values are compared after strip(); Airtable list fields use the first element.

FilterExpected = Union[str, Tuple[str, ...]]
ScraperFilterRule = Tuple[str, FilterExpected]
ScraperFilters = Tuple[ScraperFilterRule, ...]

SCRAPER_CLIENT_FILTERS: ScraperFilters = (
    ("overall_status", "active"),
    #("Plan", "VIP"),
    ("customer", ("Takedowns","MOXY","UNLEASH","Fanfix")),
)


def _field_value_str(fields: Dict[str, Any], field_name: str) -> str:
    v = fields.get(field_name, "")
    if isinstance(v, list):
        v = v[0] if v else ""
    return str(v).strip()


def _field_matches_expected(actual: str, expected: FilterExpected) -> bool:
    if isinstance(expected, tuple):
        return actual in expected
    return actual == expected


def _expected_description(expected: FilterExpected) -> str:
    if isinstance(expected, tuple):
        return f"one of {expected!r}"
    return repr(expected)


def record_matches_scraper_filters(
    fields: Dict[str, Any],
    filters: ScraperFilters = SCRAPER_CLIENT_FILTERS,
) -> Tuple[bool, Optional[str]]:
    """
    Apply AND rules. Returns (True, None) if the record qualifies, else (False, reason).
    """
    for field_name, expected in filters:
        actual = _field_value_str(fields, field_name)
        if not _field_matches_expected(actual, expected):
            display = repr(actual) if actual else "'(empty)'"
            return False, f"{field_name} is {display}, not {_expected_description(expected)}"
    return True, None


def fetch_airtable_records() -> List[Dict[str, Any]]:
    """Fetch all records from Airtable, handling pagination."""
    if not AIRTABLE_API_KEY:
        raise RuntimeError("AIRTABLE_API_KEY not set. Add it to your .env file.")

    headers = {"Authorization": f"Bearer {AIRTABLE_API_KEY}"}
    params: Dict[str, Any] = {"fields[]": AIRTABLE_FIELDS}
    all_records: List[Dict[str, Any]] = []
    offset = None

    while True:
        if offset:
            params["offset"] = offset
        resp = requests.get(AIRTABLE_URL, headers=headers, params=params, timeout=15)
        if resp.status_code == 401:
            raise RuntimeError(
                "Airtable returned 401 Unauthorized. "
                "Check that AIRTABLE_API_KEY in your .env file is valid."
            )
        resp.raise_for_status()
        data = resp.json()
        all_records.extend(data.get("records", []))
        offset = data.get("offset")
        if not offset:
            break

    return all_records


def fetch_client_slack_routing() -> Dict[str, Dict[str, Any]]:
    """
    Map client_name -> {channel_id, customer} from Airtable (tblG4ySfi13Qh0LDM).
    customer is the raw Airtable value (case-sensitive). Used by slack_removed_notifier.
    """
    records = fetch_airtable_records()
    out: Dict[str, Dict[str, Any]] = {}
    for rec in records:
        fields = rec.get("fields") or {}
        name = (fields.get("client_name") or "").strip()
        raw_ch = fields.get("channel_id")
        if isinstance(raw_ch, list):
            raw_ch = raw_ch[0] if raw_ch else None
        if not name or raw_ch is None or raw_ch == "":
            continue
        raw_cust = fields.get("customer")
        if isinstance(raw_cust, list):
            raw_cust = raw_cust[0] if raw_cust else None
        if raw_cust is not None and str(raw_cust).strip() != "":
            customer = str(raw_cust).strip()
        else:
            customer = None
        out[name] = {
            "channel_id": str(raw_ch).strip(),
            "customer": customer,
        }
    return out


def fetch_client_channel_map() -> Dict[str, str]:
    """
    Map client_name -> Slack channel_id only (backward compat).
    """
    routing = fetch_client_slack_routing()
    return {k: v["channel_id"] for k, v in routing.items()}


def parse_search_terms_csv(raw: Any) -> List[str]:
    """Split Airtable search_terms on commas; trim; drop empties."""
    raw_terms = raw if isinstance(raw, str) else (raw or "")
    return [t.strip() for t in raw_terms.split(",") if t.strip()]


def get_active_clients(
    records: List[Dict[str, Any]],
    filters: ScraperFilters = SCRAPER_CLIENT_FILTERS,
) -> List[Dict[str, Any]]:
    """
    Rows that pass all ``filters`` AND have at least one search term become client dicts.
    """
    clients: List[Dict[str, Any]] = []
    for rec in records:
        fields = rec.get("fields", {})
        client_name = fields.get("client_name", "(unnamed)")

        ok, reason = record_matches_scraper_filters(fields, filters)
        if not ok:
            print(f"[skip] {client_name} — {reason}")
            continue

        terms = parse_search_terms_csv(fields.get("search_terms", ""))
        if not terms:
            print(f"[skip] {client_name} — no search terms defined")
            continue

        clients.append(
            {
                "client_name": client_name,
                "search_terms": terms,
                "onlyfans": fields.get("onlyfans", ""),
                "tiktok": fields.get("tiktok", ""),
                "instagram": fields.get("instagram", ""),
            }
        )

    return clients
