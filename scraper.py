"""
Compatibility shim: canonical scraper module is ``scrapers.tnaflix_scraper``.
Imports across the repo use ``from scraper import ...`` (email worker, screenshot worker).
"""

from airtable_clients import fetch_client_channel_map, fetch_client_slack_routing
from scrapers.tnaflix_scraper import (  # noqa: F401
    STATUS_DETECTED,
    STATUS_IN_PROGRESS,
    STATUS_REMOVED,
    STATUS_UPDATED,
    ensure_link_status_field,
)
