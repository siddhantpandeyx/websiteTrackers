"""
Shared DMCA send-time window for removal checkers.

Eligible rows must have ``dmca_sent_at`` in the rolling interval
``[now - DMCA_LOOKBACK_DAYS, now)`` (UTC, ISO strings for Mongo).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Tuple

DMCA_LOOKBACK_DAYS = 4


def dmca_sent_at_window_iso() -> Tuple[str, str]:
    """Return ``(not_before_iso, now_iso)`` for Mongo query and logging."""
    now = datetime.now(timezone.utc)
    not_before = now - timedelta(days=DMCA_LOOKBACK_DAYS)
    return not_before.isoformat(), now.isoformat()


def dmca_sent_at_mongo_filter() -> Dict[str, Any]:
    """Mongo fragment: ``dmca_sent_at`` within the last ``DMCA_LOOKBACK_DAYS`` days."""
    lo, hi = dmca_sent_at_window_iso()
    return {"dmca_sent_at": {"$gte": lo, "$lt": hi}}
