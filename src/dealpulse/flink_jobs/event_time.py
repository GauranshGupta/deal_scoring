"""Event-time parsing and validation helpers for DealPulse event envelopes."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Optional


def get_event_timestamp_error(raw_event: str) -> Optional[str]:
    """Return a reason when occurred_at is missing, invalid, or timezone-naive."""
    try:
        event: Any = json.loads(raw_event)
    except (TypeError, json.JSONDecodeError):
        return "INVALID_JSON"

    if not isinstance(event, dict):
        return "EVENT_MUST_BE_JSON_OBJECT"

    occurred_at = event.get("occurred_at")
    if not isinstance(occurred_at, str) or not occurred_at.strip():
        return "MISSING_OR_INVALID_FIELD:occurred_at"

    normalized = occurred_at.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"

    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return "INVALID_OCCURRED_AT_FORMAT"

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return "OCCURRED_AT_MUST_INCLUDE_TIMEZONE"

    return None


def parse_event_timestamp_ms(raw_event: str) -> Optional[int]:
    """Return occurred_at as epoch milliseconds, or None if it is invalid."""
    if get_event_timestamp_error(raw_event) is not None:
        return None

    event: Any = json.loads(raw_event)
    normalized = event["occurred_at"].strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    parsed = datetime.fromisoformat(normalized)
    return int(parsed.timestamp() * 1000)
