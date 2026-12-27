"""Event-time parsing helpers for DealPulse event envelopes."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Optional


def parse_event_timestamp_ms(raw_event: str) -> Optional[int]:
    """Return occurred_at as epoch milliseconds, or None if it is invalid.

    DealPulse event timestamps must be ISO-8601 strings with an explicit
    timezone. Requiring an offset avoids interpreting naive timestamps using
    the machine's local timezone.
    """
    try:
        event: Any = json.loads(raw_event)
    except (TypeError, json.JSONDecodeError):
        return None

    if not isinstance(event, dict):
        return None

    occurred_at = event.get("occurred_at")
    if not isinstance(occurred_at, str) or not occurred_at.strip():
        return None

    try:
        normalized = occurred_at.strip()
        if normalized.endswith("Z"):
            normalized = normalized[:-1] + "+00:00"
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None

    return int(parsed.timestamp() * 1000)
