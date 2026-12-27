"""Validation helpers shared by DealPulse Flink jobs and unit tests.

These functions intentionally have no PyFlink dependency, so they can be
tested in the project's regular Python environment.
"""

from __future__ import annotations

import json
from typing import Any


REQUIRED_ENVELOPE_FIELDS = (
    "event_id",
    "event_type",
    "schema_version",
    "occurred_at",
    "produced_at",
    "source",
    "entity_id",
    "payload",
)


def is_valid_event_json(raw_event: str) -> bool:
    """Return True when raw_event is valid JSON with a valid DealPulse envelope."""
    try:
        event: Any = json.loads(raw_event)
    except (TypeError, json.JSONDecodeError):
        return False

    if not isinstance(event, dict):
        return False

    if any(not isinstance(event.get(field), str) or not event[field].strip()
           for field in REQUIRED_ENVELOPE_FIELDS[:-1]):
        return False

    return isinstance(event.get("payload"), dict)
