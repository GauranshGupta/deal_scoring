"""Validation helpers shared by DealPulse Flink jobs and unit tests."""

from __future__ import annotations

import json
from typing import Any, Optional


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


def get_event_validation_error(raw_event: str) -> Optional[str]:
    """Return a reason when raw_event violates the common event envelope."""
    try:
        event: Any = json.loads(raw_event)
    except (TypeError, json.JSONDecodeError):
        return "INVALID_JSON"

    if not isinstance(event, dict):
        return "EVENT_MUST_BE_JSON_OBJECT"

    for field in REQUIRED_ENVELOPE_FIELDS[:-1]:
        value = event.get(field)
        if not isinstance(value, str) or not value.strip():
            return f"MISSING_OR_INVALID_FIELD:{field}"

    if not isinstance(event.get("payload"), dict):
        return "PAYLOAD_MUST_BE_JSON_OBJECT"

    return None


def is_valid_event_json(raw_event: str) -> bool:
    """Return True when raw_event is valid JSON with a valid DealPulse envelope."""
    return get_event_validation_error(raw_event) is None
