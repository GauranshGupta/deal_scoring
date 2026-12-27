"""Pure customer-profile state transition helpers.

Kept independent of PyFlink so state transition rules can be unit tested locally.
"""

from __future__ import annotations

import json
from typing import Any, Optional


SUPPORTED_PROFILE_EVENTS = {
    "CUSTOMER_PROFILE_CREATED",
    "CUSTOMER_PREFERENCES_UPDATED",
}


def parse_customer_profile_event(raw_event: str) -> Optional[dict]:
    """Return a validated customer profile event, otherwise None."""
    try:
        event: Any = json.loads(raw_event)
    except (TypeError, json.JSONDecodeError):
        return None

    if not isinstance(event, dict):
        return None
    if event.get("event_type") not in SUPPORTED_PROFILE_EVENTS:
        return None
    if not isinstance(event.get("event_id"), str) or not event["event_id"]:
        return None
    if not isinstance(event.get("entity_id"), str) or not event["entity_id"]:
        return None
    if not isinstance(event.get("occurred_at"), str) or not event["occurred_at"]:
        return None

    payload = event.get("payload")
    if not isinstance(payload, dict):
        return None
    if payload.get("customer_id") != event["entity_id"]:
        return None

    version = payload.get("profile_version")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        return None

    return event


def should_apply_customer_profile(current_raw: Optional[str], incoming_raw: str) -> bool:
    """Apply only valid profile events with a strictly newer profile_version."""
    incoming = parse_customer_profile_event(incoming_raw)
    if incoming is None:
        return False

    if current_raw is None:
        return True

    current = parse_customer_profile_event(current_raw)
    if current is None:
        # Recover a corrupted state value using a valid incoming event.
        return True

    return incoming["payload"]["profile_version"] > current["payload"]["profile_version"]


def apply_customer_profile(current_raw: Optional[str], incoming_raw: str) -> Optional[str]:
    """Return the new canonical event JSON if incoming should replace current."""
    if not should_apply_customer_profile(current_raw, incoming_raw):
        return current_raw

    event = parse_customer_profile_event(incoming_raw)
    if event is None:
        return current_raw

    return json.dumps(event, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
