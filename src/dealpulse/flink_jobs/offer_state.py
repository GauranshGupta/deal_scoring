"""Pure offer-state transition helpers, independent of PyFlink."""

from __future__ import annotations

import json
from typing import Any, Optional


SUPPORTED_OFFER_EVENTS = {
    "OFFER_CREATED",
    "OFFER_PRICE_UPDATED",
    "OFFER_DISCOUNT_UPDATED",
    "OFFER_AVAILABILITY_CHANGED",
}


def parse_offer_event(raw_event: str) -> Optional[dict]:
    """Parse and validate a full offer snapshot event."""
    try:
        event: Any = json.loads(raw_event)
    except (TypeError, json.JSONDecodeError):
        return None

    if not isinstance(event, dict):
        return None
    if event.get("event_type") not in SUPPORTED_OFFER_EVENTS:
        return None
    for field in ("event_id", "entity_id", "occurred_at"):
        if not isinstance(event.get(field), str) or not event[field]:
            return None

    payload = event.get("payload")
    if not isinstance(payload, dict):
        return None
    if payload.get("offer_id") != event["entity_id"]:
        return None

    version = payload.get("offer_version")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        return None

    required_snapshot_fields = (
        "restaurant_id",
        "canonical_product_id",
        "platform_id",
        "item_name",
        "cuisine",
        "currency",
        "item_price",
        "is_available",
    )
    if any(field not in payload for field in required_snapshot_fields):
        return None
    if not isinstance(payload["is_available"], bool):
        return None
    if not isinstance(payload["item_price"], str) or not payload["item_price"]:
        return None

    return event


def should_apply_offer(current_raw: Optional[str], incoming_raw: str) -> bool:
    """Apply only valid offer snapshots with a strictly higher offer_version."""
    incoming = parse_offer_event(incoming_raw)
    if incoming is None:
        return False
    if current_raw is None:
        return True

    current = parse_offer_event(current_raw)
    if current is None:
        return True

    return incoming["payload"]["offer_version"] > current["payload"]["offer_version"]


def apply_offer_snapshot(current_raw: Optional[str], incoming_raw: str) -> Optional[str]:
    """Return canonical JSON for a newer snapshot, otherwise preserve current."""
    if not should_apply_offer(current_raw, incoming_raw):
        return current_raw

    event = parse_offer_event(incoming_raw)
    if event is None:
        return current_raw

    return json.dumps(event, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def is_valid_offer_event_json(raw_event: str) -> bool:
    """Safe predicate for filtering malformed records before key extraction."""
    return parse_offer_event(raw_event) is not None
