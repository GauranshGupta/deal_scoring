"""Pure contracts and helpers for resolving recompute requests against snapshots.

A recompute request is a notification, not a historical snapshot. The resolver
uses the latest customer and offer snapshots observed by its Flink operator.
"""
from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any, Mapping, Optional

from dealpulse.scoring.personalized_scorer import score_customer_offer

CUSTOMER_EVENT_TYPES = {"CUSTOMER_PROFILE_CREATED", "CUSTOMER_PREFERENCES_UPDATED"}
OFFER_EVENT_TYPES = {
    "OFFER_CREATED",
    "OFFER_PRICE_UPDATED",
    "OFFER_DISCOUNT_UPDATED",
    "OFFER_AVAILABILITY_CHANGED",
}


def parse_recompute_request(raw: str) -> Optional[dict]:
    """Validate the minimal recompute-request envelope."""
    try:
        value: Any = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return None
    if not isinstance(value, dict):
        return None
    for field in ("request_id", "customer_id", "offer_id"):
        if not isinstance(value.get(field), str) or not value[field].strip():
            return None
    return value


def parse_reference_snapshot(raw: str) -> Optional[dict]:
    """Validate a full customer-profile or offer snapshot event."""
    try:
        event: Any = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return None
    if not isinstance(event, dict) or not isinstance(event.get("payload"), dict):
        return None

    event_type = event.get("event_type")
    payload = event["payload"]
    if event_type in CUSTOMER_EVENT_TYPES:
        entity_id = payload.get("customer_id")
        version = payload.get("profile_version")
        kind = "customer"
    elif event_type in OFFER_EVENT_TYPES:
        entity_id = payload.get("offer_id")
        version = payload.get("offer_version")
        kind = "offer"
    else:
        return None

    if not isinstance(entity_id, str) or not entity_id:
        return None
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        return None
    if event.get("entity_id") != entity_id:
        return None
    return {
        "kind": kind,
        "entity_id": entity_id,
        "version": version,
        "payload": payload,
        "event": event,
    }


def reference_state_key(kind: str, entity_id: str) -> str:
    if kind not in {"customer", "offer"} or not entity_id:
        raise ValueError("kind must be customer or offer and entity_id must be non-empty")
    return f"{kind}:{entity_id}"


def pair_key(customer_id: str, offer_id: str) -> str:
    """Unambiguous, stable key for one customer-offer relationship."""
    return json.dumps([customer_id, offer_id], separators=(",", ":"))


def resolve_recompute_request(
    request: Mapping[str, Any],
    customer_event: Mapping[str, Any],
    offer_event: Mapping[str, Any],
) -> str:
    """Return a deterministic JSON score envelope for the latest supplied snapshots."""
    profile = customer_event["payload"]
    offer = offer_event["payload"]
    if profile.get("customer_id") != request.get("customer_id"):
        raise ValueError("customer snapshot does not match recompute request")
    if offer.get("offer_id") != request.get("offer_id"):
        raise ValueError("offer snapshot does not match recompute request")
    result = score_customer_offer(profile, offer)
    envelope = {
        "request_id": request["request_id"],
        "customer_id": request["customer_id"],
        "offer_id": request["offer_id"],
        "pair_key": pair_key(request["customer_id"], request["offer_id"]),
        "profile_version": profile["profile_version"],
        "offer_version": offer["offer_version"],
        "model_version": result.model_version,
        "result": asdict(result),
    }
    return json.dumps(envelope, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
