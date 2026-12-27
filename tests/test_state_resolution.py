import json

import pytest

from dealpulse.scoring.state_resolution import (
    pair_key,
    parse_recompute_request,
    parse_reference_snapshot,
    reference_state_key,
    resolve_recompute_request,
)


def profile_event(version=2, customer_id="customer_1"):
    return {
        "event_type": "CUSTOMER_PREFERENCES_UPDATED",
        "event_id": f"profile-{version}",
        "entity_id": customer_id,
        "occurred_at": "2026-12-28T10:00:00Z",
        "payload": {
            "customer_id": customer_id,
            "profile_version": version,
            "preferred_budget": "200",
            "max_budget": "300",
            "preferred_cuisines": {"indian": 1.0},
            "preferred_platforms": {"platform_a": 1.0},
            "preferred_eta_minutes": 30,
            "max_eta_minutes": 60,
            "blocked_restaurants": [],
            "blocked_platforms": [],
            "dietary_constraints": [],
        },
    }


def offer_event(version=3, offer_id="offer_1"):
    return {
        "event_type": "OFFER_PRICE_UPDATED",
        "event_id": f"offer-{version}",
        "entity_id": offer_id,
        "occurred_at": "2026-12-28T10:00:00Z",
        "payload": {
            "offer_id": offer_id,
            "offer_version": version,
            "restaurant_id": "restaurant_1",
            "canonical_product_id": "product_1",
            "platform_id": "platform_a",
            "item_name": "Meal",
            "cuisine": "indian",
            "currency": "INR",
            "item_price": "150",
            "is_available": True,
            "estimated_delivery_minutes": 25,
        },
    }


def test_recompute_request_requires_ids():
    assert parse_recompute_request(json.dumps({
        "request_id": "r1", "customer_id": "c1", "offer_id": "o1"
    }))["request_id"] == "r1"
    assert parse_recompute_request('{"request_id":"r1","customer_id":"c1"}') is None
    assert parse_recompute_request("not-json") is None


def test_reference_snapshot_identifies_customer_and_version():
    parsed = parse_reference_snapshot(json.dumps(profile_event()))
    assert parsed["kind"] == "customer"
    assert parsed["entity_id"] == "customer_1"
    assert parsed["version"] == 2


def test_reference_snapshot_identifies_offer_and_version():
    parsed = parse_reference_snapshot(json.dumps(offer_event()))
    assert parsed["kind"] == "offer"
    assert parsed["entity_id"] == "offer_1"
    assert parsed["version"] == 3


@pytest.mark.parametrize("event", [
    {"event_type": "CUSTOMER_PROFILE_CREATED", "entity_id": "c1",
     "payload": {"customer_id": "c1", "profile_version": True}},
    {"event_type": "OFFER_CREATED", "entity_id": "o1",
     "payload": {"offer_id": "o1", "offer_version": 0}},
    {"event_type": "OTHER", "entity_id": "x", "payload": {}},
])
def test_invalid_reference_snapshots_are_rejected(event):
    assert parse_reference_snapshot(json.dumps(event)) is None


def test_pair_key_is_stable_and_unambiguous():
    assert pair_key("customer_1", "offer_1") == '["customer_1","offer_1"]'
    assert pair_key("a:b", "c") != pair_key("a", "b:c")


def test_reference_state_key_separates_entity_domains():
    assert reference_state_key("customer", "x") == "customer:x"
    assert reference_state_key("offer", "x") == "offer:x"
    with pytest.raises(ValueError):
        reference_state_key("restaurant", "x")


def test_resolution_uses_snapshot_versions_and_existing_scorer():
    request = {"request_id": "r1", "customer_id": "customer_1", "offer_id": "offer_1"}
    result = json.loads(resolve_recompute_request(request, profile_event(), offer_event()))
    assert result["profile_version"] == 2
    assert result["offer_version"] == 3
    assert result["result"]["status"] == "scored"
    assert result["result"]["personalization_score"] == 100.0


def test_resolution_rejects_snapshot_for_different_pair():
    request = {"request_id": "r1", "customer_id": "customer_1", "offer_id": "offer_1"}
    with pytest.raises(ValueError, match="customer snapshot"):
        resolve_recompute_request(request, profile_event(customer_id="customer_2"), offer_event())
    with pytest.raises(ValueError, match="offer snapshot"):
        resolve_recompute_request(request, profile_event(), offer_event(offer_id="offer_2"))
