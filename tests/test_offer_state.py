import json

from dealpulse.flink_jobs.offer_state import (
    apply_offer_snapshot,
    parse_offer_event,
    should_apply_offer,
)


def make_event(version=1, event_type="OFFER_CREATED", offer_id="offer_00001"):
    return json.dumps(
        {
            "event_id": f"evt_offer_{version}",
            "event_type": event_type,
            "schema_version": "1.0",
            "occurred_at": "2026-12-27T12:00:00Z",
            "produced_at": "2026-12-27T12:00:01Z",
            "source": "test",
            "entity_id": offer_id,
            "payload": {
                "offer_id": offer_id,
                "offer_version": version,
                "restaurant_id": "restaurant_0001",
                "canonical_product_id": "product_pizza",
                "platform_id": "platform_a",
                "item_name": "Pizza",
                "cuisine": "italian",
                "currency": "INR",
                "item_price": "249",
                "discount": None,
                "is_available": True,
                "estimated_delivery_minutes": 30,
            },
        }
    )


def test_accepts_valid_offer_snapshot():
    assert parse_offer_event(make_event()) is not None


def test_rejects_unsupported_event_type():
    assert parse_offer_event(make_event(event_type="CUSTOMER_SEARCHED")) is None


def test_rejects_entity_id_offer_id_mismatch():
    assert parse_offer_event(make_event(offer_id="offer_00001").replace(
        '"entity_id": "offer_00001"', '"entity_id": "offer_other"'
    )) is None


def test_rejects_missing_or_invalid_offer_version():
    raw = json.loads(make_event())
    raw["payload"]["offer_version"] = True
    assert parse_offer_event(json.dumps(raw)) is None


def test_first_offer_snapshot_is_applied():
    assert should_apply_offer(None, make_event())


def test_higher_offer_version_replaces_current():
    current = make_event(version=1)
    incoming = make_event(version=2, event_type="OFFER_PRICE_UPDATED")
    assert should_apply_offer(current, incoming)
    updated = json.loads(apply_offer_snapshot(current, incoming))
    assert updated["payload"]["offer_version"] == 2


def test_duplicate_offer_version_is_ignored():
    current = make_event(version=2)
    assert not should_apply_offer(current, current)


def test_stale_offer_version_is_ignored():
    current = make_event(version=3)
    incoming = make_event(version=2, event_type="OFFER_PRICE_UPDATED")
    assert not should_apply_offer(current, incoming)


def test_offer_snapshot_can_be_recovered_from_corrupt_state():
    incoming = make_event(version=1)
    assert should_apply_offer("{corrupt", incoming)
