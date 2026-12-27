import json

from dealpulse.flink_jobs.customer_profile_state import (
    apply_customer_profile,
    parse_customer_profile_event,
    should_apply_customer_profile,
)


def profile_event(version, customer_id="customer_0001", event_type="CUSTOMER_PROFILE_CREATED"):
    return {
        "event_id": f"evt_profile_{version}",
        "event_type": event_type,
        "schema_version": "1.0",
        "occurred_at": f"2026-12-27T12:00:0{version}Z",
        "produced_at": f"2026-12-27T12:00:0{version}Z",
        "source": "test",
        "entity_id": customer_id,
        "payload": {
            "customer_id": customer_id,
            "profile_version": version,
            "preferred_cuisines": {"italian": 1.0},
        },
    }


def encode(event):
    return json.dumps(event)


def test_accepts_valid_customer_profile_event():
    assert parse_customer_profile_event(encode(profile_event(1))) is not None


def test_rejects_wrong_event_type():
    event = profile_event(1)
    event["event_type"] = "CUSTOMER_SEARCHED"

    assert parse_customer_profile_event(encode(event)) is None


def test_rejects_entity_id_customer_id_mismatch():
    event = profile_event(1)
    event["payload"]["customer_id"] = "customer_9999"

    assert parse_customer_profile_event(encode(event)) is None


def test_first_profile_is_applied():
    incoming = encode(profile_event(1))

    assert should_apply_customer_profile(None, incoming)
    assert apply_customer_profile(None, incoming) is not None


def test_higher_profile_version_replaces_current():
    current = encode(profile_event(1))
    incoming = encode(profile_event(2))

    assert should_apply_customer_profile(current, incoming)
    assert json.loads(apply_customer_profile(current, incoming))["payload"]["profile_version"] == 2


def test_duplicate_profile_version_is_ignored():
    current = encode(profile_event(2))
    incoming = encode(profile_event(2))

    assert not should_apply_customer_profile(current, incoming)
    assert apply_customer_profile(current, incoming) == current


def test_stale_profile_version_is_ignored():
    current = encode(profile_event(3))
    incoming = encode(profile_event(2))

    assert not should_apply_customer_profile(current, incoming)
    assert apply_customer_profile(current, incoming) == current


def test_preferences_updated_event_is_supported():
    event = profile_event(2, event_type="CUSTOMER_PREFERENCES_UPDATED")

    assert parse_customer_profile_event(encode(event)) is not None
