import json

from dealpulse.flink_jobs.event_validation import is_valid_event_json


def valid_event():
    return {
        "event_id": "evt_000000001",
        "event_type": "CUSTOMER_SEARCHED",
        "schema_version": "1.0",
        "occurred_at": "2026-12-27T12:00:00Z",
        "produced_at": "2026-12-27T12:00:00Z",
        "source": "dealpulse-python-simulator",
        "entity_id": "customer_0001",
        "payload": {"customer_id": "customer_0001", "query": "pizza"},
    }


def test_accepts_valid_dealpulse_event():
    assert is_valid_event_json(json.dumps(valid_event()))


def test_rejects_invalid_json():
    assert not is_valid_event_json("{not-json")


def test_rejects_non_object_json():
    assert not is_valid_event_json(json.dumps(["not", "an", "event"]))


def test_rejects_missing_envelope_field():
    event = valid_event()
    del event["event_id"]
    assert not is_valid_event_json(json.dumps(event))


def test_rejects_non_string_envelope_field():
    event = valid_event()
    event["event_type"] = 123
    assert not is_valid_event_json(json.dumps(event))


def test_rejects_non_object_payload():
    event = valid_event()
    event["payload"] = []
    assert not is_valid_event_json(json.dumps(event))
