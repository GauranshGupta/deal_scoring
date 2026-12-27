import json
from datetime import datetime, timezone

import pytest

from dealpulse.flink_jobs.event_time import (
    get_event_timestamp_error,
    parse_event_timestamp_ms,
)
from dealpulse.flink_jobs.event_validation import (
    get_event_validation_error,
    is_valid_event_json,
)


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


def as_json(event):
    return json.dumps(event)


def test_accepts_valid_dealpulse_event():
    assert is_valid_event_json(as_json(valid_event()))
    assert get_event_validation_error(as_json(valid_event())) is None


@pytest.mark.parametrize(
    ("raw_event", "expected_reason"),
    [
        ("{not-json", "INVALID_JSON"),
        (json.dumps(["not", "an", "event"]), "EVENT_MUST_BE_JSON_OBJECT"),
    ],
)
def test_reports_invalid_json_envelope_reason(raw_event, expected_reason):
    assert get_event_validation_error(raw_event) == expected_reason


def test_reports_missing_event_id():
    event = valid_event()
    del event["event_id"]

    assert get_event_validation_error(as_json(event)) == "MISSING_OR_INVALID_FIELD:event_id"


def test_reports_non_string_event_type():
    event = valid_event()
    event["event_type"] = 123

    assert get_event_validation_error(as_json(event)) == "MISSING_OR_INVALID_FIELD:event_type"


def test_reports_non_object_payload():
    event = valid_event()
    event["payload"] = []

    assert get_event_validation_error(as_json(event)) == "PAYLOAD_MUST_BE_JSON_OBJECT"


def test_parses_utc_z_timestamp_to_epoch_milliseconds():
    raw_event = as_json(valid_event())
    actual = parse_event_timestamp_ms(raw_event)
    expected = int(datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)

    assert actual == expected


def test_parses_timestamp_with_non_utc_offset():
    event = valid_event()
    event["occurred_at"] = "2026-12-27T17:30:00+05:30"

    actual = parse_event_timestamp_ms(as_json(event))
    expected = int(datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)

    assert actual == expected


@pytest.mark.parametrize(
    ("timestamp", "expected_reason"),
    [
        ("", "MISSING_OR_INVALID_FIELD:occurred_at"),
        ("not-a-timestamp", "INVALID_OCCURRED_AT_FORMAT"),
        ("2026-12-27T12:05:02", "OCCURRED_AT_MUST_INCLUDE_TIMEZONE"),
    ],
)
def test_reports_invalid_occurred_at_reason(timestamp, expected_reason):
    event = valid_event()
    event["occurred_at"] = timestamp

    assert get_event_timestamp_error(as_json(event)) == expected_reason
    assert parse_event_timestamp_ms(as_json(event)) is None
