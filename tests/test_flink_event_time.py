import json
from datetime import datetime, timezone

import pytest

from dealpulse.flink_jobs.event_time import parse_event_timestamp_ms


def event_with_timestamp(timestamp):
    return json.dumps({"occurred_at": timestamp})


def test_parses_utc_z_timestamp_to_epoch_milliseconds():
    actual = parse_event_timestamp_ms(event_with_timestamp("2026-12-27T12:05:02Z"))
    expected = int(datetime(2026, 12, 27, 12, 5, 2, tzinfo=timezone.utc).timestamp() * 1000)

    assert actual == expected


def test_parses_timestamp_with_non_utc_offset():
    actual = parse_event_timestamp_ms(event_with_timestamp("2026-12-27T17:35:02+05:30"))
    expected = int(datetime(2026, 12, 27, 12, 5, 2, tzinfo=timezone.utc).timestamp() * 1000)

    assert actual == expected


@pytest.mark.parametrize(
    "raw_event",
    [
        "{invalid-json",
        json.dumps([]),
        json.dumps({}),
        json.dumps({"occurred_at": ""}),
        json.dumps({"occurred_at": "not-a-timestamp"}),
        json.dumps({"occurred_at": "2026-12-27T12:05:02"}),
    ],
)
def test_returns_none_for_invalid_or_timezone_naive_timestamps(raw_event):
    assert parse_event_timestamp_ms(raw_event) is None
