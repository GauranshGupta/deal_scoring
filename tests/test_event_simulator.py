from datetime import datetime, timezone

import pytest

from dealpulse.simulators import EventSimulator, SimulatorConfig


def test_simulator_is_deterministic_for_same_seed():
    config = SimulatorConfig(
        customer_count=3,
        restaurant_count=2,
        offers_per_restaurant=2,
        random_event_count=25,
        seed=7,
    )

    assert list(EventSimulator(config).generate()) == list(EventSimulator(config).generate())


def test_simulator_emits_initial_profiles_restaurants_and_offers():
    config = SimulatorConfig(
        customer_count=2,
        restaurant_count=1,
        offers_per_restaurant=2,
        random_event_count=0,
    )

    events = list(EventSimulator(config).generate())
    event_types = [event["event_type"] for event in events]

    assert event_types.count("CUSTOMER_PROFILE_CREATED") == 2
    assert event_types.count("RESTAURANT_STATUS_CHANGED") == 1
    assert event_types.count("OFFER_CREATED") == 2


def test_every_event_has_common_envelope_and_monotonic_timestamp():
    events = list(
        EventSimulator(
            SimulatorConfig(
                customer_count=2,
                restaurant_count=1,
                offers_per_restaurant=2,
                random_event_count=30,
            )
        ).generate()
    )

    required = {
        "event_id",
        "event_type",
        "schema_version",
        "occurred_at",
        "produced_at",
        "source",
        "entity_id",
        "payload",
    }
    timestamps = []

    for event in events:
        assert required.issubset(event)
        assert event["schema_version"] == "1.0"
        assert event["event_id"]
        timestamps.append(datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00")))

    assert timestamps == sorted(timestamps)
    assert len({event["event_id"] for event in events}) == len(events)


def test_customer_events_use_customer_id_as_entity_id():
    events = list(
        EventSimulator(
            SimulatorConfig(
                customer_count=2,
                restaurant_count=1,
                offers_per_restaurant=1,
                random_event_count=50,
            )
        ).generate()
    )

    customer_events = [
        event for event in events if event["event_type"].startswith("CUSTOMER_")
    ]
    assert customer_events
    for event in customer_events:
        assert event["entity_id"] == event["payload"]["customer_id"]


def test_offer_events_use_offer_id_as_entity_id():
    events = list(
        EventSimulator(
            SimulatorConfig(
                customer_count=1,
                restaurant_count=1,
                offers_per_restaurant=2,
                random_event_count=40,
            )
        ).generate()
    )

    offer_events = [event for event in events if event["event_type"].startswith("OFFER_")]
    assert offer_events
    for event in offer_events:
        assert event["entity_id"] == event["payload"]["offer_id"]


def test_order_lifecycle_events_share_order_id():
    events = list(
        EventSimulator(
            SimulatorConfig(
                customer_count=2,
                restaurant_count=1,
                offers_per_restaurant=2,
                random_event_count=100,
                seed=2,
            )
        ).generate()
    )

    order_events = [event for event in events if event["event_type"].startswith("ORDER_")]
    assert order_events

    grouped = {}
    for event in order_events:
        grouped.setdefault(event["entity_id"], []).append(event["event_type"])

    assert any(
        sequence[0] == "ORDER_PLACED"
        and sequence[1] == "ORDER_ACCEPTED"
        and sequence[2] in {"ORDER_DELIVERED", "ORDER_CANCELLED"}
        for sequence in grouped.values()
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"customer_count": 0},
        {"restaurant_count": 0},
        {"offers_per_restaurant": 0},
        {"random_event_count": -1},
    ],
)
def test_invalid_simulator_counts_are_rejected(kwargs):
    with pytest.raises(ValueError):
        SimulatorConfig(**kwargs)


def test_naive_start_time_is_rejected():
    with pytest.raises(ValueError):
        SimulatorConfig(start_time=datetime(2026, 12, 27, 12, 0))


def test_offer_snapshots_include_cuisine():
    events = list(
        EventSimulator(
            SimulatorConfig(
                customer_count=1,
                restaurant_count=1,
                offers_per_restaurant=3,
                random_event_count=0,
            )
        ).generate()
    )
    offer_events = [event for event in events if event["event_type"] == "OFFER_CREATED"]

    assert offer_events
    for event in offer_events:
        assert event["payload"]["cuisine"]



def test_offer_versions_increase_on_every_offer_update():
    events = list(
        EventSimulator(
            SimulatorConfig(
                customer_count=2,
                restaurant_count=2,
                offers_per_restaurant=3,
                random_event_count=150,
                seed=19,
            )
        ).generate()
    )
    offer_events = [event for event in events if event["event_type"].startswith("OFFER_")]
    versions_by_offer = {}
    for event in offer_events:
        offer_id = event["payload"]["offer_id"]
        version = event["payload"]["offer_version"]
        previous = versions_by_offer.get(offer_id, 0)
        assert version > previous
        versions_by_offer[offer_id] = version
