import json

import pytest

from dealpulse.producers.producer import KafkaEventPublisher


class FakeProducer:
    def __init__(self):
        self.records = []

    def send(self, topic, key, value):
        self.records.append((topic, key, value))
        return "fake-future"


@pytest.mark.parametrize(
    ("event_type", "entity_id", "topic", "key_field"),
    [
        ("CUSTOMER_SEARCHED", "customer_1", "customer-events", "customer_id"),
        ("CUSTOMER_PROFILE_CREATED", "customer_1", "customer-profile-events", "customer_id"),
        ("OFFER_CREATED", "offer_1", "offer-events", "offer_id"),
        ("OFFER_PRICE_UPDATED", "offer_1", "offer-events", "offer_id"),
        ("RESTAURANT_STATUS_CHANGED", "restaurant_1", "restaurant-events", "restaurant_id"),
        ("ORDER_PLACED", "order_1", "order-events", "order_id"),
        ("ORDER_DELIVERED", "order_1", "order-events", "order_id"),
    ],
)
def test_publisher_routes_event_to_topic_and_uses_entity_key(
    event_type, entity_id, topic, key_field
):
    producer = FakeProducer()
    publisher = KafkaEventPublisher(producer)
    event = {
        "event_id": "evt_1",
        "event_type": event_type,
        "entity_id": entity_id,
        "payload": {key_field: entity_id},
    }

    result = publisher.publish(event)

    assert result == "fake-future"
    sent_topic, sent_key, sent_value = producer.records[0]
    assert sent_topic == topic
    assert sent_key == entity_id.encode("utf-8")
    assert json.loads(sent_value.decode("utf-8")) == event


def test_publisher_rejects_unknown_event_type():
    publisher = KafkaEventPublisher(FakeProducer())
    with pytest.raises(ValueError, match="unsupported event_type"):
        publisher.publish(
            {"event_type": "UNKNOWN", "entity_id": "x", "payload": {}}
        )


def test_publisher_rejects_mismatched_entity_key():
    publisher = KafkaEventPublisher(FakeProducer())
    event = {
        "event_type": "OFFER_CREATED",
        "entity_id": "offer_1",
        "payload": {"offer_id": "offer_2"},
    }

    with pytest.raises(ValueError, match="match entity_id"):
        publisher.publish(event)
