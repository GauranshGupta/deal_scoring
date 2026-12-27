"""Kafka transport adapter for DealPulse events."""

from __future__ import annotations

import json
from typing import Any, Dict, Mapping, Protocol


EVENT_TOPICS = {
    "CUSTOMER_SEARCHED": "customer-events",
    "CUSTOMER_VIEWED_OFFER": "customer-events",
    "CUSTOMER_CLICKED_OFFER": "customer-events",
    "CUSTOMER_SAVED_OFFER": "customer-events",
    "CUSTOMER_PROFILE_CREATED": "customer-profile-events",
    "CUSTOMER_PREFERENCES_UPDATED": "customer-profile-events",
    "OFFER_CREATED": "offer-events",
    "OFFER_PRICE_UPDATED": "offer-events",
    "OFFER_DISCOUNT_UPDATED": "offer-events",
    "OFFER_AVAILABILITY_CHANGED": "offer-events",
    "OFFER_EXPIRED": "offer-events",
    "RESTAURANT_STATUS_CHANGED": "restaurant-events",
    "RESTAURANT_METADATA_UPDATED": "restaurant-events",
    "ORDER_PLACED": "order-events",
    "ORDER_ACCEPTED": "order-events",
    "ORDER_DELIVERED": "order-events",
    "ORDER_CANCELLED": "order-events",
}


class ProducerLike(Protocol):
    """Small interface implemented by kafka.KafkaProducer and test doubles."""

    def send(self, topic: str, key: bytes, value: bytes) -> Any:
        ...


class KafkaEventPublisher:
    """Validate, route and asynchronously publish one DealPulse event at a time."""

    def __init__(self, producer: ProducerLike) -> None:
        self._producer = producer

    @staticmethod
    def route(event: Mapping[str, Any]) -> tuple[str, str]:
        """Return (topic, key) from a validated event envelope."""
        if not isinstance(event, Mapping):
            raise TypeError("event must be a mapping")

        event_type = event.get("event_type")
        if not isinstance(event_type, str) or event_type not in EVENT_TOPICS:
            raise ValueError(f"unsupported event_type: {event_type!r}")

        entity_id = event.get("entity_id")
        if not isinstance(entity_id, str) or not entity_id:
            raise ValueError("event.entity_id must be a non-empty string")

        payload = event.get("payload")
        if not isinstance(payload, Mapping):
            raise ValueError("event.payload must be an object")

        key_field = (
            "customer_id" if event_type.startswith("CUSTOMER_")
            else "offer_id" if event_type.startswith("OFFER_")
            else "restaurant_id" if event_type.startswith("RESTAURANT_")
            else "order_id"
        )
        payload_key = payload.get(key_field)
        if payload_key != entity_id:
            raise ValueError(
                f"{event_type} requires payload.{key_field} to match entity_id"
            )

        return EVENT_TOPICS[event_type], entity_id

    def publish(self, event: Mapping[str, Any]) -> Any:
        """Queue an event for Kafka; caller must wait on the returned future."""
        topic, key = self.route(event)
        value = json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return self._producer.send(topic, key=key.encode("utf-8"), value=value)
