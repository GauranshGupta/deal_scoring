"""Kafka producer adapters for DealPulse event streams."""

from .producer import EVENT_TOPICS, KafkaEventPublisher

__all__ = ["EVENT_TOPICS", "KafkaEventPublisher"]
