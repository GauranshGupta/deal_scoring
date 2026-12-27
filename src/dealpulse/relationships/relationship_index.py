"""In-memory bidirectional index for customer-offer relationships.

This is a deterministic domain component for the first relationship milestone.
It is deliberately independent of Kafka, Flink, and storage adapters.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, Optional, Set, Tuple


INTERACTION_EVENT_TYPES = {
    "CUSTOMER_VIEWED_OFFER",
    "CUSTOMER_CLICKED_OFFER",
    "CUSTOMER_SAVED_OFFER",
}


@dataclass
class CustomerOfferRelationship:
    """Aggregated interaction signals for one customer-offer pair."""

    customer_id: str
    offer_id: str
    interaction_counts: Dict[str, int] = field(default_factory=dict)
    first_interaction_at: str = ""
    last_interaction_at: str = ""
    last_event_id: str = ""

    @property
    def total_interactions(self) -> int:
        return sum(self.interaction_counts.values())


@dataclass(frozen=True)
class RelationshipUpdate:
    """Result of processing one customer activity event."""

    applied: bool
    reason: str
    customer_id: Optional[str] = None
    offer_id: Optional[str] = None


class RelationshipIndex:
    """Maintain pair records and both directions of the relationship index.

    Duplicate event IDs are ignored within this process lifetime. A durable
    adapter must persist the deduplication ledger and relationship mutations
    atomically; this in-memory implementation is for local domain testing.
    """

    def __init__(self) -> None:
        self._relationships: Dict[Tuple[str, str], CustomerOfferRelationship] = {}
        self._customer_to_offers: Dict[str, Set[str]] = {}
        self._offer_to_customers: Dict[str, Set[str]] = {}
        self._processed_event_ids: Set[str] = set()

    def apply_customer_event(self, raw_event: str) -> RelationshipUpdate:
        """Create/update a pair from a view, click, or save event."""
        event = self._parse_interaction(raw_event)
        if event is None:
            return RelationshipUpdate(False, "INVALID_OR_UNSUPPORTED_EVENT")

        event_id = event["event_id"]
        if event_id in self._processed_event_ids:
            return RelationshipUpdate(
                False,
                "DUPLICATE_EVENT",
                event["payload"]["customer_id"],
                event["payload"]["offer_id"],
            )

        customer_id = event["payload"]["customer_id"]
        offer_id = event["payload"]["offer_id"]
        pair = (customer_id, offer_id)

        relationship = self._relationships.get(pair)
        if relationship is None:
            relationship = CustomerOfferRelationship(
                customer_id=customer_id,
                offer_id=offer_id,
                first_interaction_at=event["occurred_at"],
            )
            self._relationships[pair] = relationship
            self._customer_to_offers.setdefault(customer_id, set()).add(offer_id)
            self._offer_to_customers.setdefault(offer_id, set()).add(customer_id)

        relationship.interaction_counts[event["event_type"]] = (
            relationship.interaction_counts.get(event["event_type"], 0) + 1
        )
        relationship.last_interaction_at = event["occurred_at"]
        relationship.last_event_id = event_id
        self._processed_event_ids.add(event_id)

        return RelationshipUpdate(True, "RELATIONSHIP_UPDATED", customer_id, offer_id)

    def get_relationship(
        self, customer_id: str, offer_id: str
    ) -> Optional[CustomerOfferRelationship]:
        """Return the relationship aggregate for an exact pair, if present."""
        return self._relationships.get((customer_id, offer_id))

    def get_offers_for_customer(self, customer_id: str) -> Tuple[str, ...]:
        """Reverse lookup: offers related to one customer."""
        return tuple(sorted(self._customer_to_offers.get(customer_id, set())))

    def get_customers_for_offer(self, offer_id: str) -> Tuple[str, ...]:
        """Reverse lookup: customers related to one offer."""
        return tuple(sorted(self._offer_to_customers.get(offer_id, set())))

    def affected_pairs_for_customer(self, customer_id: str) -> Tuple[Tuple[str, str], ...]:
        """Pairs to reconsider after a customer profile/behaviour change."""
        return tuple(
            (customer_id, offer_id)
            for offer_id in self.get_offers_for_customer(customer_id)
        )

    def affected_pairs_for_offer(self, offer_id: str) -> Tuple[Tuple[str, str], ...]:
        """Pairs to reconsider after an offer/restaurant change."""
        return tuple(
            (customer_id, offer_id)
            for customer_id in self.get_customers_for_offer(offer_id)
        )

    def __len__(self) -> int:
        return len(self._relationships)

    @staticmethod
    def _parse_interaction(raw_event: str) -> Optional[dict]:
        try:
            event = json.loads(raw_event)
        except (TypeError, json.JSONDecodeError):
            return None

        if not isinstance(event, dict):
            return None
        if event.get("event_type") not in INTERACTION_EVENT_TYPES:
            return None

        for field_name in ("event_id", "occurred_at", "entity_id"):
            if not isinstance(event.get(field_name), str) or not event[field_name]:
                return None

        payload = event.get("payload")
        if not isinstance(payload, dict):
            return None

        customer_id = payload.get("customer_id")
        offer_id = payload.get("offer_id")
        if not isinstance(customer_id, str) or not customer_id:
            return None
        if not isinstance(offer_id, str) or not offer_id:
            return None
        if event["entity_id"] != customer_id:
            return None

        return event
