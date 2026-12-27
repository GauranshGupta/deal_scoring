"""Transactional PostgreSQL adapter for the customer-offer relationship index."""

from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Optional, Tuple

from dealpulse.relationships.relationship_index import (
    RelationshipUpdate,
    RelationshipIndex,
)


class PostgresRelationshipRepository:
    """Persist relationships and event deduplication atomically in PostgreSQL."""

    def __init__(self, dsn: Optional[str] = None) -> None:
        self._dsn = dsn or os.environ.get(
            "DATABASE_URL",
            "postgresql://dealpulse:dealpulse_local_dev@localhost:5432/dealpulse",
        )

    def _connect(self):
        import psycopg

        return psycopg.connect(self._dsn)

    def apply_customer_event(self, raw_event: str) -> RelationshipUpdate:
        """Apply one interaction; duplicate event IDs cannot double-count.

        The event-ID insert and relationship upsert occur in one database
        transaction. If the upsert fails, the deduplication insert rolls back.
        """
        event = RelationshipIndex._parse_interaction(raw_event)
        if event is None:
            return RelationshipUpdate(False, "INVALID_OR_UNSUPPORTED_EVENT")

        event_id = event["event_id"]
        customer_id = event["payload"]["customer_id"]
        offer_id = event["payload"]["offer_id"]
        event_type = event["event_type"]
        occurred_at = datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00"))

        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO processed_customer_events (event_id)
                    VALUES (%s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (event_id,),
                )
                if cursor.fetchone() is None:
                    return RelationshipUpdate(
                        False, "DUPLICATE_EVENT", customer_id, offer_id
                    )

                cursor.execute(
                    """
                    INSERT INTO customer_offer_relationships (
                        customer_id,
                        offer_id,
                        interaction_counts,
                        first_interaction_at,
                        last_interaction_at,
                        last_event_id
                    )
                    VALUES (
                        %s, %s, jsonb_build_object(%s::text, 1), %s, %s, %s
                    )
                    ON CONFLICT (customer_id, offer_id)
                    DO UPDATE SET
                        interaction_counts =
                            customer_offer_relationships.interaction_counts
                            || jsonb_build_object(
                                %s::text,
                                COALESCE(
                                    (customer_offer_relationships.interaction_counts ->> %s::text)::integer,
                                    0
                                ) + 1
                            ),
                        first_interaction_at = LEAST(
                            customer_offer_relationships.first_interaction_at,
                            EXCLUDED.first_interaction_at
                        ),
                        last_interaction_at = GREATEST(
                            customer_offer_relationships.last_interaction_at,
                            EXCLUDED.last_interaction_at
                        ),
                        last_event_id = CASE
                            WHEN EXCLUDED.last_interaction_at >=
                                 customer_offer_relationships.last_interaction_at
                            THEN EXCLUDED.last_event_id
                            ELSE customer_offer_relationships.last_event_id
                        END,
                        updated_at = NOW()
                    """,
                    (
                        customer_id,
                        offer_id,
                        event_type,
                        occurred_at,
                        occurred_at,
                        event_id,
                        event_type,
                        event_type,
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO recompute_outbox (
                        request_id, customer_id, offer_id, trigger_event_id,
                        trigger_event_type, status
                    )
                    VALUES (%s, %s, %s, %s, %s, 'PENDING')
                    ON CONFLICT (request_id) DO NOTHING
                    """,
                    (
                        f"{event_id}:{customer_id}:{offer_id}",
                        customer_id,
                        offer_id,
                        event_id,
                        event_type,
                    ),
                )

        return RelationshipUpdate(True, "RELATIONSHIP_UPDATED", customer_id, offer_id)

    def get_offers_for_customer(self, customer_id: str) -> Tuple[str, ...]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT offer_id
                    FROM customer_offer_relationships
                    WHERE customer_id = %s
                    ORDER BY offer_id
                    """,
                    (customer_id,),
                )
                return tuple(row[0] for row in cursor.fetchall())

    def get_customers_for_offer(self, offer_id: str) -> Tuple[str, ...]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT customer_id
                    FROM customer_offer_relationships
                    WHERE offer_id = %s
                    ORDER BY customer_id
                    """,
                    (offer_id,),
                )
                return tuple(row[0] for row in cursor.fetchall())

    def get_relationship(self, customer_id: str, offer_id: str) -> Optional[dict]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT customer_id, offer_id, interaction_counts,
                           first_interaction_at, last_interaction_at, last_event_id
                    FROM customer_offer_relationships
                    WHERE customer_id = %s AND offer_id = %s
                    """,
                    (customer_id, offer_id),
                )
                row = cursor.fetchone()

        if row is None:
            return None
        counts = row[2] if isinstance(row[2], dict) else json.loads(row[2])
        return {
            "customer_id": row[0],
            "offer_id": row[1],
            "interaction_counts": counts,
            "first_interaction_at": row[3],
            "last_interaction_at": row[4],
            "last_event_id": row[5],
        }

    def affected_pairs_for_customer(self, customer_id: str) -> Tuple[Tuple[str, str], ...]:
        return tuple(
            (customer_id, offer_id)
            for offer_id in self.get_offers_for_customer(customer_id)
        )

    def affected_pairs_for_offer(self, offer_id: str) -> Tuple[Tuple[str, str], ...]:
        return tuple(
            (customer_id, offer_id)
            for customer_id in self.get_customers_for_offer(offer_id)
        )
