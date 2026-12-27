"""Transactional PostgreSQL adapter for customer-offer relationships and fan-out."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Optional, Tuple

from dealpulse.relationships.relationship_index import RelationshipUpdate, RelationshipIndex
from dealpulse.flink_jobs.customer_profile_state import parse_customer_profile_event
from dealpulse.flink_jobs.offer_state import parse_offer_event


@dataclass(frozen=True)
class FanoutResult:
    """Outcome of applying one entity snapshot and scheduling affected pairs."""

    applied: bool
    reason: str
    entity_id: Optional[str] = None
    affected_pairs: Tuple[Tuple[str, str], ...] = ()


class PostgresRelationshipRepository:
    """Persist relationships, deduplication, versions and recompute requests."""

    def __init__(self, dsn: Optional[str] = None) -> None:
        self._dsn = dsn or os.environ.get(
            "DATABASE_URL",
            "postgresql://dealpulse:dealpulse_local_dev@localhost:5432/dealpulse",
        )

    def _connect(self):
        import psycopg

        return psycopg.connect(self._dsn)

    def apply_customer_event(self, raw_event: str) -> RelationshipUpdate:
        """Apply one interaction; relationship and event dedupe commit atomically."""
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
                    return RelationshipUpdate(False, "DUPLICATE_EVENT", customer_id, offer_id)

                cursor.execute(
                    """
                    INSERT INTO customer_offer_relationships (
                        customer_id, offer_id, interaction_counts,
                        first_interaction_at, last_interaction_at, last_event_id
                    )
                    VALUES (%s, %s, jsonb_build_object(%s::text, 1), %s, %s, %s)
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
                        customer_id, offer_id, event_type, occurred_at, occurred_at,
                        event_id, event_type, event_type,
                    ),
                )
                self._insert_recompute_request(
                    cursor, event_id, event_type, customer_id, offer_id
                )

        return RelationshipUpdate(True, "RELATIONSHIP_UPDATED", customer_id, offer_id)

    def apply_customer_profile_event(self, raw_event: str) -> FanoutResult:
        """Apply a newer full profile snapshot and fan out to that customer's pairs."""
        event = parse_customer_profile_event(raw_event)
        if event is None:
            return FanoutResult(False, "INVALID_OR_UNSUPPORTED_PROFILE_EVENT")

        customer_id = event["payload"]["customer_id"]
        version = event["payload"]["profile_version"]
        return self._apply_versioned_fanout(
            event_id=event["event_id"],
            event_type=event["event_type"],
            entity_type="customer",
            entity_id=customer_id,
            version=version,
            pair_query="SELECT offer_id FROM customer_offer_relationships WHERE customer_id = %s ORDER BY offer_id",
            pair_params=(customer_id,),
        )

    def apply_offer_event(self, raw_event: str) -> FanoutResult:
        """Apply a newer full offer snapshot and fan out to related customers."""
        event = parse_offer_event(raw_event)
        if event is None:
            return FanoutResult(False, "INVALID_OR_UNSUPPORTED_OFFER_EVENT")

        offer_id = event["payload"]["offer_id"]
        version = event["payload"]["offer_version"]
        return self._apply_versioned_fanout(
            event_id=event["event_id"],
            event_type=event["event_type"],
            entity_type="offer",
            entity_id=offer_id,
            version=version,
            pair_query="SELECT customer_id FROM customer_offer_relationships WHERE offer_id = %s ORDER BY customer_id",
            pair_params=(offer_id,),
        )

    def _apply_versioned_fanout(
        self,
        *,
        event_id: str,
        event_type: str,
        entity_type: str,
        entity_id: str,
        version: int,
        pair_query: str,
        pair_params: tuple,
    ) -> FanoutResult:
        """Atomically dedupe, enforce entity version order and enqueue affected pairs."""
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO processed_relationship_trigger_events (event_id, entity_type)
                    VALUES (%s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (event_id, entity_type),
                )
                if cursor.fetchone() is None:
                    return FanoutResult(False, "DUPLICATE_EVENT", entity_id)

                cursor.execute(
                    """
                    INSERT INTO relationship_entity_versions (entity_type, entity_id, version)
                    VALUES (%s, %s, 0)
                    ON CONFLICT (entity_type, entity_id) DO NOTHING
                    """,
                    (entity_type, entity_id),
                )
                cursor.execute(
                    """
                    SELECT version FROM relationship_entity_versions
                    WHERE entity_type = %s AND entity_id = %s
                    FOR UPDATE
                    """,
                    (entity_type, entity_id),
                )
                current_version = cursor.fetchone()[0]
                if version <= current_version:
                    return FanoutResult(False, "STALE_VERSION", entity_id)

                cursor.execute(
                    """
                    UPDATE relationship_entity_versions
                    SET version = %s, updated_at = NOW()
                    WHERE entity_type = %s AND entity_id = %s
                    """,
                    (version, entity_type, entity_id),
                )
                cursor.execute(pair_query, pair_params)
                related_ids = tuple(row[0] for row in cursor.fetchall())

                if entity_type == "customer":
                    pairs = tuple((entity_id, offer_id) for offer_id in related_ids)
                else:
                    pairs = tuple((customer_id, entity_id) for customer_id in related_ids)

                for customer_id, offer_id in pairs:
                    self._insert_recompute_request(
                        cursor, event_id, event_type, customer_id, offer_id
                    )

        return FanoutResult(True, "FANOUT_ENQUEUED", entity_id, pairs)

    @staticmethod
    def _insert_recompute_request(cursor, event_id, event_type, customer_id, offer_id):
        request_id = f"{event_id}:{customer_id}:{offer_id}"
        cursor.execute(
            """
            INSERT INTO recompute_outbox (
                request_id, customer_id, offer_id, trigger_event_id,
                trigger_event_type, status
            )
            VALUES (%s, %s, %s, %s, %s, 'PENDING')
            ON CONFLICT (request_id) DO NOTHING
            """,
            (request_id, customer_id, offer_id, event_id, event_type),
        )

    def get_offers_for_customer(self, customer_id: str) -> Tuple[str, ...]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT offer_id FROM customer_offer_relationships WHERE customer_id = %s ORDER BY offer_id",
                    (customer_id,),
                )
                return tuple(row[0] for row in cursor.fetchall())

    def get_customers_for_offer(self, offer_id: str) -> Tuple[str, ...]:
        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT customer_id FROM customer_offer_relationships WHERE offer_id = %s ORDER BY customer_id",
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
            "customer_id": row[0], "offer_id": row[1], "interaction_counts": counts,
            "first_interaction_at": row[3], "last_interaction_at": row[4],
            "last_event_id": row[5],
        }

    def affected_pairs_for_customer(self, customer_id: str) -> Tuple[Tuple[str, str], ...]:
        return tuple((customer_id, offer_id) for offer_id in self.get_offers_for_customer(customer_id))

    def affected_pairs_for_offer(self, offer_id: str) -> Tuple[Tuple[str, str], ...]:
        return tuple((customer_id, offer_id) for customer_id in self.get_customers_for_offer(offer_id))
