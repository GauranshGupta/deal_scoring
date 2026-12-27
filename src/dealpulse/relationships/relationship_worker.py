"""Kafka-to-PostgreSQL relationship workers and transactional outbox publisher."""

from __future__ import annotations

import argparse
import json
import os
import signal
import time
from typing import Optional


def _run_event_consumer(
    *,
    topic: str,
    group_id: str,
    apply_event,
    bootstrap_servers: str = "localhost:9092",
) -> None:
    """Consume one event stream and commit offsets after its DB transaction."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers.split(","),
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda value: value.decode("utf-8"),
    )
    print(f"Consuming {topic}; group={group_id}", flush=True)
    try:
        for message in consumer:
            result = apply_event(message.value)
            # The repository commits dedupe/version/outbox atomically first.
            consumer.commit()
            if result.applied:
                print(
                    f"{result.reason}: entity={result.entity_id}; "
                    f"affected_pairs={len(result.affected_pairs)}",
                    flush=True,
                )
            elif result.reason not in {
                "INVALID_OR_UNSUPPORTED_EVENT",
                "INVALID_OR_UNSUPPORTED_PROFILE_EVENT",
                "INVALID_OR_UNSUPPORTED_OFFER_EVENT",
            }:
                print(f"event skipped: {result.reason}", flush=True)
    finally:
        consumer.close()


def run_relationship_consumer(
    bootstrap_servers: str = "localhost:9092",
    topic: str = "customer-events",
    group_id: str = "dealpulse-relationship-index",
    database_url: Optional[str] = None,
) -> None:
    """Consume customer view/click/save activity into the relationship index."""
    from dealpulse.relationships.postgres_relationship_repository import (
        PostgresRelationshipRepository,
    )

    repository = PostgresRelationshipRepository(database_url)

    def apply(raw_event):
        result = repository.apply_customer_event(raw_event)
        # Keep the interaction worker's existing result shape for its logs.
        return type(
            "InteractionResult",
            (),
            {
                "applied": result.applied,
                "reason": result.reason,
                "entity_id": result.customer_id,
                "affected_pairs": ((result.customer_id, result.offer_id),)
                if result.applied else (),
            },
        )()

    _run_event_consumer(
        topic=topic,
        group_id=group_id,
        apply_event=apply,
        bootstrap_servers=bootstrap_servers,
    )


def run_customer_profile_consumer(
    bootstrap_servers: str = "localhost:9092",
    database_url: Optional[str] = None,
) -> None:
    """Fan out profile snapshots to only the customer's existing relationships."""
    from dealpulse.relationships.postgres_relationship_repository import (
        PostgresRelationshipRepository,
    )

    repository = PostgresRelationshipRepository(database_url)
    _run_event_consumer(
        topic="customer-profile-events",
        group_id="dealpulse-profile-fanout",
        apply_event=repository.apply_customer_profile_event,
        bootstrap_servers=bootstrap_servers,
    )


def run_offer_consumer(
    bootstrap_servers: str = "localhost:9092",
    database_url: Optional[str] = None,
) -> None:
    """Fan out offer snapshots to only customers related to that offer."""
    from dealpulse.relationships.postgres_relationship_repository import (
        PostgresRelationshipRepository,
    )

    repository = PostgresRelationshipRepository(database_url)
    _run_event_consumer(
        topic="offer-events",
        group_id="dealpulse-offer-fanout",
        apply_event=repository.apply_offer_event,
        bootstrap_servers=bootstrap_servers,
    )


def publish_outbox_once(
    bootstrap_servers: str = "localhost:9092",
    database_url: Optional[str] = None,
    batch_size: int = 100,
) -> int:
    """Publish pending requests; delivery is at-least-once, keyed by request_id."""
    from kafka import KafkaProducer
    import psycopg

    dsn = database_url or os.environ.get(
        "DATABASE_URL",
        "postgresql://dealpulse:dealpulse_local_dev@localhost:5432/dealpulse",
    )
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
    )
    published = 0
    try:
        with psycopg.connect(dsn) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT request_id, customer_id, offer_id, trigger_event_id,
                           trigger_event_type, created_at
                    FROM recompute_outbox
                    WHERE status = 'PENDING'
                    ORDER BY created_at
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (batch_size,),
                )
                rows = cursor.fetchall()
                for row in rows:
                    request_id, customer_id, offer_id, trigger_id, trigger_type, created_at = row
                    payload = {
                        "request_id": request_id,
                        "customer_id": customer_id,
                        "offer_id": offer_id,
                        "trigger_event_id": trigger_id,
                        "trigger_event_type": trigger_type,
                        "requested_at": created_at.isoformat(),
                    }
                    producer.send(
                        "dealpulse-recompute-requests",
                        key=customer_id.encode("utf-8"),
                        value=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
                    ).get(timeout=30)
                    cursor.execute(
                        """
                        UPDATE recompute_outbox
                        SET status = 'PUBLISHED', published_at = NOW()
                        WHERE request_id = %s AND status = 'PENDING'
                        """,
                        (request_id,),
                    )
                    published += 1
        producer.flush(timeout=30)
        return published
    finally:
        producer.close(timeout=30)


def run_outbox_publisher(
    bootstrap_servers: str = "localhost:9092",
    database_url: Optional[str] = None,
    poll_seconds: float = 2.0,
) -> None:
    """Continuously publish pending outbox rows."""
    stopping = False

    def stop(_signum, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    while not stopping:
        count = publish_outbox_once(bootstrap_servers, database_url)
        if count:
            print(f"Published {count} recompute requests.", flush=True)
        else:
            time.sleep(poll_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "mode",
        choices=(
            "consume",
            "consume-profile-updates",
            "consume-offer-updates",
            "publish-outbox",
        ),
    )
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="customer-events")
    parser.add_argument("--group-id", default="dealpulse-relationship-index")
    parser.add_argument("--database-url", default=None)
    args = parser.parse_args()

    if args.mode == "consume":
        run_relationship_consumer(
            args.bootstrap_servers, args.topic, args.group_id, args.database_url
        )
    elif args.mode == "consume-profile-updates":
        run_customer_profile_consumer(args.bootstrap_servers, args.database_url)
    elif args.mode == "consume-offer-updates":
        run_offer_consumer(args.bootstrap_servers, args.database_url)
    else:
        run_outbox_publisher(args.bootstrap_servers, args.database_url)


if __name__ == "__main__":
    main()
