"""Kafka-to-PostgreSQL relationship worker and transactional outbox publisher."""

from __future__ import annotations

import argparse
import json
import os
import signal
import time
from typing import Optional


def run_relationship_consumer(
    bootstrap_servers: str = "localhost:9092",
    topic: str = "customer-events",
    group_id: str = "dealpulse-relationship-index",
    database_url: Optional[str] = None,
) -> None:
    """Consume customer activity, persist it, then commit Kafka offsets."""
    from kafka import KafkaConsumer
    from dealpulse.relationships.postgres_relationship_repository import (
        PostgresRelationshipRepository,
    )

    repository = PostgresRelationshipRepository(database_url)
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
            result = repository.apply_customer_event(message.value)
            # Commit only after the database transaction has completed.
            # Replays after a crash are harmless because event_id is unique.
            consumer.commit()
            if result.applied:
                print(
                    f"relationship updated: {result.customer_id} -> {result.offer_id}",
                    flush=True,
                )
            elif result.reason != "INVALID_OR_UNSUPPORTED_EVENT":
                print(f"event skipped: {result.reason}", flush=True)
    finally:
        consumer.close()


def publish_outbox_once(
    bootstrap_servers: str = "localhost:9092",
    database_url: Optional[str] = None,
    batch_size: int = 100,
) -> int:
    """Publish pending requests; mark published only after Kafka acknowledgement.

    A crash after Kafka acknowledges but before the SQL commit can cause a
    duplicate publication. Consumers must deduplicate using request_id.
    """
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
    parser.add_argument("mode", choices=("consume", "publish-outbox"))
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="customer-events")
    parser.add_argument("--group-id", default="dealpulse-relationship-index")
    parser.add_argument("--database-url", default=None)
    args = parser.parse_args()

    if args.mode == "consume":
        run_relationship_consumer(
            args.bootstrap_servers, args.topic, args.group_id, args.database_url
        )
    else:
        run_outbox_publisher(args.bootstrap_servers, args.database_url)


if __name__ == "__main__":
    main()
