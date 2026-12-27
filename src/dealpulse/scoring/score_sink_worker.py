"""Consume resolved scores from Kafka and persist the latest pair read model."""

from __future__ import annotations

import argparse
import os


def run_score_sink(
    bootstrap_servers: str = "localhost:9092",
    topic: str = "dealpulse-scores",
    group_id: str = "dealpulse-score-read-model",
    database_url: str | None = None,
) -> None:
    from kafka import KafkaConsumer

    from dealpulse.scoring.postgres_score_repository import PostgresScoreRepository

    repository = PostgresScoreRepository(database_url)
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
            result = repository.apply_score_event(message.value)
            # Commit only after the PostgreSQL transaction has completed.
            consumer.commit()
            if result["applied"]:
                print(
                    f"{result['reason']}: {result['customer_id']} -> {result['offer_id']}",
                    flush=True,
                )
            elif result["reason"] not in {"DUPLICATE_REQUEST", "STALE_OR_EQUAL_VERSION"}:
                print(f"score skipped: {result['reason']}", flush=True)
    finally:
        consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="dealpulse-scores")
    parser.add_argument("--group-id", default="dealpulse-score-read-model")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    args = parser.parse_args()
    run_score_sink(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        database_url=args.database_url,
    )


if __name__ == "__main__":
    main()
