"""Consume latest offer-state snapshots and maintain the PostgreSQL catalogue."""

from __future__ import annotations

import argparse
import os


def run_offer_catalogue_consumer(
    bootstrap_servers: str = "localhost:9092",
    topic: str = "dealpulse-offer-state",
    group_id: str = "dealpulse-offer-catalogue",
    database_url: str | None = None,
) -> None:
    from kafka import KafkaConsumer

    from dealpulse.catalogue.offer_catalogue_repository import OfferCatalogueRepository

    repository = OfferCatalogueRepository(database_url)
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
            result = repository.apply_offer_snapshot(message.value)
            # PostgreSQL commit completes before the Kafka offset is advanced.
            consumer.commit()
            if result["applied"]:
                print(
                    f"OFFER_UPSERTED: {result['offer_id']} v{result['offer_version']}",
                    flush=True,
                )
            elif result["reason"] not in {"DUPLICATE_EVENT", "STALE_OR_EQUAL_VERSION"}:
                print(f"offer snapshot skipped: {result['reason']}", flush=True)
    finally:
        consumer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="dealpulse-offer-state")
    parser.add_argument("--group-id", default="dealpulse-offer-catalogue")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    args = parser.parse_args()
    run_offer_catalogue_consumer(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        database_url=args.database_url,
    )


if __name__ == "__main__":
    main()
