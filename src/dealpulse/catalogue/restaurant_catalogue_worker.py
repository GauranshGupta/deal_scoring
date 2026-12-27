"""Consume restaurant-events and maintain the PostgreSQL restaurant projection."""
from __future__ import annotations
import argparse
import os


def run(bootstrap_servers="localhost:9092", topic="restaurant-events",
        group_id="dealpulse-restaurant-catalogue", database_url=None):
    from kafka import KafkaConsumer
    from dealpulse.catalogue.restaurant_catalogue_repository import RestaurantCatalogueRepository
    repository = RestaurantCatalogueRepository(database_url)
    consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap_servers.split(","),
        group_id=group_id, enable_auto_commit=False, auto_offset_reset="earliest",
        value_deserializer=lambda value: value.decode("utf-8"))
    print(f"Consuming {topic}; group={group_id}", flush=True)
    try:
        for message in consumer:
            result = repository.apply_event(message.value)
            consumer.commit()
            if result["applied"]:
                print(f"RESTAURANT_UPSERTED: {result['restaurant_id']}", flush=True)
            elif result["reason"] not in {"DUPLICATE_EVENT", "STALE_EVENT"}:
                print(f"restaurant event skipped: {result['reason']}", flush=True)
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="restaurant-events")
    parser.add_argument("--group-id", default="dealpulse-restaurant-catalogue")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    args = parser.parse_args()
    run(args.bootstrap_servers, args.topic, args.group_id, args.database_url)


if __name__ == "__main__":
    main()
