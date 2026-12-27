"""Project latest Flink customer-state snapshots into PostgreSQL."""
from __future__ import annotations
import argparse
import os


def run(bootstrap_servers="localhost:9092", topic="dealpulse-customer-state",
        group_id="dealpulse-customer-profile-read-model", database_url=None):
    from kafka import KafkaConsumer
    from dealpulse.profiles.profile_repository import CustomerProfileRepository
    repository = CustomerProfileRepository(database_url)
    consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap_servers.split(","),
        group_id=group_id, enable_auto_commit=False, auto_offset_reset="earliest",
        value_deserializer=lambda value: value.decode("utf-8"))
    print(f"Consuming {topic}; group={group_id}", flush=True)
    try:
        for message in consumer:
            result = repository.apply_snapshot(message.value)
            consumer.commit()
            if result["applied"]:
                print(f"PROFILE_UPSERTED: {result['reason']}", flush=True)
            elif result["reason"] not in {"DUPLICATE_EVENT", "STALE_VERSION"}:
                print(f"profile snapshot skipped: {result['reason']}", flush=True)
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="dealpulse-customer-state")
    parser.add_argument("--group-id", default="dealpulse-customer-profile-read-model")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    args = parser.parse_args()
    run(args.bootstrap_servers, args.topic, args.group_id, args.database_url)


if __name__ == "__main__":
    main()
