"""Read simulator JSONL and publish events to Kafka."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from kafka import KafkaProducer

from .producer import KafkaEventPublisher


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish DealPulse JSONL events to Kafka.")
    parser.add_argument("--input", type=Path, required=True, help="Input JSONL event file.")
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Kafka bootstrap server list (default: localhost:9092).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Number of queued records to await before continuing.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.batch_size <= 0:
        print("error: --batch-size must be greater than zero", file=sys.stderr)
        return 2
    if not args.input.is_file():
        print(f"error: input file does not exist: {args.input}", file=sys.stderr)
        return 2

    producer = None
    try:
        producer = KafkaProducer(
            bootstrap_servers=[server.strip() for server in args.bootstrap_servers.split(",")],
            acks="all",
            retries=5,
            max_in_flight_requests_per_connection=1,
            linger_ms=10,
        )
        publisher = KafkaEventPublisher(producer)
        pending = []
        published = 0

        with args.input.open("r", encoding="utf-8") as event_file:
            for line_number, line in enumerate(event_file, start=1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ValueError(f"invalid JSON on line {line_number}: {error}") from error

                pending.append(publisher.publish(event))
                published += 1

                if len(pending) >= args.batch_size:
                    for future in pending:
                        future.get(timeout=30)
                    pending.clear()

        for future in pending:
            future.get(timeout=30)
        producer.flush(timeout=30)
        print(f"Published {published} events to Kafka.")
        return 0
    except Exception as error:
        print(f"error: Kafka publishing failed: {error}", file=sys.stderr)
        return 1
    finally:
        if producer is not None:
            producer.close(timeout=30)


if __name__ == "__main__":
    raise SystemExit(main())
