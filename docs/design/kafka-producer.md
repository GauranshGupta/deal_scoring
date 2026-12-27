# Kafka producer adapter

## Responsibility

The simulator creates domain events; this adapter transports those events to Kafka. It does not generate events, interpret deal scores, or implement Flink processing.

## Routing and keys

| Event family | Topic | Kafka key |
|---|---|---|
| Customer activity | `customer-events` | `customer_id` |
| Customer profile | `customer-profile-events` | `customer_id` |
| Offer lifecycle | `offer-events` | `offer_id` |
| Restaurant state | `restaurant-events` | `restaurant_id` |
| Order lifecycle | `order-events` | `order_id` |

The adapter checks that `payload.<entity key>` matches the envelope's `entity_id`. This prevents silently routing an event with a contradictory key.

## Delivery behaviour

The CLI uses `kafka-python` with `acks="all"`, retries, and a bounded batch of outstanding send futures. It waits for each future, so broker-side send errors are surfaced rather than silently ignored. This is not an end-to-end exactly-once guarantee: producer idempotence, consumer deduplication, and Flink checkpoint/sink semantics remain separate concerns.

## Run locally

Start a Kafka broker reachable at `localhost:9092`, then install dependencies and run:

```cmd
python -m pip install -r requirements.txt
set PYTHONPATH=src
python -m dealpulse.simulators.cli --customers 20 --restaurants 8 --offers-per-restaurant 5 --events 200 --seed 42 --output data/events.jsonl
python -m dealpulse.producers.kafka_producer_cli --input data/events.jsonl --bootstrap-servers localhost:9092
```

The producer CLI does not create topics. Create the five input topics before publishing, or configure the broker to allow automatic topic creation in a local-only development environment. Production topic provisioning should be explicit.

## Tests

Unit tests use a fake producer and do not require a Kafka broker:

```cmd
python -m pytest tests/test_kafka_producer.py -v
```
