# Python event simulator and Kafka publisher

DealPulse uses a two-step ingestion path: the simulator generates deterministic synthetic events as JSON Lines (JSONL), then a separate Python publisher routes those events to Kafka.

## 1. Generate events

From the repository root:

```cmd
set PYTHONPATH=src
python -m dealpulse.simulators.cli --customers 20 --restaurants 8 --offers-per-restaurant 5 --events 200 --seed 42 --output data/events.jsonl
```

The output directory is created when needed. Each line contains one versioned event envelope. Initial events establish customer profiles, restaurant states, and offer snapshots. Subsequent events simulate searches, views, clicks, saves, offer price/discount/availability changes, and order lifecycles.

To write JSONL to stdout instead of a file:

```cmd
set PYTHONPATH=src
python -m dealpulse.simulators.cli --events 20
```

The same configuration and seed produce the same event sequence. The simulator advances a synthetic UTC event clock; it does not use wall-clock time.

## 2. Publish the JSONL file to Kafka

Start Kafka first, then run:

```cmd
set PYTHONPATH=src
python -m dealpulse.producers.kafka_producer_cli --input data/events.jsonl --bootstrap-servers localhost:9092
```

The publisher validates each event's type, entity identifier and payload key, routes it to the corresponding topic, uses the entity ID as the Kafka key, waits for broker acknowledgements, and reports the number published.

Routing is defined in `src/dealpulse/producers/producer.py`. Customer interactions go to `customer-events`; profile snapshots to `customer-profile-events`; offer changes to `offer-events`; restaurant changes to `restaurant-events`; and order lifecycle events to `order-events`.

## Scope and limitations

- The simulator creates synthetic data; it does not scrape or connect to live delivery platforms.
- The simulator itself does not connect to Kafka; publishing is handled by the separate Kafka adapter/CLI.
- It does not calculate deal scores. Scoring is performed downstream by the Flink resolution job using the Python scoring component.
- Generated events are illustrative workload inputs, not a claim that a real delivery platform exposes these exact event feeds.

## Tests

```cmd
set PYTHONPATH=src
python -m pytest tests/test_event_simulator.py tests/test_kafka_producer.py -v
```
