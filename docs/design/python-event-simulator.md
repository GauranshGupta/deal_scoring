# DealPulse Python Event Simulator

This module generates deterministic synthetic events for the DealPulse Kafka + Flink pipeline. It uses only the Python standard library and does not connect to Kafka.

## Run from the repository root

Activate the existing virtual environment, then run:

```cmd
set PYTHONPATH=src
python -m dealpulse.simulators.cli --customers 20 --restaurants 8 --offers-per-restaurant 5 --events 200 --seed 42 --output data/events.jsonl
```

To stream JSONL to the terminal instead:

```cmd
set PYTHONPATH=src
python -m dealpulse.simulators.cli --events 20
```

The generated file contains one JSON event per line. The first events establish customer profiles, restaurant states and offer snapshots. The remaining events simulate searches, views, clicks, saves, offer price/discount/availability changes, and order lifecycles.

## Reproducibility

The same configuration and seed produce the same event sequence. Event IDs are sequential within a run. The simulator advances a synthetic UTC event clock; it does not use wall-clock time.

## Scope

- Generates synthetic data only.
- Does not publish to Kafka.
- Does not calculate deal scores.
- Does not claim to model real Swiggy/Zomato source feeds.
- Keeps Kafka producer and Flink consumer integration as later tasks.

## Tests

```cmd
set PYTHONPATH=src
python -m pytest tests/test_event_simulator.py -v
```
