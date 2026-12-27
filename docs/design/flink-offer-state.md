# Flink keyed offer state

## Purpose

Maintain the latest valid full snapshot for each offer. This is the offer-side counterpart to the customer profile state processor.

## Data flow

`offer-events` -> validate full snapshot -> key by `payload.offer_id` -> Flink `ValueState` -> `dealpulse-offer-state`.

The processor accepts `OFFER_CREATED`, `OFFER_PRICE_UPDATED`, `OFFER_DISCOUNT_UPDATED`, and `OFFER_AVAILABILITY_CHANGED`. Each event carries a full snapshot, including `offer_version`.

## Version semantics

- The initial `OFFER_CREATED` snapshot has version 1.
- Every subsequent offer mutation increments `offer_version`.
- A snapshot is applied only if its version is strictly greater than the stored version.
- Duplicate and stale versions are ignored.
- A valid incoming snapshot can recover a missing or malformed state value.

The version is an entity-level sequence, not a timestamp. Producers must preserve monotonicity for each offer. If multiple independent producers can update the same offer, version allocation must move to a shared authoritative source.

## Validation

Malformed JSON, unsupported event types, mismatched entity identifiers, missing required snapshot fields, and invalid versions are filtered before key extraction. This prevents malformed records from crashing the key selector. A production design should additionally route rejected records to a dedicated DLQ and expose rejection metrics; this first state job filters them to keep the state-transition milestone focused.

## Runtime

The job reads from `offer-events` and writes accepted newer snapshots to `dealpulse-offer-state`. It uses Flink checkpoints every 10 seconds and an at-least-once Kafka sink. Downstream consumers should deduplicate by `offer_id` and `offer_version` if they require idempotent materialization.

## Local commands

Create the output topic:

```cmd
docker exec dealpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic dealpulse-offer-state --partitions 3 --replication-factor 1
```

Submit the job:

```cmd
docker exec dealpulse-jobmanager /opt/flink/bin/flink run -py /opt/dealpulse/src/dealpulse/flink_jobs/offer_state_job.py
```

Inspect output:

```cmd
docker exec -it dealpulse-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic dealpulse-offer-state --from-beginning --max-messages 5
```
