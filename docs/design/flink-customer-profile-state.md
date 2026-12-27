# Customer profile keyed state processor

## Goal

Maintain the latest customer profile snapshot in Flink keyed state, with one
state partition per `customer_id`. Publish a new snapshot to Kafka only when
an incoming profile event is valid and has a strictly higher
`profile_version` than the currently stored snapshot.

## Dataflow

```text
Kafka customer-profile-events
        |
        v
Parse customer_id
        |
        v
key_by(customer_id)
        |
        v
KeyedProcessFunction + ValueState
        |
        v
Kafka dealpulse-customer-state
```

## State transition rule

- First valid profile event for a customer: store and emit it.
- Incoming profile version greater than stored version: replace and emit.
- Same version: treat as duplicate and ignore.
- Lower version: treat as stale and ignore.
- Invalid event or customer_id/entity_id mismatch: ignore.

The profile version is the ordering authority for this first implementation.
The simulator currently emits version 1 on profile creation. A future
preferences-update producer must increment this version for every change.

## Why keyed state?

`key_by(customer_id)` routes all records for one customer to the same keyed
state partition. `ValueState` stores that customer's latest profile event.
Different customers can be processed independently and in parallel.

## Delivery semantics and limitations

The Kafka sink is AT_LEAST_ONCE. A task restart may cause a previously emitted
snapshot to be emitted again. Consumers should deduplicate using customer_id
and profile_version or make updates idempotent.

This first implementation has no state TTL: customer profiles are durable
reference state and should not expire merely because the customer is inactive.
Checkpointing is enabled; recovery behaviour must be tested separately.

## Run

Create the output topic:

```cmd
docker exec dealpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic dealpulse-customer-state --partitions 3 --replication-factor 1
```

Submit the job inside the Flink JobManager container:

```cmd
docker exec dealpulse-jobmanager /opt/flink/bin/flink run -py /opt/dealpulse/src/dealpulse/flink_jobs/customer_profile_state.py
```

## Next

Implement offer keyed state using `offer_id`, then design the relationship
index and affected-pair recomputation path.
