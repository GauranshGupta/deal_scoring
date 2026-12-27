# Customer event validation, event time, and dead-letter routing

## Purpose

The Flink job reads raw customer events from Kafka, validates the common
DealPulse event envelope and the `occurred_at` timestamp, and routes each
record to one of two Kafka topics:

- `dealpulse-processed-events`: valid records, forwarded unchanged.
- `dealpulse-dead-letter-events`: invalid records, wrapped with the original
  raw event and a machine-readable `error_reason`.

Valid records receive event timestamps from `occurred_at` and bounded
out-of-orderness watermarks. The initial allowance is five seconds.

## Dataflow

```text
Kafka customer-events
        |
        v
     Raw events
       /   \
      /     \
 Invalid   Valid
   |         |
   v         v
Attach     Assign event time
reason     from occurred_at
   |         |
   v         v
Kafka DLQ  Watermarks (5 seconds)
             |
             v
          Kafka processed
```

## Dead-letter record format

The DLQ preserves the original source record as a string and adds a reason:

```json
{
  "raw_event": "{...original event...}",
  "error_reason": "INVALID_OCCURRED_AT_FORMAT"
}
```

Known reason codes include:

- `INVALID_JSON`
- `EVENT_MUST_BE_JSON_OBJECT`
- `MISSING_OR_INVALID_FIELD:<field>`
- `PAYLOAD_MUST_BE_JSON_OBJECT`
- `INVALID_OCCURRED_AT_FORMAT`
- `OCCURRED_AT_MUST_INCLUDE_TIMEZONE`

The original input is retained so that failures can be inspected and, after
correction, replayed. This first DLQ version does not yet implement automated
replay or a retry policy.

## Event time contract

- `occurred_at` is the business/event timestamp.
- `produced_at` is the producer publication timestamp.
- Timestamps must be ISO-8601 with an explicit timezone.
- Epoch milliseconds are derived from `occurred_at`.

## Watermark policy

The initial bounded-out-of-orderness allowance is five seconds. It is a
development default, not a measured production SLA. Watermarks are progress
signals, not timers and not proof that older events cannot arrive.

## Delivery semantics

Both Kafka sinks use `AT_LEAST_ONCE`. Checkpointing is enabled, but this is
not an end-to-end exactly-once claim. Downstream consumers should be prepared
for duplicate records and use event IDs for deduplication where appropriate.

## Local topic provisioning

Create the DLQ topic before submitting the job:

```cmd
docker exec dealpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic dealpulse-dead-letter-events --partitions 3 --replication-factor 1
```

## Next milestones

1. Verify valid and invalid routing using controlled test records.
2. Observe watermark progression and late-event behaviour with a windowed
   diagnostic operator.
3. Introduce keyed state for customer and offer streams.
4. Implement affected customer-offer pair recomputation.
