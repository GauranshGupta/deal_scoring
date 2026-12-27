# First Flink job: customer event validation

## Purpose

This is the first executable Flink milestone for DealPulse. It reads records
from Kafka topic `customer-events`, validates the common DealPulse event
envelope, and forwards valid records unchanged to
`dealpulse-processed-events`.

The job is intentionally not a scoring engine. It establishes the Kafka ->
Flink -> Kafka path before adding event-time logic, keyed state, and incremental
customer-offer evaluation.

## Dataflow

```text
Kafka customer-events
        |
        v
PyFlink KafkaSource
        |
        v
JSON envelope validation filter
        |
        v
PyFlink KafkaSink
        |
        v
Kafka dealpulse-processed-events
```

## Validation

A record is forwarded only if it is a JSON object containing non-empty string
values for the common envelope fields:

- event_id
- event_type
- schema_version
- occurred_at
- produced_at
- source
- entity_id

The payload must be a JSON object. Event-specific payload validation will be
added separately as the domain contracts are implemented.

Invalid records are filtered out in this first milestone. A later milestone
should route invalid records to a dead-letter topic rather than silently
discarding them.

## Delivery semantics

The Kafka sink uses `AT_LEAST_ONCE` delivery. This is deliberate: we are not
claiming end-to-end exactly-once processing. Checkpointing is enabled, but
exactly-once guarantees require compatible source, checkpoint, and sink
configuration and must be tested as a complete pipeline.

## Important runtime dependency

The Flink Kafka connector JAR must be available to the Flink runtime. The
Python package alone does not provide the Java connector implementation.
The cluster image and connector version must match Flink 1.20. The deployment
instructions will pin and install that connector before this job is submitted.

## Next milestones

1. Add a dead-letter output for invalid records.
2. Add event-time timestamps and watermarks.
3. Introduce keyed state for customer and offer streams.
4. Implement affected customer-offer pair recomputation.
