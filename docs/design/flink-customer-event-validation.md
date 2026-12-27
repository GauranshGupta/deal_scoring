# Customer event validation and event-time assignment

## Purpose

This milestone extends the first executable Flink job. It reads records from
Kafka topic `customer-events`, validates the common DealPulse event envelope
and the `occurred_at` timestamp, assigns event time, generates watermarks,
and forwards valid records unchanged to `dealpulse-processed-events`.

The job is still not a scoring engine. It establishes event-time semantics
before adding windows, keyed state, and incremental customer-offer evaluation.

## Dataflow

```text
Kafka customer-events
        |
        v
PyFlink KafkaSource (no source watermarks)
        |
        v
JSON envelope validation
        |
        v
Assign timestamp from occurred_at
        |
        v
Generate bounded-out-of-orderness watermarks (5 seconds)
        |
        v
Validate occurred_at format and timezone
        |
        v
PyFlink KafkaSink (AT_LEAST_ONCE)
        |
        v
Kafka dealpulse-processed-events
```

## Event time contract

- `occurred_at` is the business/event timestamp and drives event-time processing.
- `produced_at` is the producer publication timestamp. It is useful for
  measuring production/transport delay, but it does not define when the
  customer action happened.
- Timestamps must be ISO-8601 strings with an explicit timezone, such as
  `2026-12-27T12:05:02Z` or `2026-12-27T17:35:02+05:30`.
- The timestamp assigner converts `occurred_at` to epoch milliseconds.

## Watermark policy

The initial bounded-out-of-orderness allowance is five seconds. Conceptually,
the watermark trails the greatest event timestamp observed so far by this
allowance. Events arriving later than that bound may be considered late by
downstream event-time operators.

Five seconds is a development default, not a measured production SLA. We will
revisit it after observing realistic event disorder and delivery latency.
Watermarks are progress signals, not timers and not proof that no older event
can ever arrive.

## Invalid timestamps

Records without a parseable, timezone-aware `occurred_at` are filtered from
the processed output in this milestone. This is temporary. A later milestone
should route invalid records to a dead-letter topic with a reason rather than
silently discard them.

## Delivery semantics

The Kafka sink uses `AT_LEAST_ONCE`. Checkpointing is enabled, but this is not
an end-to-end exactly-once claim.

## Next milestones

1. Route invalid envelopes and timestamps to a dead-letter topic.
2. Observe watermark progression and late-event behaviour with controlled
   out-of-order test events.
3. Introduce keyed state for customer and offer streams.
4. Implement affected customer-offer pair recomputation.
