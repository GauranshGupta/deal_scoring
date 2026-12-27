# Scoring state resolution

## Contract

A recompute request is a trigger, not a historical copy of profile or offer data.
The scoring operator resolves the latest customer profile and offer snapshot it
has observed when it evaluates the request.

Required request fields:

- `request_id`: stable identifier used for downstream deduplication.
- `customer_id`: customer whose preferences apply.
- `offer_id`: offer being evaluated.

Reference snapshots are the full versioned events emitted by the existing
customer-profile and offer-state jobs. Customer snapshots are ordered by
`profile_version`; offer snapshots are ordered by `offer_version`. The
resolver ignores a snapshot whose version is not strictly greater than the
stored version.

The output contains the request ID, pair key, customer and offer IDs, the
snapshot versions used, model version, and the deterministic scorer result.

## PyFlink topology

`dealpulse-customer-state` + `dealpulse-offer-state` are merged into a
reference-update stream and broadcast into the pair resolver. Recompute
requests are keyed by the composite customer-offer pair. The operator looks
up both latest snapshots and calls the pure Python scoring function.

If either snapshot is missing, the request is retained in checkpointed keyed
ValueState. A processing-time timer retries resolution every second. Requests
for the same pair coalesce while waiting; the most recently received request
envelope is retained because the snapshot versions, not the trigger payload,
determine the score inputs.

## Delivery and consistency

- Kafka source offsets and Flink operator state participate in checkpoints.
- The Kafka sink is configured for at-least-once delivery.
- A crash can therefore cause a score record to be emitted more than once.
  Consumers must deduplicate using `request_id` or a score identity derived
  from pair + profile version + offer version + model version.
- The result records the exact profile and offer versions used.
- “Latest” means latest version observed by this operator, not a global
  guarantee that no newer update is still in flight elsewhere.
- Requests and reference updates are independent Kafka streams. If a request
  arrives before either snapshot, the timer retries until both are available.

## MVP limitations and next hardening steps

Broadcast state is replicated to each scoring subtask. This is suitable for
the small local simulator, not an unbounded customer/offer catalogue. A
production design should partition reference state and explicitly route
affected pairs, or use a dedicated state-resolution/materialized-view service.

The first version does not yet implement:
- profile/offer update fanout into recompute requests for all existing pairs;
- bounded retry/expiry and a dead-letter path for permanently missing snapshots;
- output compaction/upsert semantics or a persistent score table;
- downstream score deduplication;
- explicit pair-level dirty/running state beyond coalescing requests while
  snapshots are missing. The synchronous operator processes one record at a
  time per key, so updates arriving after a score simply trigger a subsequent
  evaluation.

## Run

Create the output topic:

```cmd
docker exec dealpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic dealpulse-scores --partitions 3 --replication-factor 1
```

Submit the job inside the JobManager container:

```cmd
docker exec -it dealpulse-jobmanager python -m dealpulse.flink_jobs.scoring_state_resolution_job
```

Consume results:

```cmd
docker exec dealpulse-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic dealpulse-scores --from-beginning
```
