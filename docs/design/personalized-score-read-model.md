# Personalized score read model

The Flink scoring resolver publishes score envelopes to `dealpulse-scores`.
The score sink worker consumes that topic and maintains one current row per
`(customer_id, offer_id)` in PostgreSQL.

## Data model

- `processed_score_requests` deduplicates Kafka deliveries by `request_id`.
- `personalized_scores` stores the latest accepted score, feature breakdown,
  confidence, reason codes, model version, and source entity versions.
- The primary key is the customer-offer pair.
- Customer ranking is indexed by customer, score descending, and update time.

A score replaces the existing row only when neither source version regresses
and at least one source version advances. This prevents a delayed score based
on an older offer or customer snapshot from overwriting a newer result.

## Delivery semantics

The worker disables Kafka auto-commit. It commits the Kafka offset only after
the PostgreSQL transaction finishes. If the process crashes after the database
commit but before the offset commit, Kafka may redeliver the message;
`processed_score_requests` makes that replay idempotent.

This provides an idempotent PostgreSQL read model over an at-least-once Kafka
consumer. It does not make the upstream Flink-to-Kafka sink exactly-once.

## Local setup

Apply the migration once:

```cmd
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra/postgres/migrations/004_personalized_scores.sql
```

Start the consumer from the project root in a separate terminal:

```cmd
.venv\Scripts\activate
set PYTHONPATH=src
python -m dealpulse.scoring.score_sink_worker
```

The consumer uses the `dealpulse-score-read-model` group and starts from the
earliest available score record for its first run. Historical score records
will be replayed into the read model; version checks ensure older snapshots do
not overwrite newer rows.

## Useful query

```sql
SELECT customer_id, offer_id, status, personalization_score,
       profile_version, offer_version, model_version, updated_at
FROM personalized_scores
WHERE customer_id = 'customer_0013'
ORDER BY personalization_score DESC NULLS LAST, updated_at DESC;
```

The next layer can expose this table through a read-only API. The API should
not calculate scores; it should query this materialized read model.
