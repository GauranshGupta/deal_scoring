# PostgreSQL relationship persistence

## Why PostgreSQL

The in-memory relationship index proves the domain rules but loses state on process restart and cannot coordinate multiple workers. PostgreSQL provides a durable pair table with indexes in both lookup directions.

## Schema

- `customer_offer_relationships`: one row per observed `(customer_id, offer_id)`, with interaction counters and first/last event timestamps.
- `processed_customer_events`: event-ID deduplication ledger.

The repository inserts the event ID and upserts the relationship in the same transaction. A duplicate event ID is ignored. If the relationship write fails, the transaction rolls back the deduplication insert too.

## Local development configuration

The Compose service exposes PostgreSQL at `localhost:5432` and creates database `dealpulse`, user `dealpulse`, and a local-only development password. Do not reuse these credentials outside a local environment.

The repository accepts `DATABASE_URL`; its local default is:
`postgresql://dealpulse:dealpulse_local_dev@localhost:5432/dealpulse`.

The SQL bootstrap file is mounted into PostgreSQL's initialization directory. PostgreSQL runs these initialization scripts only when the data directory is first created. If a database volume already exists, apply the schema manually:

```cmd
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra\postgres\init\001_relationship_index.sql
```

Do not remove the PostgreSQL volume to rerun schema initialization; that would destroy persisted data.

## Start the service

```cmd
docker compose up -d postgres
docker compose ps postgres
```

Install the Python driver in the local virtual environment:

```cmd
python -m pip install -r requirements.txt
```

## Current boundary

This repository is the persistence adapter only. Kafka consumer orchestration, retry policy, dead-letter handling, and publication of recompute requests are the next integration task. The Flink jobs do not directly connect to PostgreSQL in this milestone.
