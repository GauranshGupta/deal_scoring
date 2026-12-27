# Relationship worker and transactional outbox

## Flow

`customer-events` -> Python Kafka consumer -> transactional PostgreSQL repository -> `recompute_outbox` -> outbox publisher -> `dealpulse-recompute-requests`.

Only view, click, and save events create customer-offer relationships. Search events are safely ignored by the repository's event parser.

## Consumer acknowledgement order

The consumer disables automatic offset commits. For each Kafka record:
1. Validate and process the event.
2. Insert its `event_id` into the deduplication ledger.
3. Upsert the relationship and insert a recompute outbox row in one PostgreSQL transaction.
4. Commit the Kafka offset only after the database transaction completes.

If the process crashes before offset commit, Kafka redelivers the record. The unique event ID prevents a second interaction increment.

## Outbox publication

The publisher locks pending rows with `FOR UPDATE SKIP LOCKED`, publishes each request, waits for Kafka acknowledgement, and marks it published in the same database transaction.

A crash after Kafka acknowledgement but before PostgreSQL commit can publish the same request again. This is at-least-once delivery, not exactly-once. Downstream consumers must deduplicate on `request_id`.

## Apply migration

The database volume already exists, so the new migration is not automatically executed. Apply it once:

```cmd
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra\postgres\migrations\002_recompute_outbox.sql
```

## Create topic

```cmd
docker exec dealpulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic dealpulse-recompute-requests --partitions 3 --replication-factor 1
```

## Run locally

Install requirements after pulling:

```cmd
python -m pip install -r requirements.txt
set PYTHONPATH=src
```

In separate CMD terminals (activate the virtual environment and set `PYTHONPATH=src` in each terminal):

```cmd
python -m dealpulse.relationships.relationship_worker consume
```

```cmd
python -m dealpulse.relationships.relationship_worker publish-outbox
```

The consumer and publisher are separate processes. The publisher can be restarted safely; pending rows remain in PostgreSQL.
