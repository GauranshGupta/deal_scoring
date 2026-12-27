# Relationship worker and transactional outbox

## Flow

The relationship service consumes three independent event streams:

- `customer-events` -> relationship consumer -> transactional PostgreSQL relationship index and interaction recompute outbox rows.
- `customer-profile-events` -> profile fan-out consumer -> affected customer-offer pairs -> transactional recompute outbox rows.
- `offer-events` -> offer fan-out consumer -> affected customer-offer pairs -> transactional recompute outbox rows.

The outbox publisher sends pending requests to `dealpulse-recompute-requests`.

Only view, click, and save events create customer-offer relationships. Search events are safely ignored because they do not identify an offer.

## Fan-out rules

- A customer profile snapshot affects only rows selected by `customer_id`.
- An offer snapshot affects only rows selected by `offer_id`.
- No Cartesian product of customers and offers is created.
- Profile and offer events are validated as full snapshots and must carry a positive integer `profile_version` or `offer_version`.
- `relationship_entity_versions` stores the highest applied version for each entity. Older or equal versions are ignored.
- `processed_relationship_trigger_events` provides durable event-ID deduplication.
- Version advancement, event deduplication, and all affected outbox inserts happen in one PostgreSQL transaction. A failure rolls back the complete fan-out.

The version ledger assumes each consumer group replays its retained topic history from the beginning when first introduced. If topic retention or offsets mean historical versions are skipped, bootstrap the ledger from authoritative snapshots before enabling fan-out.

## Consumer acknowledgement order

All consumers disable automatic offset commits. For each Kafka record:
1. Validate and process the event.
2. Commit the database transaction (deduplication, version update, and relationship/outbox mutations as applicable).
3. Commit the Kafka offset only after the database transaction completes.

If the process crashes before offset commit, Kafka redelivers the record. Durable event-ID uniqueness prevents duplicate state transitions.

## Outbox publication

The publisher locks pending rows with `FOR UPDATE SKIP LOCKED`, publishes each request, waits for Kafka acknowledgement, and marks it published in the same database transaction.

A crash after Kafka acknowledgement but before PostgreSQL commit can publish the same request again. This is at-least-once delivery, not exactly-once. Downstream consumers must deduplicate on `request_id`.

## Apply migrations

The database volume already exists, so new migrations are not automatically executed. Apply both migrations once, in order (002 may already be applied):

```cmd
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra\postgres\migrations\002_recompute_outbox.sql
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra\postgres\migrations\003_relationship_fanout.sql
```

## Run locally

Install requirements after pulling:

```cmd
python -m pip install -r requirements.txt
set PYTHONPATH=src
```

In separate CMD terminals (activate the virtual environment and set `PYTHONPATH=src` in each terminal):

Customer interaction index:

```cmd
python -m dealpulse.relationships.relationship_worker consume
```

Customer profile fan-out:

```cmd
python -m dealpulse.relationships.relationship_worker consume-profile-updates
```

Offer fan-out:

```cmd
python -m dealpulse.relationships.relationship_worker consume-offer-updates
```

Outbox publisher:

```cmd
python -m dealpulse.relationships.relationship_worker publish-outbox
```

Each consumer and the publisher is a separate long-running process. The publisher can be restarted safely; pending rows remain in PostgreSQL.
