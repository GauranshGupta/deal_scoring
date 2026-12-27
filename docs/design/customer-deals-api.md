# Customer deals API and offer catalogue

The FastAPI service exposes personalized scores enriched with the current offer
catalogue snapshot. It is a read-only layer: it does not calculate scores,
mutate customer preferences, or call Kafka.

## Offer catalogue projection

Migration: `infra/postgres/migrations/005_offer_catalogue.sql`

The `offers` table owns offer-level attributes. The
`personalized_scores` table continues to own customer-offer scoring data.
The API joins these tables by `offer_id`; offer attributes are not copied into
the score table.

The projection worker consumes full snapshots from
`dealpulse-offer-state`. It validates the event, records `event_id` in
`processed_offer_events`, and upserts only a strictly higher `offer_version`.
The PostgreSQL transaction completes before the Kafka offset is committed.
This provides idempotent processing for duplicate deliveries; it does not
claim Kafka/PostgreSQL distributed exactly-once semantics.

Run the worker from the repository root:

```cmd
.venv\Scripts\activate.bat
set PYTHONPATH=src
python -m dealpulse.catalogue.offer_catalogue_worker
```

The worker expects Kafka at `localhost:9092` and PostgreSQL at the
`DATABASE_URL` default configured by the repository. Override
`--bootstrap-servers`, `--topic`, `--group-id`, or `--database-url` as needed.

## Endpoint

`GET /api/v1/customers/{customer_id}/deals`

Query parameters:

- `include_ineligible` (default `false`): include non-scored statuses for
  debugging, while still excluding unavailable offers.
- `limit` (default 20, range 1–100): page size.
- `offset` (default 0): number of rows to skip.

The endpoint returns only offers present in the catalogue and currently
available. By default it also returns only `scored` results. Results are
ranked by personalization score descending.

Each result contains score metadata and an `offer` object with the current
catalogue snapshot: restaurant ID, product ID, platform, item name, cuisine,
currency, price, discount, availability, ETA, validity window and catalogue
update timestamp.

Restaurant display name, rating, review count, food images and external
platform deep links are not part of the current offer snapshot contract. They
must be added through separate restaurant/product enrichment or explicitly
extended event contracts; the API does not fabricate them.

## Apply migration

```cmd
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra/postgres/migrations/005_offer_catalogue.sql
```

## Run API locally

```cmd
.venv\Scripts\activate.bat
set PYTHONPATH=src
python -m dealpulse.api.app
```

OpenAPI documentation: `http://127.0.0.1:8000/docs`.

## Example

```http
GET http://127.0.0.1:8000/api/v1/customers/customer_0019/deals
```

A result includes the existing score fields and a nested `offer` object.
The API uses an inner join, so a score is not presented as a deal until its
offer snapshot has reached the catalogue. Unavailable offers are filtered out.
