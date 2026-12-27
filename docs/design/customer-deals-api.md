# Customer deals API and offer catalogue

The FastAPI service exposes personalized scores enriched with current offer
and restaurant projections. It also accepts full customer-preference snapshots
and publishes them to Kafka; Flink and PostgreSQL project those events
asynchronously. The API does not calculate scores or interact with delivery
platform checkout systems.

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

Restaurant display name, rating and review count are joined from the separate
restaurant projection. Food images and external platform deep links are not
present in the current event contract and are not fabricated.

## Apply migration

```cmd
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra/postgres/migrations/005_offer_catalogue.sql
docker exec -i dealpulse-postgres psql -U dealpulse -d dealpulse < infra/postgres/migrations/006_restaurant_and_customer_profiles.sql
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


## Current-score consistency and restaurant enrichment

The deals read query requires both score versions to match the current projections:
`personalized_scores.offer_version = offers.offer_version` and
`personalized_scores.profile_version = customer_profiles.profile_version`.
A score is therefore hidden while either an offer or profile update is waiting
for recomputation. This is intentional: the API does not pair a stale score
with a new price or new preferences. Once the recompute pipeline writes the
matching score version, the deal becomes visible again.

Restaurant metadata is projected from `restaurant-events` into
`restaurants` by `restaurant_catalogue_worker`. Restaurant rows are keyed by
(`restaurant_id`, `platform_id`); events are deduplicated by event_id and
older occurred_at values cannot overwrite newer snapshots. Active restaurants
are included; explicitly non-active restaurants are excluded. Missing
restaurant metadata remains nullable and is not fabricated.

Run the restaurant projection:

```cmd
set PYTHONPATH=src
python -m dealpulse.catalogue.restaurant_catalogue_worker
```

## Customer profile API and projection

The profile projection consumes full snapshots from `dealpulse-customer-state`
(the output of the existing Flink customer-profile state job) and persists the
latest `profile_version` in `customer_profiles`.

Run the profile projection:

```cmd
set PYTHONPATH=src
python -m dealpulse.profiles.profile_worker
```

- `GET /api/v1/customers/{customer_id}/profile` returns the latest projected profile.
- `PUT /api/v1/customers/{customer_id}/profile` publishes a complete
  `CUSTOMER_PREFERENCES_UPDATED` snapshot to `customer-profile-events` and
  returns HTTP 202 with the event ID/version. The read projection is
  asynchronous; GET may briefly return the previous version until Flink and
  the projection worker process the event.

Profile updates are full snapshots, not partial patches. The API validates
budget/ETA ranges and preference strengths. The event producer uses the
customer_id as Kafka key. Concurrent updates should be serialized per customer
by the caller until an optimistic concurrency token is added.
