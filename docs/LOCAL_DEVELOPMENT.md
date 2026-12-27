# DealPulse local development runbook

This runbook starts the local event-driven MVP on Windows CMD. It assumes the repository is checked out locally and the dependencies are installed.

## Prerequisites

- Docker Desktop running
- Python 3.10
- Repository virtual environment at `.venv`
- Dependencies installed from `requirements.txt`

Open CMD in the repository root (for the original local checkout: `C:\Users\DELL\Desktop\coding\deal_scoring`).

## 1. Start infrastructure

```cmd
docker compose up -d
docker compose ps
```

Expected services: Kafka, PostgreSQL, Kafka UI, Flink JobManager, and Flink TaskManager.

Dashboards:
- Flink: http://localhost:8081
- Kafka UI: http://localhost:8080
- API docs: http://localhost:8000/docs (after starting the API)

The verified local database already has migrations 001–006 applied. On a fresh database, apply the SQL migrations in numeric order from `infra/postgres/migrations/` and the relationship-index initialization SQL before starting consumers. Do not delete the persistent PostgreSQL volume during ordinary shutdown.

## 2. Check and start Flink jobs

Inspect existing jobs first:

```cmd
docker exec dealpulse-jobmanager flink list
```

There should be one RUNNING instance of each job:
- `dealpulse.flink_jobs.customer_profile_state_job`
- `dealpulse.flink_jobs.offer_state_job`
- `dealpulse.flink_jobs.scoring_state_resolution_job`

Only submit a job if it is missing:

```cmd
docker exec dealpulse-jobmanager flink run -d -t remote -m jobmanager:8081 -p 1 -pym dealpulse.flink_jobs.customer_profile_state_job -pyfs file:///opt/dealpulse/src
docker exec dealpulse-jobmanager flink run -d -t remote -m jobmanager:8081 -p 1 -pym dealpulse.flink_jobs.offer_state_job -pyfs file:///opt/dealpulse/src
docker exec dealpulse-jobmanager flink run -d -t remote -m jobmanager:8081 -p 1 -pym dealpulse.flink_jobs.scoring_state_resolution_job -pyfs file:///opt/dealpulse/src
```

Do not submit duplicate jobs: they consume limited local Docker memory/task slots and may duplicate processing.

## 3. Generate and publish synthetic events

Start infrastructure and Flink jobs first. From the repository root:

```cmd
cd /d C:\Users\DELL\Desktop\coding\deal_scoring
.venv\Scripts\activate.bat
set PYTHONPATH=src
python -m dealpulse.simulators.cli --customers 20 --restaurants 8 --offers-per-restaurant 5 --events 200 --seed 42 --output data/events.jsonl
python -m dealpulse.producers.kafka_producer_cli --input data/events.jsonl --bootstrap-servers localhost:9092
```

The simulator writes deterministic, synthetic versioned events to JSONL. The separate Kafka publisher validates and routes them to the relevant topics using entity IDs as Kafka keys. It does not connect to live Swiggy/Zomato feeds.

## 4. Start Python workers

Run each worker in its own CMD window. Repeat this setup in every worker window:

```cmd
cd /d C:\Users\DELL\Desktop\coding\deal_scoring
.venv\Scripts\activate.bat
set PYTHONPATH=src
```

Start one instance of each worker:

| Worker | Command | Responsibility |
|---|---|---|
| Offer projection | `python -m dealpulse.catalogue.offer_catalogue_worker` | Projects Flink offer state into PostgreSQL |
| Restaurant projection | `python -m dealpulse.catalogue.restaurant_catalogue_worker` | Projects restaurant events into PostgreSQL |
| Customer profile projection | `python -m dealpulse.profiles.profile_worker` | Projects Flink customer state into PostgreSQL |
| Interaction relationship index | `python -m dealpulse.relationships.relationship_worker consume` | Tracks customer view/click/save relationships |
| Profile fanout | `python -m dealpulse.relationships.relationship_worker consume-profile-updates` | Enqueues affected pairs after profile changes |
| Offer fanout | `python -m dealpulse.relationships.relationship_worker consume-offer-updates` | Enqueues affected pairs after offer changes |
| Outbox publisher | `python -m dealpulse.relationships.relationship_worker publish-outbox` | Publishes pending recomputation requests |
| Score sink | `python -m dealpulse.scoring.score_sink_worker` | Persists computed scores in PostgreSQL |

**Operational note:** For a clean first-time run, start the projections and relationship consumers before publishing events, then start/keep the outbox publisher and score sink running. Do not run duplicate consumers with the same group ID. If you have already published the seed stream, do not blindly replay it into an existing local database; use a clean test dataset/database or understand the event/version deduplication behaviour first.

## 5. Start the API

In another CMD window:

```cmd
cd /d C:\Users\DELL\Desktop\coding\deal_scoring
.venv\Scripts\activate.bat
set PYTHONPATH=src
python -m dealpulse.api.app
```

API: http://localhost:8000  
Swagger UI: http://localhost:8000/docs

## 6. Start the frontend

In another CMD window:

```cmd
cd /d C:\Users\DELL\Desktop\coding\deal_scoring
python -m http.server 5173 --directory frontend
```

Frontend: http://localhost:5173

Keep both API and frontend processes running. The frontend's local development origin is allowed by the API CORS configuration.

## 7. Verify the system

```cmd
docker compose ps
docker exec dealpulse-jobmanager flink list
curl http://127.0.0.1:8000/health
```

Then open the Flink dashboard, Kafka UI, API docs, and frontend. To verify a profile update, check the accepted profile version in the API response, the projected version in `customer_profiles`, and matching `profile_version` values in `personalized_scores`. The API returns 202 when a profile snapshot is accepted; downstream projections and score recomputation are asynchronous.

Useful SQL:

```sql
SELECT customer_id, profile_version, preferred_budget,
       preferred_cuisines, preferred_platforms
FROM customer_profiles
WHERE customer_id = 'customer_0014';

SELECT customer_id, offer_id, profile_version, offer_version,
       personalization_score, status
FROM personalized_scores
WHERE customer_id = 'customer_0014'
ORDER BY updated_at DESC;
```

## Current data and limitations

The local environment uses seeded/simulated data. The verified development database contained 8 restaurant records and 20 customer profiles; the profile update test advanced customer_0014 to profile version 2. The simulator creates synthetic customer, restaurant, offer, interaction, and order-lifecycle events.

There is no verified live Swiggy/Zomato integration in this project. Real marketplace ingestion, credentials, provider agreements, and production connectors are not implemented. The current relationship index is interaction-driven (view/click/save); profile-based candidate discovery for customers who have not interacted with an offer remains future work.

## Shutdown

Stop Python workers, API, and frontend with Ctrl+C in their respective terminals, then stop containers:

```cmd
docker compose down
```

Do not run `docker compose down -v` unless you intentionally want to delete the persistent PostgreSQL volume and local database data.
