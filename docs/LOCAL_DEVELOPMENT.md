# DealPulse local development runbook

This runbook starts the existing local event-driven backend on Windows CMD.

## Prerequisites

- Docker Desktop running
- Repository checked out on `architecture/streaming-event-contracts`
- Python virtual environment at `.venv`
- Dependencies installed from `requirements.txt`

Open CMD in `C:\\Users\\DELL\\Desktop\\coding\\deal_scoring`.

## 1. Start infrastructure

```cmd
docker compose up -d
docker compose ps
```

Expected containers: Kafka, PostgreSQL, Kafka UI, Flink JobManager, Flink TaskManager.

Dashboards:
- Flink: http://localhost:8081
- Kafka UI: http://localhost:8080
- API docs: http://localhost:8000/docs

Do not run migrations on every startup. Migrations 001–006 have already been applied in the verified local database. The PostgreSQL volume is persistent.

## 2. Check and start Flink jobs

First inspect existing jobs:

```cmd
docker exec dealpulse-jobmanager flink list
```

There should be one RUNNING instance of each:
- `dealpulse.flink_jobs.customer_profile_state_job`
- `dealpulse.flink_jobs.offer_state_job`
- `dealpulse.flink_jobs.scoring_state_resolution_job`

Only submit a job if it is missing. Submit each missing job using its corresponding command:

```cmd
docker exec dealpulse-jobmanager flink run -d -t remote -m jobmanager:8081 -p 1 -pym dealpulse.flink_jobs.customer_profile_state_job -pyfs file:///opt/dealpulse/src
docker exec dealpulse-jobmanager flink run -d -t remote -m jobmanager:8081 -p 1 -pym dealpulse.flink_jobs.offer_state_job -pyfs file:///opt/dealpulse/src
docker exec dealpulse-jobmanager flink run -d -t remote -m jobmanager:8081 -p 1 -pym dealpulse.flink_jobs.scoring_state_resolution_job -pyfs file:///opt/dealpulse/src
```

Do not blindly submit all three every time; duplicate jobs consume resources and can duplicate processing.

## 3. Start Python workers

Each worker runs in its own CMD window. Repeat this setup in every worker window:

```cmd
cd /d C:\\Users\\DELL\\Desktop\\coding\\deal_scoring
.venv\\Scripts\\activate.bat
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

Do not start duplicate instances with the same consumer group.

## 4. Start the API

In another CMD window:

```cmd
cd /d C:\\Users\\DELL\\Desktop\\coding\\deal_scoring
.venv\\Scripts\\activate.bat
set PYTHONPATH=src
python -m dealpulse.api.app
```

API: http://localhost:8000
Swagger: http://localhost:8000/docs

## 5. Start the frontend

In another CMD window:

```cmd
cd /d C:\\Users\\DELL\\Desktop\\coding\\deal_scoring
python -m http.server 5173 --directory frontend
```

Frontend: http://localhost:5173

The frontend calls the API at http://localhost:8000. Keep the API and frontend terminals running.

## 6. Verify the system

```cmd
docker compose ps
docker exec dealpulse-jobmanager flink list
```

Then open the Flink dashboard, Kafka UI, frontend, and API docs.

## What data is ingested today?

The local development dataset is seeded/simulated:
- 8 restaurant records were verified in PostgreSQL from `restaurant-events`.
- 20 customer profile records were verified in PostgreSQL from `dealpulse-customer-state`; customer_0014 was updated to profile version 2 in the end-to-end test.
- Offer catalogue and personalized score projections were also populated and exercised.

This is not a live Swiggy/Zomato integration. Live marketplace ingestion, credentials, provider agreements, and production-grade connectors are not implemented or verified by this local setup.

## Shutdown

Stop Python worker/API/frontend processes with Ctrl+C in their respective CMD windows, then stop Docker:

```cmd
docker compose down
```

Do not use `docker compose down -v` unless you intentionally want to delete the persistent PostgreSQL volume and local database data.
