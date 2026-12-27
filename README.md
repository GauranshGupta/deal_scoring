# DealPulse

Personalized real-time food-deal intelligence: event-driven customer and offer state, incremental scoring, and a PostgreSQL-backed deals API.

## Local development

See the complete Windows CMD startup procedure in [docs/LOCAL_DEVELOPMENT.md](docs/LOCAL_DEVELOPMENT.md).

Quick start:
1. Start Docker Desktop and run `docker compose up -d`.
2. Check/submit the three Flink jobs (avoid duplicates).
3. Start the Python projection, relationship, outbox, and score-sink workers in separate CMD windows.
4. Start the API on port 8000.
5. Start the frontend with `python -m http.server 5173 --directory frontend`.

Open the frontend at http://localhost:5173 and API docs at http://localhost:8000/docs.

## Current scope

The local environment uses seeded/simulated events. Restaurant, customer profile, offer, and score projections have been exercised locally. This repository does not currently provide a verified live Swiggy/Zomato marketplace connector.
