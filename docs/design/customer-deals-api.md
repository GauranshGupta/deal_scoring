# Customer deals API

The FastAPI service exposes the PostgreSQL personalized-score read model.
It is a read-only layer: it does not calculate scores, mutate customer
preferences, or call Kafka.

## Endpoint

`GET /api/v1/customers/{customer_id}/deals`

Query parameters:

- `include_ineligible` (default `false`): include ineligible and
  insufficient-data results when explicitly requested.
- `limit` (default 20, range 1–100): page size.
- `offset` (default 0): number of rows to skip.

The default response contains only `scored` rows, ranked by personalization
score descending. Null scores sort last. The response includes the total count
for the selected filter, pagination values, score feature breakdown, confidence,
reason codes, model version, and source snapshot versions.

## Run locally

Install the API dependencies after pulling:

```cmd
python -m pip install -r requirements.txt
```

Start the service from the repository root:

```cmd
.venv\Scripts\activate
set PYTHONPATH=src
python -m dealpulse.api.app
```

OpenAPI documentation is available at `http://127.0.0.1:8000/docs`.

## Example

```http
GET http://127.0.0.1:8000/api/v1/customers/customer_0019/deals
```

The endpoint returns score metadata, not complete restaurant or offer
descriptions. Those details will be joined from an offer catalogue/read model
when that data source is implemented.
