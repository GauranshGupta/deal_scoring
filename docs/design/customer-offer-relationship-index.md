# Customer-offer relationship index

## Purpose

The relationship index records customer-offer pairs for which DealPulse has observed direct offer intent. The first milestone creates a relationship on `CUSTOMER_VIEWED_OFFER`, `CUSTOMER_CLICKED_OFFER`, or `CUSTOMER_SAVED_OFFER`.

A search event does not create a pair because it does not identify a specific offer. Order events are not included in this first interaction index; they can be added later as a distinct, stronger signal with an explicit policy.

## Data model

The logical primary key is the composite pair `(customer_id, offer_id)`.

Each pair stores:
- per-event-type interaction counts;
- first and latest interaction timestamps;
- latest processed event ID.

The index maintains both directions:
- `customer_id -> set[offer_id]`;
- `offer_id -> set[customer_id]`.

This supports bounded fan-out:
- profile change: retrieve only offers already related to that customer;
- offer/restaurant change: retrieve only customers already related to that offer.

## Idempotency

The domain component tracks processed `event_id` values and ignores duplicate IDs during its process lifetime. This protects interaction counters from duplicate delivery in a single running instance.

This is not yet durable or distributed idempotency. A persistent implementation must commit the event deduplication record and relationship update atomically. The current in-memory implementation is a testable domain model, not the production index service.

## Candidate coverage limitation

This initial index is interaction-driven. It does not yet create relationships for customers who have never viewed, clicked, or saved an offer. Therefore, a new offer will not be recommended to every customer who might like it. The next candidate-generation milestone will add profile/offer matching (cuisine, budget, platform and eligibility constraints) and explicit relationship provenance such as `interaction` or `profile_match`.

Do not create the full Cartesian product of all customers and offers.

## Implementation boundary

The index is deliberately independent of Flink and Kafka. A keyed Flink operator cannot directly query arbitrary state owned by a different key. The next integration step will put this index behind a durable relationship service/adapter and publish recomputation requests to Kafka. For the local MVP, choose a transactional persistence layer before wiring consumers and producers; the in-memory object must not be mistaken for durable state.

## Local tests

```cmd
set PYTHONPATH=src
python -m pytest tests/test_relationship_index.py -v
```
