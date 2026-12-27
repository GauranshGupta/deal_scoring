# DealPulse Streaming Event Contracts

**Document version:** 0.1.0  
**Status:** Architecture baseline for review; not an implementation specification yet  
**Project:** DealPulse  
**Primary runtime:** Python 3.10 event producers; Apache Kafka; Apache Flink

## 1. Purpose and system boundary

DealPulse is a real-time, event-driven food-deal intelligence system. It consumes customer activity and changing marketplace data, maintains the state needed to evaluate offers, and publishes updated personalized deal scores.

DealPulse is not a marketplace and does not process customer payments or orders. Order events, where available, are used as behavioural and lifecycle signals. The user completes a purchase on the relevant delivery platform.

This document defines the first event and topic contracts. It does not yet define the complete Flink topology, state TTL values, scoring formulas, deployment configuration, or third-party data acquisition mechanism.

## 2. Core event design principles

1. An event records something that happened. It is not merely a snapshot of the current entity.
2. Every event has a stable unique `event_id`, an `event_type`, a schema version, and an event timestamp.
3. Use the entity identifier as the Kafka record key when preserving per-entity ordering is important.
4. Kafka ordering is guaranteed within a partition, not globally across a topic or across topics.
5. Events must be safe to replay. Consumers must handle duplicate delivery using event identity and appropriate state-transition rules.
6. Keep event time (`occurred_at`) separate from ingestion time (`produced_at` or broker/consumer observation time).
7. Monetary values must use an unambiguous decimal representation and currency. Do not encode money as an unspecified binary floating-point number.
8. Events are versioned. Consumers must define compatibility behaviour for unknown optional fields and unsupported schema versions.
9. Do not place sensitive personal information in event payloads unless it is necessary and explicitly governed. Use opaque identifiers.
10. Do not assume that every source platform exposes every event. The simulator may generate events initially; real integrations are a separate investigation.

## 3. Common event envelope

All v0.1 events use this logical envelope:

| Field | Type | Required | Meaning |
|---|---|---:|---|
| `event_id` | string | Yes | Globally unique identifier for this event |
| `event_type` | string | Yes | Stable event name, e.g. `OFFER_PRICE_UPDATED` |
| `schema_version` | string | Yes | Version of this event payload contract, initially `1.0` |
| `occurred_at` | RFC 3339 timestamp | Yes | When the business event happened, with timezone |
| `produced_at` | RFC 3339 timestamp | Yes | When the producer emitted the event, with timezone |
| `source` | string | Yes | Producer/system identifier |
| `entity_id` | string | Yes | Primary entity identifier associated with the event |
| `payload` | object | Yes | Event-specific fields |

Example:

```json
{
  "event_id": "evt_01JEXAMPLE0001",
  "event_type": "OFFER_PRICE_UPDATED",
  "schema_version": "1.0",
  "occurred_at": "2026-12-27T14:30:05Z",
  "produced_at": "2026-12-27T14:30:06Z",
  "source": "offer-simulator",
  "entity_id": "offer_501",
  "payload": {
    "restaurant_id": "rest_201",
    "canonical_product_id": "product_88",
    "currency": "INR",
    "new_item_price": "229.00"
  }
}
```

The Kafka record key is transported separately from the JSON value. For the example above, the key is `offer_501`.

## 4. Initial Kafka topics

Topic names are logical v0.1 names. Partition counts, replication factor, retention, cleanup policy, and production security settings will be decided during infrastructure setup.

| Topic | Kafka key | Initial event types | Primary purpose |
|---|---|---|---|
| `customer-events` | `customer_id` | `CUSTOMER_SEARCHED`, `CUSTOMER_VIEWED_OFFER`, `CUSTOMER_CLICKED_OFFER`, `CUSTOMER_SAVED_OFFER` | Behavioural activity |
| `customer-profile-events` | `customer_id` | `CUSTOMER_PROFILE_CREATED`, `CUSTOMER_PREFERENCES_UPDATED` | Profile and preference changes |
| `offer-events` | `offer_id` | `OFFER_CREATED`, `OFFER_PRICE_UPDATED`, `OFFER_DISCOUNT_UPDATED`, `OFFER_AVAILABILITY_CHANGED`, `OFFER_EXPIRED` | Offer lifecycle and commercial terms |
| `restaurant-events` | `restaurant_id` | `RESTAURANT_STATUS_CHANGED`, `RESTAURANT_METADATA_UPDATED` | Restaurant state |
| `order-events` | `order_id` | `ORDER_PLACED`, `ORDER_ACCEPTED`, `ORDER_DELIVERED`, `ORDER_CANCELLED` | Order lifecycle and derived behavioural signals |
| `deal-scores` | `customer_id` | `DEAL_SCORE_UPDATED`, `DEAL_SCORE_INVALIDATED` | Customer-facing score updates |

The `deal-scores` topic is keyed by `customer_id` so downstream consumers can process a customer's recommendation updates together. Each record still identifies the specific `offer_id`. The Flink scoring operator may use a composite logical key `(customer_id, offer_id)` for per-pair score state.

## 5. Event-specific payload contracts

### 5.1 Customer activity

Common payload fields:

| Field | Type | Required |
|---|---|---:|
| `customer_id` | string | Yes |
| `session_id` | string | No |
| `offer_id` | string | Depends on event |
| `search_query` | string | Only for search events |
| `event_context` | object | No |

Event-specific requirements:

- `CUSTOMER_SEARCHED`: `customer_id`, `search_query`.
- `CUSTOMER_VIEWED_OFFER`: `customer_id`, `offer_id`.
- `CUSTOMER_CLICKED_OFFER`: `customer_id`, `offer_id`.
- `CUSTOMER_SAVED_OFFER`: `customer_id`, `offer_id`.

A view or click is an observation of behaviour, not proof of purchase or preference. Preference inference must be handled by a separate, explicitly defined feature policy.

### 5.2 Customer profile changes

Payload fields for `CUSTOMER_PREFERENCES_UPDATED`:

| Field | Type | Required |
|---|---|---:|
| `customer_id` | string | Yes |
| `profile_version` | string or integer | Yes |
| `changed_fields` | object | Yes |
| `effective_at` | RFC 3339 timestamp | Yes |

The event should contain the changed fields or a clearly defined full profile snapshot. The contract must not ambiguously mix patch semantics and snapshot semantics. For the first implementation, use a full profile snapshot to make replay and state reconstruction straightforward; this choice can be revisited if payload size becomes material.

### 5.3 Offer lifecycle and updates

Payload fields:

| Field | Type | Required |
|---|---|---:|
| `offer_id` | string | Yes |
| `offer_version` | integer | Yes; starts at 1 and increases for each full snapshot update |
| `restaurant_id` | string | Yes |
| `canonical_product_id` | string | Yes |
| `platform_id` | string | Yes |
| `item_name` | string | Yes on create/snapshot |
| `cuisine` | string | Yes on create/snapshot |
| `currency` | string | Yes when price is present |
| `item_price` | decimal string | Yes on create/price update |
| `discount` | object | No |
| `is_available` | boolean | Yes on create/availability update |
| `estimated_delivery_minutes` | integer or null | No |
| `valid_from` | RFC 3339 timestamp | No |
| `valid_until` | RFC 3339 timestamp | No |

Price and discount changes must be represented as explicit events. A discount object must define its type and value, for example percentage or fixed amount; the meaning of a discount must never be inferred from an unlabelled number.

The event stream should carry enough information to reconstruct current offer state by replay. Every full offer snapshot must include a monotonically increasing entity-level `offer_version`; consumers apply only versions strictly greater than the currently stored version. Whether update events carry full snapshots or patches must be consistent per event type. For v0.1, prefer full state snapshots for offer updates.

### 5.4 Restaurant updates

Payload fields:

| Field | Type | Required |
|---|---|---:|
| `restaurant_id` | string | Yes |
| `platform_id` | string | Yes |
| `status` | string | Yes for status changes |
| `display_name` | string | No |
| `rating` | number or null | No |
| `review_count` | integer or null | No |

Restaurant events update restaurant-level state. Do not copy every restaurant attribute into every customer event.

### 5.5 Order lifecycle

Payload fields:

| Field | Type | Required |
|---|---|---:|
| `order_id` | string | Yes |
| `customer_id` | string | Yes |
| `offer_id` | string | Yes |
| `restaurant_id` | string | Yes |
| `platform_id` | string | Yes |
| `status` | string | Yes |
| `checkout_total` | decimal string | When known |
| `currency` | string | When checkout total is present |

The Kafka key is `order_id`, because the order lifecycle is the entity being updated. Customer-level analytics can derive customer signals from order events using `customer_id`; do not change the order topic key merely to make that downstream aggregation convenient.

## 6. Keys, partitioning and Flink state

Kafka keys and Flink keyed-state keys are related but are not interchangeable concepts.

- Kafka keys determine partition placement and per-partition ordering.
- Flink `keyBy` determines the logical key used to partition records for a keyed operator and scope keyed state.

Initial state ownership:

| State | Flink logical key | Example state |
|---|---|---|
| Customer profile | `customer_id` | Latest profile snapshot and version |
| Customer behaviour | `customer_id` | Bounded recent activity aggregates |
| Offer state | `offer_id` | Latest offer snapshot and version |
| Restaurant state | `restaurant_id` | Latest restaurant snapshot |
| Order lifecycle | `order_id` | Current status and transition metadata |
| Customer-offer evaluation | `(customer_id, offer_id)` | Eligibility and latest component/aggregate score |
| Customer ranking | `customer_id` | Current ranked offer set or ranking metadata |

A keyed operator cannot directly read arbitrary keyed state belonging to a different key. For example, an operator keyed by `offer_id` cannot directly look up all customer state keyed by `customer_id`.

When an offer update must affect customers, the topology must explicitly propagate the change. Options include a reverse-interest index, a broadcast/reference-state pattern where appropriate, or a two-stage stream that emits affected customer-offer pairs and then keys by the composite pair. We must select and test the mechanism after defining expected scale and relationship semantics.

Do not assume that every offer update should fan out to every customer. Define a relevance/interest rule and retain enough information to identify affected customer-offer pairs.

## 7. Incremental recomputation rules

The event's changed dependencies determine which scores may need recomputation.

| Incoming event | State updated | Potential recomputation scope |
|---|---|---|
| Customer profile update | Customer profile | That customer's currently relevant offers |
| Customer search/view/click/save | Customer behaviour | That customer's relevant offers if behaviour contributes to personalization |
| Offer price/discount/availability update | Offer state | Customers with an active relevant relationship to that offer |
| Restaurant update | Restaurant state | Relevant offers from that restaurant and their affected customers |
| Order lifecycle update | Order state; derived customer behaviour if policy says so | Customer-specific signals and scores affected by the derived change |

This is dependency-aware incremental processing. It does not mean that every event produces a score. Events that do not change a scoring input may update analytics state without triggering scoring.

The system must define how it handles an update that arrives before the corresponding entity creation event, stale versions, late events, and replays.

## 8. Output contract: deal-scores

Each score output identifies one customer-offer pair.

| Field | Type | Required |
|---|---|---:|
| `event_id` | string | Yes |
| `event_type` | string | Yes |
| `schema_version` | string | Yes |
| `occurred_at` | RFC 3339 timestamp | Yes |
| `customer_id` | string | Yes |
| `offer_id` | string | Yes |
| `score_version` | string or integer | Yes |
| `objective_score` | number or null | Yes |
| `personalization_score` | number or null | Yes |
| `final_score` | number or null | Yes |
| `rank` | integer or null | Yes |
| `status` | string | Yes |
| `reason_codes` | array of strings | Yes |
| `data_confidence` | string | Yes |
| `trigger_event_id` | string | Yes |

Initial statuses: `scored`, `ineligible`, `insufficient_data`, and `invalidated`. The exact status transition and ranking policy will be specified in the scoring design.

The `trigger_event_id` links an output to the event that caused the recomputation. If multiple events are coalesced into one calculation, the output should instead include a deterministic trigger/correlation reference that represents the consumed change set.

A score output is an update to one customer-offer relationship. Customer-level ranking is a separate concern and may require emitting rank updates for multiple offers when one score changes.

## 9. Time, ordering, duplicates and recovery

- Use `occurred_at` as the event-time field for event-time processing.
- Assign watermarks per source stream based on measured/assumed out-of-orderness; exact delays are configuration decisions, not hard-coded in this contract.
- Keep `produced_at` for producer-lag and ingestion-lag diagnostics.
- Use `event_id` for deduplication where replayed duplicates could cause repeated state transitions or output.
- Use entity version/sequence fields for state snapshot ordering where available. A timestamp alone may not provide a reliable tie-break for concurrent updates.
- Define late-event handling explicitly for each operator: accept and correct, side-output, or drop with metrics. Do not silently discard late events.
- Use Flink checkpoints for consistent operator-state recovery. End-to-end exactly-once requires compatible source/sink guarantees and transactional or idempotent sink behaviour; it is not implied by enabling checkpoints alone.
- Configure retention and compaction according to whether a topic is an event history or a latest-state changelog. Do not compact append-only behavioural history by default.

## 10. Open design decisions before implementation

The following are intentionally unresolved and must be decided with workload assumptions and tests:

1. Expected event rates, customer count, offer count and active customer-offer relationship count.
2. Kafka partition counts and replication/retention settings.
3. Schema encoding and registry choice (JSON initially versus Avro/Protobuf later).
4. Full snapshot versus patch policy for each update event. The v0.1 recommendation is full snapshots for profile and offer state updates.
5. Customer-offer relevance definition and reverse-index/fan-out strategy.
6. How customer ranking is maintained when one offer score changes.
7. Event-time watermark bounds and late-event policy.
8. State TTL and cleanup policies for behaviour, order and customer-offer state.
9. Currency, fee, tax, discount and checkout-total semantics.
10. Real-world data source availability, terms of service and permitted integration methods.

## 11. Out of scope for this contract

- Payment processing or placing orders.
- Assuming direct access to private Swiggy/Zomato internal event streams.
- A complete Flink implementation or production deployment.
- Final scoring weights or machine-learning models.
- UI/API implementation.
- Final database schema.

## 12. Acceptance criteria for the next implementation phase

Before implementing producers and consumers, the team should be able to:

1. Validate one sample payload for every initial event type.
2. Explain the Kafka key and ordering requirement for each topic.
3. Replay offer and profile snapshots to reconstruct current state.
4. Demonstrate duplicate-event handling using `event_id`.
5. Demonstrate that a price update affects only relevant customer-offer relationships under the chosen relevance policy.
6. Demonstrate that a customer profile update affects only that customer's relevant offers.
7. Trace a score output back to its triggering event.
