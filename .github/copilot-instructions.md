# DealPulse — Copilot Project Instructions

## Project objective
Build DealPulse as a real-time, event-driven food-deal intelligence system using Python event producers, Apache Kafka and Apache Flink. It consumes customer activity and marketplace changes, maintains relevant state, and publishes updated personalized deal scores. DealPulse is not a marketplace and does not process payments or place orders.

## Source of truth
- Read `docs/design/event-contracts.md` before implementing event producers, Kafka integration or Flink consumers.
- Read `docs/design/python-event-simulator.md` before changing the synthetic event simulator.
- The old standalone batch-scoring plan is historical context and is not the active architecture.
- Do not implement the old Candidate/UserProfile/ScoringResult batch pipeline as the primary system without an explicit architecture decision.

## Architecture rules
- Keep event generation independent from Kafka transport. The simulator must work with the Python standard library and emit schema-aligned event dictionaries/JSONL.
- Kafka record keys must follow the topic contracts. Remember Kafka partition ordering is per partition, not global.
- Flink keyed state is scoped to the Flink operator key. Do not assume one keyed operator can directly read state under another key.
- Use entity keys for entity state: customer_id, offer_id, restaurant_id and order_id. Use a composite customer-offer key for per-customer offer evaluation where appropriate.
- Recompute scores only when relevant scoring dependencies change. Define and test fan-out/relevance semantics rather than recalculating every offer for every customer.
- Keep scoring, stream transport, event generation and serving responsibilities separate.
- Do not assume direct access to private delivery-platform event streams. External data acquisition and terms of service require separate validation.

## Coding standards
- Target Python 3.10.
- Use type hints, focused functions and descriptive names.
- Prefer standard-library implementations unless a dependency is justified.
- Validate configuration and event inputs explicitly.
- Avoid global mutable state and unnecessary abstractions.
- Keep timestamps timezone-aware and monetary values represented unambiguously.

## Engineering rules
- Do not modify unrelated files.
- Do not invent business requirements or silently change event contracts.
- Do not add dependencies without explaining why.
- Do not generate the entire application in one task.
- Add pytest coverage for each implementation chunk.
- Never claim tests passed unless they were actually executed.
- Report every file created or modified and explain important design decisions.

## Learning constraints
The developer is learning software engineering and distributed stream processing. For each task:
1. Explain the component's purpose and its place in the architecture.
2. State the files to create or modify.
3. Explain responsibilities and trade-offs.
4. Implement only the requested chunk.
5. Add relevant tests and give exact Windows CMD commands.
6. Explain how to inspect and verify the result before proceeding.
