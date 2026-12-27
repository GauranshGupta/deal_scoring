# Personalized scoring v0.1

## Scope
A deterministic pure-Python scorer for one customer-offer pair. It produces a personalization score only; it does not claim to measure objective deal quality.

## Inputs
Profile fields: preferred/max budget, cuisine preferences, platform preferences, blocked restaurants/platforms, preferred/max ETA, dietary constraints.
Offer fields: price, cuisine, platform, restaurant, availability, estimated delivery minutes.

## Hard eligibility
A pair is ineligible when the offer is unavailable, the restaurant or platform is explicitly blocked, or the price exceeds the configured maximum budget.

If dietary constraints are present, the result is insufficient_data because the current offer contract has no dietary/allergen tags. Compatibility must not be inferred.

## Soft features

| Feature | Provisional weight | Interpretation |
|---|---:|---|
| Budget fit | 0.35 | 100 at/below preferred budget; linear decline to 0 at maximum budget |
| Cuisine match | 0.30 | Preference strength from 0 to 1, converted to 0–100 |
| Platform match | 0.15 | Preference strength from 0 to 1, converted to 0–100 |
| Delivery fit | 0.20 | 100 at/below preferred ETA; linear decline to 0 at maximum ETA |

The weighted average is renormalized over features with usable input data. Data confidence is the fraction of total feature weight represented by available features. Missing values are not silently treated as zero.

## Output
ScoringResult includes IDs, status, personalization score, per-feature scores, data confidence, reason codes, and model version. Current statuses are scored, ineligible, and insufficient_data.

## Explicit limitations
- Weights are initial hypotheses, not learned or validated parameters.
- This is not an objective deal score. Historical prices, quantity, fees, restaurant quality and comparable-market prices are not sufficiently represented in the current offer contract.
- Percentage discount is not scored: snapshots do not guarantee an independently verifiable original/reference price.
- Dietary compatibility cannot be determined until structured offer dietary tags exist.
- Restaurant rating is present in simulator restaurant events but is not yet joined to offer state.
- Behaviour counts and cross-offer ranking are not included yet.

## Next validation
Run unit tests and review feature semantics and provisional weights against hand-calculated scenarios. Only then wrap this pure component in a Flink pair-keyed operator.
