# DealPulse Domain Model Contracts

**Document version:** 0.1.0  
**Status:** Approved implementation baseline for Phase 2  
**Runtime:** Python 3.10  
**Repository:** `GauranshGupta/deal_scoring`

This document is the source of truth for the first three domain models. Copilot must follow these contracts and must not invent or silently change fields, types, defaults, or business rules.

## 1. Design principles

- Domain models represent and validate data; they do not perform scoring or orchestration.
- Use Python dataclasses and Python 3.10-compatible type annotations.
- Use `Decimal` for monetary and quantity values. Do not use binary floats for money.
- Use explicit construction-time validation in `__post_init__`.
- Do not silently coerce invalid values (for example, strings to numbers or booleans to integers).
- Required strings must contain non-whitespace characters. Do not silently rewrite identifiers or labels.
- Use timezone-aware datetimes for observation and scoring timestamps. Naive datetimes are invalid.
- Keep models independent of JSON loading, APIs, databases, and platform-specific SDKs.
- Do not add methods that calculate checkout costs, feature scores, eligibility, ranking, or explanations.

## 2. Candidate

**File:** `src/dealpulse/models/candidate.py`  
**Tests:** `tests/test_candidate.py`

### Responsibility

A `Candidate` represents one platform-specific listing for a food item. The same canonical product may have multiple candidates across restaurants or delivery platforms.

It stores listing facts and validates their basic shape. It does not calculate checkout cost or deal scores.

### Fields

| Field | Type | Required/default | Meaning |
|---|---|---|---|
| `candidate_id` | `str` | Required | Unique platform-listing identifier |
| `canonical_product_id` | `str` | Required | Identifier for the normalized product used to group comparable listings |
| `restaurant_id` | `str` | Required | Restaurant identifier |
| `platform` | `str` | Required | Delivery platform identifier/name |
| `item_name` | `str` | Required | Listing display name |
| `cuisine` | `str` | Required | Cuisine category/label |
| `item_price` | `Decimal` | Required | Listed item price, before checkout fees and discounts |
| `quantity` | `Decimal` | Required | Portion quantity |
| `quantity_unit` | `str` | Required | Unit for quantity, e.g. `g`, `ml`, or `piece` |
| `is_available` | `bool` | Required | Whether the listing is currently orderable |
| `observed_at` | `datetime` | Required | Time at which this listing snapshot was observed |
| `rating` | `Optional[float]` | `None` | Observed rating on a 0–5 scale |
| `review_count` | `Optional[int]` | `None` | Number of reviews supporting the rating |
| `estimated_delivery_minutes` | `Optional[int]` | `None` | Estimated delivery duration in minutes |

### Validation

1. All required string fields must be strings and non-empty after whitespace checking.
2. `item_price` must be a `Decimal` greater than zero. Reject floats and booleans rather than silently converting them.
3. `quantity` must be a `Decimal` greater than zero.
4. `quantity_unit` must be a non-empty string. Unit normalization/conversion belongs outside this model.
5. `is_available` must be a boolean.
6. `observed_at` must be a timezone-aware `datetime`.
7. If `rating` is present, it must be numeric (not boolean) and between 0 and 5 inclusive.
8. If `review_count` is present, it must be an integer (not boolean) and non-negative.
9. If `estimated_delivery_minutes` is present, it must be an integer (not boolean) and greater than zero.
10. Optional values may be `None`; do not replace missing values with fabricated defaults.

### Explicit exclusions

Do not add delivery fee, service fee, taxes, discount, historical price, dietary tags, or location fields in this first Candidate contract. Checkout components and additional listing metadata will be designed separately. Because dietary/allergen metadata is not yet represented here, the first Candidate model alone cannot prove that a listing satisfies a dietary restriction; do not claim otherwise in eligibility logic.

## 3. UserProfile

**File:** `src/dealpulse/models/user_profile.py`  
**Tests:** `tests/test_user_profile.py`

### Responsibility

A `UserProfile` represents explicit user preferences and constraints used by the personalization and eligibility layers. It stores preferences; it does not calculate personalization scores.

### Fields

| Field | Type | Required/default | Meaning |
|---|---|---|---|
| `user_id` | `str` | Required | Unique user identifier |
| `preferred_budget` | `Decimal` | Required | Soft target checkout budget in the configured currency |
| `max_budget` | `Optional[Decimal]` | `None` | Optional strict checkout budget ceiling |
| `preferred_cuisines` | `Dict[str, float]` | `field(default_factory=dict)` | Cuisine preference strengths, each from 0.0 to 1.0 |
| `preferred_restaurants` | `Dict[str, float]` | `field(default_factory=dict)` | Restaurant preference strengths keyed by restaurant ID, each from 0.0 to 1.0 |
| `blocked_restaurants` | `Set[str]` | `field(default_factory=set)` | Restaurant IDs explicitly excluded by the user |
| `minimum_rating` | `Optional[float]` | `None` | Optional minimum acceptable observed rating, 0–5 |
| `preferred_eta_minutes` | `Optional[int]` | `None` | Soft target delivery time |
| `max_eta_minutes` | `Optional[int]` | `None` | Optional strict maximum delivery time |
| `preferred_platforms` | `Dict[str, float]` | `field(default_factory=dict)` | Platform preference strengths keyed by platform, each from 0.0 to 1.0 |
| `blocked_platforms` | `Set[str]` | `field(default_factory=set)` | Platforms explicitly excluded by the user |
| `dietary_constraints` | `Set[str]` | `field(default_factory=set)` | User-declared dietary constraints; enforcement requires compatible candidate metadata |

### Validation

1. `user_id` must be a non-empty string.
2. `preferred_budget` must be a `Decimal` greater than zero.
3. If `max_budget` is present, it must be a `Decimal` greater than zero and must not be lower than `preferred_budget`. The preferred budget is a soft target; the maximum is a hard ceiling.
4. Preference mappings must be dictionaries with non-empty string keys and numeric values (not booleans) in the inclusive range 0.0–1.0.
5. Blocked restaurant/platform identifiers and dietary constraint labels must be non-empty strings.
6. `minimum_rating`, when present, must be numeric (not boolean) and between 0 and 5 inclusive.
7. `preferred_eta_minutes` and `max_eta_minutes`, when present, must be positive integers (not booleans).
8. If both ETA values are present, `max_eta_minutes` must not be lower than `preferred_eta_minutes`.
9. Use `default_factory` for mutable defaults. Do not share mutable dictionaries or sets between profile instances.
10. Do not silently coerce invalid types.

### Preference semantics

- A missing key in a preference mapping means no explicit preference for that item; it is not a dislike.
- A preference strength of 0.0 means no positive preference, not an explicit block. Explicit exclusions belong in the blocked sets.
- The meaning of an unlisted cuisine/restaurant/platform and the baseline scores are scoring-policy decisions, not model responsibilities.
- Dietary constraints are recorded here, but cannot be reliably enforced until candidate dietary/allergen metadata is designed and available.

## 4. ScoringResult

**File:** `src/dealpulse/models/scoring_result.py`  
**Tests:** `tests/test_scoring_result.py`

### Responsibility

A `ScoringResult` represents the outcome of evaluating one candidate for one user in one candidate-set context. It stores scores, component breakdown, explanations and reproducibility metadata. It does not calculate any score.

### Fields

| Field | Type | Required/default | Meaning |
|---|---|---|---|
| `candidate_id` | `str` | Required | Candidate that was evaluated |
| `user_id` | `str` | Required | User for whom the result was calculated |
| `candidate_set_id` | `str` | Required | Comparison group/context identifier |
| `objective_score` | `Optional[float]` | `None` | Objective score, 0–100, if calculable |
| `personalization_score` | `Optional[float]` | `None` | Personalization score, 0–100, if calculable |
| `final_score` | `Optional[float]` | `None` | Final personalized score, 0–100, if calculable |
| `rank` | `Optional[int]` | `None` | Positive rank assigned after ranking |
| `feature_scores` | `Dict[str, Optional[float]]` | `field(default_factory=dict)` | Named feature scores on a 0–100 scale; unavailable features use `None` |
| `explanations` | `List[str]` | `field(default_factory=list)` | Deterministic human-readable reasons |
| `data_confidence` | `str` | Required | One of `"high"`, `"medium"`, or `"low"` |
| `status` | `str` | Required | One of `"scored"` or `"insufficient_data"` |
| `model_version` | `str` | Required | Scoring model version, e.g. `"0.1.0"` |
| `profile_version` | `str` | Required | User-profile version/snapshot identifier |
| `scored_at` | `datetime` | Required | Time at which the result was generated; timezone-aware |

### Validation

1. Required identifiers and version strings must be non-empty strings.
2. Scores, when present, must be numeric (not boolean), finite, and between 0 and 100 inclusive.
3. Rank, when present, must be a positive integer (not boolean).
4. Feature-score keys must be non-empty strings. Values must be `None` or finite numeric values between 0 and 100 inclusive; booleans are invalid.
5. Explanations must be a list of non-empty strings.
6. `data_confidence` must be exactly `"high"`, `"medium"`, or `"low"`.
7. `status` must be exactly `"scored"` or `"insufficient_data"`.
8. `scored_at` must be a timezone-aware `datetime`.
9. If status is `"scored"`, all three aggregate scores must be present.
10. If status is `"insufficient_data"`, aggregate scores and rank may be `None`; do not invent a partial final score.
11. Use independent mutable defaults for feature scores and explanations.

### Score breakdown naming

The following feature keys are canonical for v0.1:

Objective:
- `cost_competitiveness`
- `quantity_value`
- `quality`
- `discount_attractiveness`
- `historical_price_advantage`

Personalization:
- `budget_fit`
- `cuisine_fit`
- `restaurant_fit`
- `delivery_time_fit`
- `platform_fit`

A feature may be absent from the dictionary if it was not evaluated. If included with a `None` value, it was considered but unavailable.

## 5. Cross-model and implementation rules

- `Candidate.candidate_id` identifies the platform listing; `canonical_product_id` identifies the normalized product. They are not interchangeable.
- `Candidate.item_price` is the listed item price, not the final checkout total.
- `UserProfile.preferred_budget` and `max_budget` refer to checkout cost, not item price. The cost calculator must calculate that amount later.
- Model constructors must reject booleans where numeric values are expected, because Python treats `bool` as a subclass of `int`.
- Use `math.isfinite` for float score/rating validation.
- Use `dataclasses.field(default_factory=...)` for mutable fields.
- Prefer raising `TypeError` for incorrect types and `ValueError` for values that violate a valid type's domain constraints. Tests should assert the appropriate exception category.
- Keep validation readable; small private validation helpers are acceptable if they reduce duplication without introducing unnecessary abstractions.
- Do not add serialization methods or external validation libraries in this phase.

## 6. Required test coverage

Each model must have its own test module.

### Candidate tests

- Valid full construction.
- Optional fields omitted.
- Empty/whitespace required strings.
- Wrong types for identifiers, price, quantity, availability and timestamp.
- Zero/negative price and quantity.
- Rating below 0 and above 5; boolean rating.
- Negative/non-integer/boolean review count.
- Zero/negative/non-integer/boolean ETA.
- Naive datetime rejection.

### UserProfile tests

- Valid minimal profile using default preference collections.
- Valid profile with all preference fields populated.
- Mutable defaults are independent between instances.
- Empty user ID.
- Invalid or non-positive budgets.
- Maximum budget below preferred budget.
- Invalid preference keys and strengths, including booleans and out-of-range values.
- Invalid minimum rating.
- Invalid ETA values and inconsistent ETA bounds.
- Invalid blocked IDs and dietary constraint labels.

### ScoringResult tests

- Valid scored result.
- Valid insufficient-data result.
- Independent mutable defaults.
- Empty identifiers/version strings.
- Scores outside range, non-finite scores and booleans.
- Invalid feature-score values.
- Invalid rank.
- Empty/non-string explanations.
- Invalid confidence/status values.
- Missing aggregate scores when status is scored.
- Naive timestamp rejection.

## 7. Scope boundary

This phase implements only the three domain models and their unit tests. Do not implement eligibility, feature calculations, scoring, ranking, explanations, JSON loading, API integration, or streaming integration as part of this phase.
