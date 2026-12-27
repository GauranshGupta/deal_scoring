> **Architecture correction (2026-12-27):** This file contains the original batch-scoring plan and is retained as historical context. It is superseded as the active implementation roadmap by [docs/design/event-contracts.md](docs/design/event-contracts.md). DealPulse is being developed as an event-driven Kafka + Apache Flink streaming system. Do not implement the old standalone batch-scoring phases or treat the old "Current Development Status" section below as current. The streaming implementation roadmap will replace this document in a subsequent architecture update.

# DealPulse — Personalized Deal Scoring Engine

**Project version:** 0.1.0  
**Status:** Initial development  
**Language:** Python 3.10  
**Testing:** Pytest 9.x  
**Development approach:** Object-oriented, modular and test-driven where practical.

---

## 1. Project Overview

DealPulse is a personalized deal intelligence system initially focused on food-delivery platforms.

Its objective is to identify and rank the best available deals for an individual user by considering both objective offer quality and personal preferences.

The system must not simply select the cheapest listing.

A good deal should account for:

- Effective checkout cost.
- Quantity-adjusted value.
- Restaurant and product quality.
- Discount attractiveness.
- Historical price advantage.
- User budget and preferences.
- Delivery convenience.

The first development milestone is an independently executable Python scoring engine. Integration with Kafka, Flink, databases and APIs will come later.

## 2. Core Scoring Architecture

The engine has two principal scoring layers.

### 2.1 Objective Deal Score

Evaluates the listing independently of individual user preferences.

Initial proposed weights:

| Feature | Weight |
|---|---:|
| Cost competitiveness | 30% |
| Quantity-adjusted value | 20% |
| Quality | 20% |
| Discount attractiveness | 15% |
| Historical price advantage | 15% |

Formula:

O = 0.30C + 0.20V + 0.20Q + 0.15D + 0.15H

### 2.2 Personalization Score

Evaluates how well the listing matches the user's preferences.

Initial proposed weights:

| Feature | Weight |
|---|---:|
| Budget fit | 30% |
| Cuisine preference | 20% |
| Restaurant preference | 20% |
| Delivery-time fit | 20% |
| Platform preference | 10% |

Formula:

P = 0.30B + 0.20K + 0.20R + 0.20E + 0.10L

### 2.3 Final Personalized Score

S = 0.70O + 0.30P

All component scores should normally be on a 0–100 scale.

These weights are initial hypotheses. They must be validated with test scenarios before being considered stable.

## 3. Business Rules

### Hard constraints

Candidates violating configured hard constraints must be excluded.

Examples:

- Product unavailable.
- Dietary restriction violated.
- Strict maximum budget exceeded.
- Delivery unsupported at the user's location.
- Explicitly blocked restaurant or platform.

### Soft preferences

Soft preferences influence scores without automatically excluding candidates.

Examples:

- Preferred cuisine.
- Preferred restaurant.
- Preferred platform.
- Preferred budget.
- Preferred delivery time.

### Missing information

- Never fabricate missing values.
- Do not silently assign missing information a score of zero or 100.
- Renormalize applicable feature weights when information is unavailable.
- Track data confidence.
- Return insufficient_data when required information is inadequate.

### Comparability

Only comparable listings should compete in the same candidate group.

Quantity must be normalized before comparing different portion sizes.

### Reproducibility

Every scoring result should preserve:

- Candidate-set ID.
- User/profile version.
- Scoring-model version.
- Feature values.
- Scoring timestamp.

## 4. Technology and Engineering Decisions

- Python 3.10.
- Object-oriented design with clear component responsibilities.
- Dataclasses where appropriate.
- Python type hints.
- Pytest for unit testing.
- JSON for initial input datasets.
- No machine-learning model in v0.1.
- No unnecessary external dependencies.
- Business logic must remain separate from data loading and application entry points.

Use classes where they provide meaningful encapsulation. Do not create classes for every trivial helper function.

## 5. Target Project Structure

```text
deal_scoring/
│
├── .github/
│   └── copilot-instructions.md
│
├── data/
│   ├── candidates.json
│   └── user_profile.json
│
├── src/
│   └── dealpulse/
│       ├── __init__.py
│       │
│       ├── models/
│       │   ├── __init__.py
│       │   ├── candidate.py
│       │   ├── user_profile.py
│       │   └── scoring_result.py
│       │
│       ├── validation/
│       │   ├── __init__.py
│       │   └── eligibility.py
│       │
│       ├── features/
│       │   ├── __init__.py
│       │   ├── cost.py
│       │   ├── value.py
│       │   ├── quality.py
│       │   ├── discount.py
│       │   └── historical.py
│       │
│       ├── scoring/
│       │   ├── __init__.py
│       │   ├── normalization.py
│       │   ├── objective_scorer.py
│       │   ├── personalization_scorer.py
│       │   ├── scoring_engine.py
│       │   └── ranking.py
│       │
│       ├── explanations/
│       │   ├── __init__.py
│       │   └── explanation_generator.py
│       │
│       └── config/
│           ├── __init__.py
│           └── scoring_config.py
│
├── tests/
│   ├── test_eligibility.py
│   ├── test_cost.py
│   ├── test_objective_scorer.py
│   ├── test_personalization.py
│   └── test_scoring_engine.py
│
├── main.py
├── requirements.txt
├── README.md
└── plan.md
```

This is the target structure. Files should be created incrementally as their implementation phase begins.

## 6. Implementation Roadmap

### Phase 1 — Project Foundation

- [x] Create project directory.
- [x] Create Python virtual environment.
- [x] Create modular package structure.
- [x] Install pytest.
- [ ] Add project-level Copilot instructions.
- [ ] Add this implementation plan.

### Phase 2 — Domain Models

- [ ] Implement Candidate.
- [ ] Implement UserProfile.
- [ ] Implement ScoringResult.
- [ ] Define field types and validation rules.
- [ ] Add model tests.

### Phase 3 — Eligibility and Validation

- [ ] Implement EligibilityChecker.
- [ ] Implement hard constraint validation.
- [ ] Handle unavailable candidates.
- [ ] Handle invalid and missing data.
- [ ] Add eligibility tests.  
  
### Phase 4 — Objective Feature Calculations  
  
- [ ] Checkout cost calculation.  
- [ ] Quantity-adjusted value.  
- [ ] Bayesian-adjusted quality.  
- [ ] Discount attractiveness.  
- [ ] Historical price advantage. 
- [ ] Unit tests for every component. 
  
### Phase 5 — Personalization

- [ ] Budget fit.
- [ ] Cuisine preference.
- [ ] Restaurant preference.
- [ ] Delivery-time fit.
- [ ] Platform preference.
- [ ] Personalization tests.

### Phase 6 — Scoring and Ranking

- [ ] Feature normalization.
- [ ] Missing-value handling.
- [ ] Objective scoring.
- [ ] Personalization scoring.
- [ ] Final score calculation.
- [ ] Ranking and tie-breaking.
- [ ] End-to-end scoring tests.

### Phase 7 — Explanations

- [ ] Generate deterministic explanations.
- [ ] Provide feature-level breakdown.
- [ ] Provide data confidence.
- [ ] Validate explanation correctness.

### Phase 8 — Integration

- [ ] Load candidate JSON data.
- [ ] Load user profile JSON data.
- [ ] Execute scoring engine through main.py.
- [ ] Display ranked candidates.
- [ ] Add sample end-to-end scenarios.

## 7. Object-Oriented Responsibilities

| Component | Responsibility |
|---|---|
| Candidate | Represent platform-specific listing data |
| UserProfile | Represent user preferences and constraints |
| ScoringResult | Represent score and breakdown |
| EligibilityChecker | Validate candidate eligibility |
| CostCalculator | Calculate checkout cost |
| ValueCalculator | Calculate quantity-adjusted value |
| QualityScorer | Calculate quality score |
| ObjectiveScorer | Aggregate objective features |
| PersonalizationScorer | Aggregate personal preferences |
| DealScoringEngine | Orchestrate scoring |
| DealRanker | Rank candidates |
| ExplanationGenerator | Produce deterministic explanations |

## 8. Development Workflow

Every implementation task must follow this sequence:

1. Understand the business requirement.
2. Define the component's responsibility.
3. Identify its inputs and outputs.
4. Identify dependencies on other components.
5. Agree on the interface before implementation.
6. Implement only the current task.
7. Write and run relevant tests.
8. Review the code for correctness and maintainability.
9. Update implementation status in this document.

Do not implement future phases prematurely.

## 9. Copilot Collaboration Rules

- Read this plan and copilot-instructions.md before working.
- Do not independently redesign the architecture.
- Do not change agreed scoring weights without approval.
- Do not modify unrelated files.
- Do not implement the entire project in one task.
- Do not introduce dependencies without justification.
- Explain significant design decisions.
- Report every file created or modified.
- Run relevant tests and report actual results.
- Never claim a test passed without executing it.

## 10. Current Development Status

**Current phase:** Phase 2 — Domain Models.

**Next task:** Design and implement Candidate.

Candidate represents a platform-specific food listing. It stores and validates listing information but does not calculate checkout costs or perform scoring.

Cost calculations belong to a separate CostCalculator component.

No scoring engine implementation has been completed yet.