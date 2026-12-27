"""Deterministic v0 personalized scoring for one customer-offer pair.

This module is independent of Kafka, Flink, and PostgreSQL. The initial
weights are provisional product hypotheses.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping, Optional, Tuple

MODEL_VERSION = "personalized-v0.1"
FEATURE_WEIGHTS = {
    "budget_fit": 0.35,
    "cuisine_match": 0.30,
    "platform_match": 0.15,
    "delivery_fit": 0.20,
}


@dataclass(frozen=True)
class ScoringResult:
    customer_id: Optional[str]
    offer_id: Optional[str]
    status: str
    personalization_score: Optional[float]
    feature_scores: Mapping[str, float]
    data_confidence: float
    reason_codes: Tuple[str, ...]
    model_version: str = MODEL_VERSION


def _decimal(value: Any) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return result if result.is_finite() else None


def _bounded(value: float) -> float:
    return round(max(0.0, min(100.0, value)), 4)


def _budget_score(profile: Mapping[str, Any], offer: Mapping[str, Any]) -> Optional[float]:
    price = _decimal(offer.get("item_price"))
    preferred = _decimal(profile.get("preferred_budget"))
    maximum = _decimal(profile.get("max_budget"))
    if price is None or preferred is None or maximum is None or maximum <= 0:
        return None
    if price <= preferred:
        return 100.0
    if price > maximum:
        return 0.0
    if maximum <= preferred:
        return None
    return _bounded(float((maximum - price) / (maximum - preferred) * 100))


def _cuisine_score(profile: Mapping[str, Any], offer: Mapping[str, Any]) -> Optional[float]:
    preferences = profile.get("preferred_cuisines")
    cuisine = offer.get("cuisine")
    if not isinstance(preferences, dict) or not preferences or not isinstance(cuisine, str):
        return None
    weight = _decimal(preferences.get(cuisine))
    if weight is None:
        return 0.0
    return _bounded(float(weight * 100))


def _platform_score(profile: Mapping[str, Any], offer: Mapping[str, Any]) -> Optional[float]:
    preferences = profile.get("preferred_platforms")
    platform = offer.get("platform_id")
    if not isinstance(preferences, dict) or not preferences or not isinstance(platform, str):
        return None
    weight = _decimal(preferences.get(platform))
    if weight is None:
        return 0.0
    return _bounded(float(weight * 100))


def _delivery_score(profile: Mapping[str, Any], offer: Mapping[str, Any]) -> Optional[float]:
    eta = _decimal(offer.get("estimated_delivery_minutes"))
    preferred = _decimal(profile.get("preferred_eta_minutes"))
    maximum = _decimal(profile.get("max_eta_minutes"))
    if eta is None or preferred is None or maximum is None or maximum <= 0:
        return None
    if eta <= preferred:
        return 100.0
    if eta >= maximum:
        return 0.0
    if maximum <= preferred:
        return None
    return _bounded(float((maximum - eta) / (maximum - preferred) * 100))


def score_customer_offer(
    profile: Mapping[str, Any],
    offer: Mapping[str, Any],
) -> ScoringResult:
    """Score one pair; hard constraints are checked before soft preferences."""
    customer_id = profile.get("customer_id")
    offer_id = offer.get("offer_id")

    if offer.get("is_available") is not True:
        return ScoringResult(customer_id, offer_id, "ineligible", None, {}, 0.0,
                             ("OFFER_UNAVAILABLE",))

    blocked_restaurants = profile.get("blocked_restaurants", [])
    blocked_platforms = profile.get("blocked_platforms", [])
    if isinstance(blocked_restaurants, list) and offer.get("restaurant_id") in blocked_restaurants:
        return ScoringResult(customer_id, offer_id, "ineligible", None, {}, 0.0,
                             ("RESTAURANT_BLOCKED",))
    if isinstance(blocked_platforms, list) and offer.get("platform_id") in blocked_platforms:
        return ScoringResult(customer_id, offer_id, "ineligible", None, {}, 0.0,
                             ("PLATFORM_BLOCKED",))

    if profile.get("dietary_constraints"):
        return ScoringResult(customer_id, offer_id, "insufficient_data", None, {}, 0.0,
                             ("DIETARY_COMPATIBILITY_UNKNOWN",))

    price = _decimal(offer.get("item_price"))
    maximum = _decimal(profile.get("max_budget"))
    if price is not None and maximum is not None and price > maximum:
        return ScoringResult(customer_id, offer_id, "ineligible", None, {}, 0.0,
                             ("MAX_BUDGET_EXCEEDED",))

    candidates = {
        "budget_fit": _budget_score(profile, offer),
        "cuisine_match": _cuisine_score(profile, offer),
        "platform_match": _platform_score(profile, offer),
        "delivery_fit": _delivery_score(profile, offer),
    }
    available = {name: value for name, value in candidates.items() if value is not None}
    if not available:
        return ScoringResult(customer_id, offer_id, "insufficient_data", None, {}, 0.0,
                             ("NO_SCORABLE_FEATURES",))

    total_weight = sum(FEATURE_WEIGHTS[name] for name in available)
    score = sum(FEATURE_WEIGHTS[name] * value for name, value in available.items()) / total_weight
    confidence = total_weight / sum(FEATURE_WEIGHTS.values())
    reasons = ("PARTIAL_FEATURE_COVERAGE",) if len(available) != len(FEATURE_WEIGHTS) else ()

    return ScoringResult(
        customer_id, offer_id, "scored", _bounded(score), available,
        round(confidence, 4), reasons
    )
