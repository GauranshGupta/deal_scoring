from dealpulse.scoring.personalized_scorer import score_customer_offer


def profile(**overrides):
    value = {
        "customer_id": "customer_1",
        "preferred_budget": "300",
        "max_budget": "500",
        "preferred_cuisines": {"indian": 1.0, "italian": 0.5},
        "preferred_platforms": {"platform_a": 0.8},
        "blocked_restaurants": [],
        "blocked_platforms": [],
        "preferred_eta_minutes": 30,
        "max_eta_minutes": 60,
        "dietary_constraints": [],
    }
    value.update(overrides)
    return value


def offer(**overrides):
    value = {
        "offer_id": "offer_1",
        "restaurant_id": "restaurant_1",
        "platform_id": "platform_a",
        "cuisine": "indian",
        "item_price": "250",
        "is_available": True,
        "estimated_delivery_minutes": 30,
    }
    value.update(overrides)
    return value


def test_weighted_score_reflects_platform_preference_strength():
    result = score_customer_offer(profile(), offer())
    assert result.status == "scored"
    assert result.personalization_score == 97.0
    assert result.data_confidence == 1.0


def test_budget_fit_decreases_between_preferred_and_maximum():
    result = score_customer_offer(profile(), offer(item_price="400"))
    assert result.feature_scores["budget_fit"] == 50.0


def test_price_above_hard_maximum_is_ineligible():
    result = score_customer_offer(profile(), offer(item_price="501"))
    assert result.status == "ineligible"
    assert result.reason_codes == ("MAX_BUDGET_EXCEEDED",)


def test_unavailable_offer_is_ineligible():
    result = score_customer_offer(profile(), offer(is_available=False))
    assert result.reason_codes == ("OFFER_UNAVAILABLE",)


def test_blocked_restaurant_is_ineligible():
    result = score_customer_offer(profile(blocked_restaurants=["restaurant_1"]), offer())
    assert result.reason_codes == ("RESTAURANT_BLOCKED",)


def test_blocked_platform_is_ineligible():
    result = score_customer_offer(profile(blocked_platforms=["platform_a"]), offer())
    assert result.reason_codes == ("PLATFORM_BLOCKED",)


def test_dietary_constraints_are_not_assumed_safe_without_offer_tags():
    result = score_customer_offer(profile(dietary_constraints=["vegetarian"]), offer())
    assert result.status == "insufficient_data"
    assert result.reason_codes == ("DIETARY_COMPATIBILITY_UNKNOWN",)


def test_missing_feature_is_renormalized_and_reduces_confidence():
    result = score_customer_offer(profile(), offer(estimated_delivery_minutes=None))
    assert result.status == "scored"
    assert result.data_confidence == 0.8
    assert "delivery_fit" not in result.feature_scores
    assert result.reason_codes == ("PARTIAL_FEATURE_COVERAGE",)


def test_unknown_cuisine_gets_zero_preference_match():
    result = score_customer_offer(profile(), offer(cuisine="mexican"))
    assert result.feature_scores["cuisine_match"] == 0.0


def test_no_available_features_returns_insufficient_data():
    result = score_customer_offer(
        profile(preferred_budget=None, max_budget=None, preferred_cuisines={},
                preferred_platforms={}, preferred_eta_minutes=None, max_eta_minutes=None),
        offer(item_price=None, cuisine=None, platform_id=None,
              estimated_delivery_minutes=None),
    )
    assert result.status == "insufficient_data"
    assert result.reason_codes == ("NO_SCORABLE_FEATURES",)
