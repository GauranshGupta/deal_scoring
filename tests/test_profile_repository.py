import json
from dealpulse.profiles.profile_repository import CustomerProfileRepository


def event(version=1):
    return json.dumps({
        "event_id": f"profile-{version}", "event_type": "CUSTOMER_PROFILE_CREATED",
        "occurred_at": "2026-12-28T10:00:00Z", "entity_id": "customer_1",
        "payload": {"customer_id":"customer_1","profile_version":version,
            "preferred_budget":"300","max_budget":"500",
            "preferred_cuisines":{"indian":1.0},"preferred_platforms":{"platform_a":0.8},
            "blocked_restaurants":[],"blocked_platforms":[],"minimum_rating":3.0,
            "preferred_eta_minutes":30,"max_eta_minutes":60,"dietary_constraints":[]}
    })


def test_parse_valid_full_profile_snapshot():
    parsed = CustomerProfileRepository.parse_snapshot(event())
    assert parsed is not None
    assert parsed["profile_version"] == 1
    assert str(parsed["preferred_budget"]) == "300"


def test_rejects_invalid_budget_and_preference_strength():
    raw = json.loads(event())
    raw["payload"]["max_budget"] = "200"
    assert CustomerProfileRepository.parse_snapshot(json.dumps(raw)) is None
    raw = json.loads(event())
    raw["payload"]["preferred_cuisines"]["indian"] = 1.5
    assert CustomerProfileRepository.parse_snapshot(json.dumps(raw)) is None


def test_rejects_customer_entity_mismatch():
    raw = json.loads(event())
    raw["entity_id"] = "customer_other"
    assert CustomerProfileRepository.parse_snapshot(json.dumps(raw)) is None
