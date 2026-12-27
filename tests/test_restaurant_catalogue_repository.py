import json
from dealpulse.catalogue.restaurant_catalogue_repository import RestaurantCatalogueRepository


def restaurant_event():
    return json.dumps({"event_id":"restaurant-1","event_type":"RESTAURANT_STATUS_CHANGED",
        "occurred_at":"2026-12-28T10:00:00Z","entity_id":"restaurant_1",
        "payload":{"restaurant_id":"restaurant_1","platform_id":"platform_a","status":"ACTIVE",
            "display_name":"Pizza House","rating":4.5,"review_count":300}})


def test_parses_restaurant_snapshot():
    parsed = RestaurantCatalogueRepository.parse_event(restaurant_event())
    assert parsed is not None
    assert parsed["display_name"] == "Pizza House"
    assert parsed["rating"] == 4.5


def test_rejects_invalid_restaurant_rating():
    event = json.loads(restaurant_event())
    event["payload"]["rating"] = 7
    assert RestaurantCatalogueRepository.parse_event(json.dumps(event)) is None
