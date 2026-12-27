from datetime import datetime, timezone

from fastapi.testclient import TestClient

from dealpulse.api.app import create_app


class FakeScoreRepository:
    def __init__(self):
        self.calls = []

    def list_customer_scores(
        self, customer_id, *, include_ineligible=False, limit=20, offset=0
    ):
        self.calls.append((customer_id, include_ineligible, limit, offset))
        rows = [
            {
                "customer_id": customer_id,
                "offer_id": "offer_1",
                "status": "scored",
                "personalization_score": 97.0,
                "feature_scores": {"budget_fit": 100.0},
                "data_confidence": 1.0,
                "reason_codes": [],
                "profile_version": 1,
                "offer_version": 2,
                "model_version": "personalized-v0.1",
                "scored_at": datetime(2026, 12, 28, tzinfo=timezone.utc),
                "updated_at": datetime(2026, 12, 28, tzinfo=timezone.utc),
                "offer": {
                    "offer_version": 2,
                    "restaurant_id": "restaurant_1",
                    "canonical_product_id": "product_pizza",
                    "platform_id": "platform_a",
                    "item_name": "Paneer Pizza",
                    "cuisine": "italian",
                    "currency": "INR",
                    "item_price": "249.00",
                    "discount": {"type": "PERCENTAGE", "value": 20},
                    "is_available": True,
                    "estimated_delivery_minutes": 30,
                    "valid_from": None,
                    "valid_until": None,
                    "updated_at": datetime(2026, 12, 28, tzinfo=timezone.utc),
                    "restaurant": {"display_name": "Pizza House", "rating": 4.5, "review_count": 320, "status": "ACTIVE"},
                },
            }
        ]
        if include_ineligible:
            rows.append({
                **rows[0],
                "offer_id": "offer_2",
                "status": "ineligible",
                "personalization_score": None,
                "reason_codes": ["OFFER_UNAVAILABLE"],
            })
        return {
            "items": rows[offset:offset + limit],
            "total": len(rows),
            "limit": limit,
            "offset": offset,
        }


def test_health_endpoint():
    client = TestClient(create_app(FakeScoreRepository()))

    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_customer_deals_returns_scored_offers_by_default():
    repository = FakeScoreRepository()
    client = TestClient(create_app(repository))

    response = client.get("/api/v1/customers/customer_1/deals")

    assert response.status_code == 200
    body = response.json()
    assert body["customer_id"] == "customer_1"
    assert body["total"] == 1
    assert body["items"][0]["offer_id"] == "offer_1"
    assert body["items"][0]["personalization_score"] == 97.0
    assert body["items"][0]["offer"]["catalogue_offer_version"] == 2
    assert body["items"][0]["offer"]["item_name"] == "Paneer Pizza"
    assert body["items"][0]["offer"]["item_price"] == "249.00"
    assert body["items"][0]["offer"]["discount"]["value"] == 20
    assert body["items"][0]["offer"]["restaurant"]["display_name"] == "Pizza House"
    assert repository.calls == [("customer_1", False, 20, 0)]


def test_customer_deals_can_include_ineligible_offers():
    client = TestClient(create_app(FakeScoreRepository()))

    response = client.get(
        "/api/v1/customers/customer_1/deals?include_ineligible=true"
    )

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 2
    assert body["items"][1]["status"] == "ineligible"
    assert body["items"][1]["reason_codes"] == ["OFFER_UNAVAILABLE"]


def test_customer_deals_supports_pagination():
    repository = FakeScoreRepository()
    client = TestClient(create_app(repository))

    response = client.get(
        "/api/v1/customers/customer_1/deals?limit=5&offset=10"
    )

    assert response.status_code == 200
    assert repository.calls == [("customer_1", False, 5, 10)]


def test_customer_deals_rejects_invalid_pagination():
    client = TestClient(create_app(FakeScoreRepository()))

    assert client.get(
        "/api/v1/customers/customer_1/deals?limit=101"
    ).status_code == 422
    assert client.get(
        "/api/v1/customers/customer_1/deals?offset=-1"
    ).status_code == 422


def test_customer_deals_returns_service_unavailable_on_repository_error():
    class BrokenRepository:
        def list_customer_scores(self, *_args, **_kwargs):
            raise RuntimeError("database unavailable")

    client = TestClient(create_app(BrokenRepository()))

    response = client.get("/api/v1/customers/customer_1/deals")

    assert response.status_code == 503
    assert response.json()["detail"] == "Score read model is temporarily unavailable"
