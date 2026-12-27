from fastapi.testclient import TestClient
from dealpulse.api.app import create_app


class FakeProfileRepository:
    def __init__(self):
        self.published = None

    def get(self, customer_id):
        return {"customer_id":customer_id,"profile_version":1,"preferred_budget":"300.00"}

    def publish_update(self, customer_id, profile):
        self.published = (customer_id, profile)
        return {"accepted":True,"event_id":"evt-api-1","profile_version":2,"partition":0,"offset":4}


def test_get_customer_profile():
    client = TestClient(create_app(profile_repository=FakeProfileRepository()))
    response = client.get("/api/v1/customers/customer_1/profile")
    assert response.status_code == 200
    assert response.json()["profile_version"] == 1


def test_put_customer_profile_publishes_full_snapshot():
    repository = FakeProfileRepository()
    client = TestClient(create_app(profile_repository=repository))
    response = client.put("/api/v1/customers/customer_1/profile", json={
        "preferred_budget":"300","max_budget":"500",
        "preferred_cuisines":{"indian":1.0},"preferred_platforms":{"platform_a":0.8}
    })
    assert response.status_code == 202
    assert response.json()["profile_version"] == 2
    assert repository.published[0] == "customer_1"
    assert repository.published[1]["preferred_budget"] == "300"


def test_put_customer_profile_rejects_invalid_budget_range():
    client = TestClient(create_app(profile_repository=FakeProfileRepository()))
    response = client.put("/api/v1/customers/customer_1/profile", json={
        "preferred_budget":"500","max_budget":"300"
    })
    assert response.status_code == 422
