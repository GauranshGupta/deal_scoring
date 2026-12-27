import json

from dealpulse.relationships.postgres_relationship_repository import (
    PostgresRelationshipRepository,
)


class FakeDatabase:
    def __init__(self):
        self.processed = set()
        self.versions = {}
        self.relationships = {
            "customer_1": ("offer_1", "offer_2"),
            "customer_2": ("offer_1",),
            "customer_3": ("offer_3",),
        }
        self.outbox = {}


class FakeCursor:
    def __init__(self, database):
        self.database = database
        self.one = None
        self.many = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, query, params=None):
        normalized = " ".join(query.split())
        self.one = None
        self.many = []

        if normalized.startswith("INSERT INTO processed_relationship_trigger_events"):
            event_id, _entity_type = params
            if event_id not in self.database.processed:
                self.database.processed.add(event_id)
                self.one = (event_id,)
        elif normalized.startswith("INSERT INTO relationship_entity_versions"):
            entity_type, entity_id, _version = params
            self.database.versions.setdefault((entity_type, entity_id), 0)
        elif normalized.startswith("SELECT version FROM relationship_entity_versions"):
            self.one = (self.database.versions[params],)
        elif normalized.startswith("UPDATE relationship_entity_versions"):
            version, entity_type, entity_id = params
            self.database.versions[(entity_type, entity_id)] = version
        elif normalized.startswith("SELECT offer_id FROM customer_offer_relationships"):
            customer_id = params[0]
            self.many = [(offer_id,) for offer_id in self.database.relationships.get(customer_id, ())]
        elif normalized.startswith("SELECT customer_id FROM customer_offer_relationships"):
            offer_id = params[0]
            self.many = [
                (customer_id,)
                for customer_id, offers in self.database.relationships.items()
                if offer_id in offers
            ]
        elif normalized.startswith("INSERT INTO recompute_outbox"):
            request_id, customer_id, offer_id, event_id, event_type = params
            self.database.outbox.setdefault(
                request_id,
                {
                    "customer_id": customer_id,
                    "offer_id": offer_id,
                    "trigger_event_id": event_id,
                    "trigger_event_type": event_type,
                },
            )

    def fetchone(self):
        value, self.one = self.one, None
        return value

    def fetchall(self):
        value, self.many = self.many, []
        return value


class FakeConnection:
    def __init__(self, database):
        self.database = database

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def cursor(self):
        return FakeCursor(self.database)


def make_repository(monkeypatch):
    database = FakeDatabase()
    repository = PostgresRelationshipRepository("postgresql://unused")
    monkeypatch.setattr(repository, "_connect", lambda: FakeConnection(database))
    return repository, database


def profile_event(event_id="profile_evt_2", customer_id="customer_1", version=2):
    return json.dumps({
        "event_id": event_id,
        "event_type": "CUSTOMER_PREFERENCES_UPDATED",
        "schema_version": "1.0",
        "occurred_at": "2026-12-28T00:00:00Z",
        "produced_at": "2026-12-28T00:00:00Z",
        "source": "test",
        "entity_id": customer_id,
        "payload": {"customer_id": customer_id, "profile_version": version},
    })


def offer_event(event_id="offer_evt_2", offer_id="offer_1", version=2):
    return json.dumps({
        "event_id": event_id,
        "event_type": "OFFER_PRICE_UPDATED",
        "schema_version": "1.0",
        "occurred_at": "2026-12-28T00:00:00Z",
        "produced_at": "2026-12-28T00:00:00Z",
        "source": "test",
        "entity_id": offer_id,
        "payload": {
            "offer_id": offer_id,
            "offer_version": version,
            "restaurant_id": "restaurant_1",
            "canonical_product_id": "product_1",
            "platform_id": "platform_a",
            "item_name": "Test meal",
            "cuisine": "indian",
            "currency": "INR",
            "item_price": "199.00",
            "is_available": True,
        },
    })


def test_profile_update_enqueues_only_that_customers_existing_pairs(monkeypatch):
    repository, database = make_repository(monkeypatch)

    result = repository.apply_customer_profile_event(profile_event())

    assert result.applied
    assert result.affected_pairs == (
        ("customer_1", "offer_1"),
        ("customer_1", "offer_2"),
    )
    assert len(database.outbox) == 2
    assert {row["customer_id"] for row in database.outbox.values()} == {"customer_1"}


def test_offer_update_enqueues_only_customers_related_to_that_offer(monkeypatch):
    repository, database = make_repository(monkeypatch)

    result = repository.apply_offer_event(offer_event())

    assert result.applied
    assert result.affected_pairs == (
        ("customer_1", "offer_1"),
        ("customer_2", "offer_1"),
    )
    assert len(database.outbox) == 2
    assert {row["offer_id"] for row in database.outbox.values()} == {"offer_1"}


def test_duplicate_trigger_event_does_not_enqueue_again(monkeypatch):
    repository, database = make_repository(monkeypatch)
    raw = profile_event()

    assert repository.apply_customer_profile_event(raw).applied
    duplicate = repository.apply_customer_profile_event(raw)

    assert not duplicate.applied
    assert duplicate.reason == "DUPLICATE_EVENT"
    assert len(database.outbox) == 2


def test_older_entity_version_does_not_enqueue(monkeypatch):
    repository, database = make_repository(monkeypatch)

    assert repository.apply_customer_profile_event(profile_event(version=3)).applied
    stale = repository.apply_customer_profile_event(
        profile_event(event_id="profile_evt_2_old", version=2)
    )

    assert not stale.applied
    assert stale.reason == "STALE_VERSION"
    assert database.versions[("customer", "customer_1")] == 3
    assert len(database.outbox) == 2


def test_invalid_offer_snapshot_is_rejected(monkeypatch):
    repository, database = make_repository(monkeypatch)
    event = json.loads(offer_event())
    del event["payload"]["item_price"]

    result = repository.apply_offer_event(json.dumps(event))

    assert not result.applied
    assert result.reason == "INVALID_OR_UNSUPPORTED_OFFER_EVENT"
    assert database.outbox == {}
