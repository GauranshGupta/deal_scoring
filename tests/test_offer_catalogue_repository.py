import json
from decimal import Decimal

from dealpulse.catalogue.offer_catalogue_repository import OfferCatalogueRepository


def offer_event(event_id="evt-1", version=1, price="249.00", available=True):
    return json.dumps({
        "event_id": event_id,
        "event_type": "OFFER_CREATED" if version == 1 else "OFFER_PRICE_UPDATED",
        "schema_version": "1.0",
        "occurred_at": "2026-12-28T10:00:00Z",
        "entity_id": "offer_1",
        "payload": {
            "offer_id": "offer_1",
            "offer_version": version,
            "restaurant_id": "restaurant_1",
            "canonical_product_id": "product_pizza",
            "platform_id": "platform_a",
            "item_name": "Paneer Pizza",
            "cuisine": "italian",
            "currency": "INR",
            "item_price": price,
            "discount": {"type": "PERCENTAGE", "value": 20},
            "is_available": available,
            "estimated_delivery_minutes": 30,
        },
    })


class FakeDatabase:
    def __init__(self):
        self.processed = set()
        self.offers = {}


class FakeCursor:
    def __init__(self, database):
        self.database = database
        self.one = None

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, query, params=None):
        normalized = " ".join(query.split())
        self.one = None

        if normalized.startswith("INSERT INTO processed_offer_events"):
            event_id = params[0]
            if event_id not in self.database.processed:
                self.database.processed.add(event_id)
                self.one = (event_id,)
            return

        if normalized.startswith("INSERT INTO offers"):
            offer_id, version = params[0], params[1]
            current = self.database.offers.get(offer_id)
            if current is None or version > current["version"]:
                self.database.offers[offer_id] = {
                    "version": version,
                    "price": params[8],
                    "available": params[10],
                }
                self.one = (offer_id,)

    def fetchone(self):
        value, self.one = self.one, None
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
    repository = OfferCatalogueRepository("postgresql://unused")
    monkeypatch.setattr(repository, "_connect", lambda: FakeConnection(database))
    return repository, database


def test_parses_full_offer_snapshot():
    parsed = OfferCatalogueRepository.parse_offer_snapshot(offer_event())

    assert parsed is not None
    assert parsed["offer_id"] == "offer_1"
    assert parsed["item_price"] == 249
    assert parsed["currency"] == "INR"
    assert parsed["discount"]["value"] == 20


def test_rejects_invalid_price_and_version():
    event = json.loads(offer_event())
    event["payload"]["item_price"] = "not-a-price"
    assert OfferCatalogueRepository.parse_offer_snapshot(json.dumps(event)) is None

    event = json.loads(offer_event())
    event["payload"]["offer_version"] = True
    assert OfferCatalogueRepository.parse_offer_snapshot(json.dumps(event)) is None


def test_rejects_entity_mismatch():
    event = json.loads(offer_event())
    event["entity_id"] = "offer_other"

    assert OfferCatalogueRepository.parse_offer_snapshot(json.dumps(event)) is None


def test_first_offer_snapshot_is_persisted(monkeypatch):
    repository, database = make_repository(monkeypatch)

    result = repository.apply_offer_snapshot(offer_event())

    assert result["applied"]
    assert result["reason"] == "OFFER_UPSERTED"
    assert database.offers["offer_1"]["version"] == 1
    assert database.offers["offer_1"]["price"] == Decimal("249.00")


def test_duplicate_event_is_idempotent(monkeypatch):
    repository, database = make_repository(monkeypatch)
    raw = offer_event()

    assert repository.apply_offer_snapshot(raw)["applied"]
    duplicate = repository.apply_offer_snapshot(raw)

    assert duplicate["reason"] == "DUPLICATE_EVENT"
    assert len(database.offers) == 1


def test_only_higher_offer_version_replaces_catalogue(monkeypatch):
    repository, database = make_repository(monkeypatch)

    repository.apply_offer_snapshot(offer_event(event_id="evt-1", version=1))
    stale = repository.apply_offer_snapshot(
        offer_event(event_id="evt-2", version=1, price="199.00")
    )
    newer = repository.apply_offer_snapshot(
        offer_event(event_id="evt-3", version=2, price="229.00")
    )

    assert not stale["applied"]
    assert stale["reason"] == "STALE_OR_EQUAL_VERSION"
    assert newer["applied"]
    assert database.offers["offer_1"]["version"] == 2
    assert database.offers["offer_1"]["price"] == Decimal("229.00")


def test_availability_update_is_projected(monkeypatch):
    repository, database = make_repository(monkeypatch)

    repository.apply_offer_snapshot(offer_event())
    result = repository.apply_offer_snapshot(
        offer_event(event_id="evt-2", version=2, available=False)
    )

    assert result["applied"]
    assert database.offers["offer_1"]["available"] is False
