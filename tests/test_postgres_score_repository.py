import json

from dealpulse.scoring.postgres_score_repository import PostgresScoreRepository


def score_event(
    request_id="request-1",
    profile_version=1,
    offer_version=1,
    score=82.5,
):
    return json.dumps({
        "request_id": request_id,
        "customer_id": "customer_1",
        "offer_id": "offer_1",
        "profile_version": profile_version,
        "offer_version": offer_version,
        "model_version": "personalized-v0.1",
        "result": {
            "customer_id": "customer_1",
            "offer_id": "offer_1",
            "status": "scored",
            "personalization_score": score,
            "feature_scores": {"budget_fit": 90.0},
            "data_confidence": 0.8,
            "reason_codes": [],
            "model_version": "personalized-v0.1",
        },
    })


class FakeDatabase:
    def __init__(self):
        self.processed = set()
        self.scores = {}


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

        if normalized.startswith("INSERT INTO processed_score_requests"):
            request_id = params[0]
            if request_id not in self.database.processed:
                self.database.processed.add(request_id)
                self.one = (request_id,)
            return

        if normalized.startswith("INSERT INTO personalized_scores"):
            (
                customer_id, offer_id, profile_version, offer_version,
                model_version, status, score, feature_scores,
                confidence, reason_codes, request_id,
            ) = params
            key = (customer_id, offer_id)
            current = self.database.scores.get(key)
            is_newer = current is None or (
                profile_version >= current["profile_version"]
                and offer_version >= current["offer_version"]
                and (
                    profile_version > current["profile_version"]
                    or offer_version > current["offer_version"]
                )
            )
            if is_newer:
                self.database.scores[key] = {
                    "profile_version": profile_version,
                    "offer_version": offer_version,
                    "score": score,
                    "request_id": request_id,
                }
                self.one = (customer_id,)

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
    repository = PostgresScoreRepository("postgresql://unused")
    monkeypatch.setattr(repository, "_connect", lambda: FakeConnection(database))
    return repository, database


def test_persists_first_score_for_pair(monkeypatch):
    repository, database = make_repository(monkeypatch)

    result = repository.apply_score_event(score_event())

    assert result["applied"]
    assert result["reason"] == "SCORE_UPSERTED"
    assert database.scores[("customer_1", "offer_1")]["score"] == 82.5


def test_duplicate_request_is_idempotent(monkeypatch):
    repository, database = make_repository(monkeypatch)
    raw = score_event()

    assert repository.apply_score_event(raw)["applied"]
    duplicate = repository.apply_score_event(raw)

    assert duplicate["reason"] == "DUPLICATE_REQUEST"
    assert len(database.scores) == 1


def test_newer_profile_and_offer_versions_replace_existing_score(monkeypatch):
    repository, database = make_repository(monkeypatch)

    repository.apply_score_event(score_event(request_id="r1", score=70))
    result = repository.apply_score_event(
        score_event(request_id="r2", profile_version=2, offer_version=1, score=88)
    )

    assert result["applied"]
    assert database.scores[("customer_1", "offer_1")]["score"] == 88


def test_stale_or_incomparable_versions_cannot_replace_score(monkeypatch):
    repository, database = make_repository(monkeypatch)

    repository.apply_score_event(
        score_event(request_id="r1", profile_version=2, offer_version=3, score=91)
    )
    stale = repository.apply_score_event(
        score_event(request_id="r2", profile_version=3, offer_version=2, score=40)
    )

    assert not stale["applied"]
    assert stale["reason"] == "STALE_OR_EQUAL_VERSION"
    assert database.scores[("customer_1", "offer_1")]["score"] == 91


def test_rejects_invalid_score_envelope(monkeypatch):
    repository, database = make_repository(monkeypatch)
    event = json.loads(score_event())
    event["result"]["personalization_score"] = 120

    result = repository.apply_score_event(json.dumps(event))

    assert result["reason"] == "INVALID_SCORE_EVENT"
    assert database.processed == set()
    assert database.scores == {}
