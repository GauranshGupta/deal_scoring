from datetime import datetime, timezone
from decimal import Decimal

from dealpulse.scoring.postgres_score_repository import PostgresScoreRepository


class QueryCursor:
    def __init__(self):
        self.queries = []
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, query, params=None):
        normalized = " ".join(query.split())
        self.queries.append((normalized, params))
        if normalized.startswith("SELECT COUNT(*)"):
            self.result = (1,)
        elif normalized.startswith("SELECT s.customer_id"):
            now = datetime(2026, 12, 28, tzinfo=timezone.utc)
            self.result = (
                "customer_1", "offer_1", "scored", 91.5,
                {"budget_fit": 90.0}, 1.0, [],
                2, 3, "personalized-v0.1", now, now,
                3, "restaurant_1", "product_pizza", "platform_a",
                "Paneer Pizza", "italian", "INR", Decimal("249.00"),
                {"type": "PERCENTAGE", "value": 20}, True, 30,
                None, None, now, "Pizza House", 4.5, 320, "ACTIVE",
            ),

    def fetchone(self):
        return self.result

    def fetchall(self):
        return self.result


class QueryConnection:
    def __init__(self, cursor):
        self._cursor = cursor

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def cursor(self):
        return self._cursor


def test_customer_scores_are_joined_to_available_catalogue_offers(monkeypatch):
    repository = PostgresScoreRepository("postgresql://unused")
    cursor = QueryCursor()
    monkeypatch.setattr(
        repository, "_connect", lambda: QueryConnection(cursor)
    )

    result = repository.list_customer_scores("customer_1")

    assert result["total"] == 1
    assert result["items"][0]["personalization_score"] == 91.5
    assert result["items"][0]["offer"]["item_name"] == "Paneer Pizza"
    assert result["items"][0]["offer"]["item_price"] == Decimal("249.00")
    assert result["items"][0]["offer"]["discount"]["value"] == 20
    assert all("JOIN offers o ON o.offer_id = s.offer_id" in query for query, _ in cursor.queries)
    assert all("o.is_available = TRUE" in query for query, _ in cursor.queries)
    assert all("s.offer_version = o.offer_version" in query for query, _ in cursor.queries)
    assert all("cp.profile_version = s.profile_version" in query for query, _ in cursor.queries)
    assert result["items"][0]["offer"]["restaurant"]["display_name"] == "Pizza House"


def test_customer_score_query_can_include_non_scored_statuses(monkeypatch):
    repository = PostgresScoreRepository("postgresql://unused")
    cursor = QueryCursor()
    monkeypatch.setattr(
        repository, "_connect", lambda: QueryConnection(cursor)
    )

    repository.list_customer_scores("customer_1", include_ineligible=True)

    assert all("s.status = 'scored'" not in query for query, _ in cursor.queries)
