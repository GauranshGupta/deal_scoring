"""Idempotent projection of restaurant snapshots into PostgreSQL."""
from __future__ import annotations
import json
from datetime import datetime
from typing import Any


class RestaurantCatalogueRepository:
    def __init__(self, dsn: str | None = None) -> None:
        import os
        self._dsn = dsn or os.environ.get("DATABASE_URL", "postgresql://dealpulse:dealpulse_local_dev@localhost:5432/dealpulse")

    def _connect(self):
        import psycopg
        return psycopg.connect(self._dsn)

    @staticmethod
    def parse_event(raw: str) -> dict[str, Any] | None:
        try:
            event = json.loads(raw)
            payload = event["payload"]
            event_id, event_type = event["event_id"], event["event_type"]
            occurred = datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00"))
            restaurant_id, platform_id = payload["restaurant_id"], payload["platform_id"]
            status = payload["status"]
        except (TypeError, ValueError, KeyError, json.JSONDecodeError):
            return None
        if event_type not in {"RESTAURANT_STATUS_CHANGED", "RESTAURANT_METADATA_UPDATED"}:
            return None
        if not all(isinstance(x, str) and x.strip() for x in (event_id, restaurant_id, platform_id, status)):
            return None
        if occurred.tzinfo is None:
            return None
        name = payload.get("display_name")
        rating = payload.get("rating")
        count = payload.get("review_count")
        if name is not None and (not isinstance(name, str) or not name.strip()):
            return None
        if rating is not None and (isinstance(rating, bool) or not isinstance(rating, (int, float)) or not 0 <= rating <= 5):
            return None
        if count is not None and (isinstance(count, bool) or not isinstance(count, int) or count < 0):
            return None
        return {"event_id": event_id, "occurred_at": occurred, "restaurant_id": restaurant_id,
                "platform_id": platform_id, "status": status, "display_name": name,
                "rating": rating, "review_count": count}

    def apply_event(self, raw: str) -> dict[str, Any]:
        item = self.parse_event(raw)
        if item is None:
            return {"applied": False, "reason": "INVALID_RESTAURANT_EVENT"}
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO processed_restaurant_events(event_id) VALUES (%s)
                    ON CONFLICT DO NOTHING RETURNING event_id""", (item["event_id"],))
                if cur.fetchone() is None:
                    return {"applied": False, "reason": "DUPLICATE_EVENT"}
                cur.execute("""INSERT INTO restaurants(
                    restaurant_id, platform_id, status, display_name, rating, review_count,
                    source_event_id, source_occurred_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (restaurant_id, platform_id) DO UPDATE SET
                    status=EXCLUDED.status, display_name=COALESCE(EXCLUDED.display_name, restaurants.display_name),
                    rating=COALESCE(EXCLUDED.rating, restaurants.rating),
                    review_count=COALESCE(EXCLUDED.review_count, restaurants.review_count),
                    source_event_id=EXCLUDED.source_event_id,
                    source_occurred_at=EXCLUDED.source_occurred_at, updated_at=NOW()
                    WHERE EXCLUDED.source_occurred_at > restaurants.source_occurred_at
                    RETURNING restaurant_id""",
                    (item["restaurant_id"], item["platform_id"], item["status"], item["display_name"],
                     item["rating"], item["review_count"], item["event_id"], item["occurred_at"]))
                applied = cur.fetchone() is not None
        return {"applied": applied, "reason": "RESTAURANT_UPSERTED" if applied else "STALE_EVENT",
                "restaurant_id": item["restaurant_id"]}
