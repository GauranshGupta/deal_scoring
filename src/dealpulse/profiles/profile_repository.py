"""PostgreSQL projection for the latest full customer profile snapshot."""
from __future__ import annotations
import json
from datetime import datetime
from decimal import Decimal
from typing import Any


class CustomerProfileRepository:
    def __init__(self, dsn: str | None = None) -> None:
        import os
        self._dsn = dsn or os.environ.get("DATABASE_URL", "postgresql://dealpulse:dealpulse_local_dev@localhost:5432/dealpulse")

    def _connect(self):
        import psycopg
        return psycopg.connect(self._dsn)

    def get(self, customer_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("""SELECT customer_id, profile_version, preferred_budget, max_budget,
                    preferred_cuisines, preferred_platforms, blocked_restaurants, blocked_platforms,
                    minimum_rating, preferred_eta_minutes, max_eta_minutes, dietary_constraints,
                    updated_at FROM customer_profiles WHERE customer_id=%s""", (customer_id,))
                row = cur.fetchone()
        if row is None:
            return None
        keys = ("customer_id", "profile_version", "preferred_budget", "max_budget",
            "preferred_cuisines", "preferred_platforms", "blocked_restaurants", "blocked_platforms",
            "minimum_rating", "preferred_eta_minutes", "max_eta_minutes", "dietary_constraints", "updated_at")
        result = dict(zip(keys, row))
        result["preferred_budget"] = str(result["preferred_budget"])
        result["max_budget"] = str(result["max_budget"])
        return result

    @staticmethod
    def parse_snapshot(raw: str) -> dict[str, Any] | None:
        try:
            event = json.loads(raw)
            p = event["payload"]
            occurred = datetime.fromisoformat(event["occurred_at"].replace("Z", "+00:00"))
            customer_id, event_id = p["customer_id"], event["event_id"]
            version = p["profile_version"]
            preferred = Decimal(str(p["preferred_budget"]))
            maximum = Decimal(str(p["max_budget"]))
        except (TypeError, ValueError, KeyError, ArithmeticError, json.JSONDecodeError):
            return None
        if event.get("event_type") not in {"CUSTOMER_PROFILE_CREATED", "CUSTOMER_PREFERENCES_UPDATED"}:
            return None
        if not isinstance(customer_id, str) or not customer_id.strip() or event.get("entity_id") != customer_id:
            return None
        if not isinstance(event_id, str) or not event_id.strip() or isinstance(version, bool) or not isinstance(version, int) or version < 1:
            return None
        if not preferred.is_finite() or not maximum.is_finite() or preferred < 0 or maximum < preferred or occurred.tzinfo is None:
            return None
        cuisines, platforms = p.get("preferred_cuisines", {}), p.get("preferred_platforms", {})
        blocked_r, blocked_p, dietary = p.get("blocked_restaurants", []), p.get("blocked_platforms", []), p.get("dietary_constraints", [])
        if not isinstance(cuisines, dict) or not isinstance(platforms, dict) or not all(isinstance(x, list) for x in (blocked_r, blocked_p, dietary)):
            return None
        if any(not isinstance(k, str) or isinstance(v, bool) or not isinstance(v, (int,float)) or not 0 <= v <= 1 for d in (cuisines, platforms) for k,v in d.items()):
            return None
        if any(not isinstance(x, str) for values in (blocked_r, blocked_p, dietary) for x in values):
            return None
        rating, preferred_eta, max_eta = p.get("minimum_rating"), p.get("preferred_eta_minutes"), p.get("max_eta_minutes")
        if rating is not None and (isinstance(rating, bool) or not isinstance(rating, (int,float)) or not 0 <= rating <= 5):
            return None
        if any(x is not None and (isinstance(x, bool) or not isinstance(x, int) or x < 0) for x in (preferred_eta, max_eta)):
            return None
        if preferred_eta is not None and max_eta is not None and max_eta < preferred_eta:
            return None
        return {"event_id":event_id, "occurred_at":occurred, "customer_id":customer_id, "profile_version":version,
            "preferred_budget":preferred, "max_budget":maximum, "preferred_cuisines":cuisines,
            "preferred_platforms":platforms, "blocked_restaurants":blocked_r, "blocked_platforms":blocked_p,
            "minimum_rating":rating, "preferred_eta_minutes":preferred_eta, "max_eta_minutes":max_eta,
            "dietary_constraints":dietary}

    def apply_snapshot(self, raw: str) -> dict[str, Any]:
        p = self.parse_snapshot(raw)
        if p is None:
            return {"applied":False,"reason":"INVALID_PROFILE_EVENT"}
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute("""INSERT INTO processed_customer_profile_events(event_id) VALUES (%s)
                    ON CONFLICT DO NOTHING RETURNING event_id""", (p["event_id"],))
                if cur.fetchone() is None:
                    return {"applied":False,"reason":"DUPLICATE_EVENT"}
                cur.execute("""INSERT INTO customer_profiles(customer_id,profile_version,preferred_budget,max_budget,
                    preferred_cuisines,preferred_platforms,blocked_restaurants,blocked_platforms,minimum_rating,
                    preferred_eta_minutes,max_eta_minutes,dietary_constraints,source_event_id,source_occurred_at)
                    VALUES (%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb,%s::jsonb,%s,%s,%s,%s::jsonb,%s,%s)
                    ON CONFLICT(customer_id) DO UPDATE SET profile_version=EXCLUDED.profile_version,
                    preferred_budget=EXCLUDED.preferred_budget,max_budget=EXCLUDED.max_budget,
                    preferred_cuisines=EXCLUDED.preferred_cuisines,preferred_platforms=EXCLUDED.preferred_platforms,
                    blocked_restaurants=EXCLUDED.blocked_restaurants,blocked_platforms=EXCLUDED.blocked_platforms,
                    minimum_rating=EXCLUDED.minimum_rating,preferred_eta_minutes=EXCLUDED.preferred_eta_minutes,
                    max_eta_minutes=EXCLUDED.max_eta_minutes,dietary_constraints=EXCLUDED.dietary_constraints,
                    source_event_id=EXCLUDED.source_event_id,source_occurred_at=EXCLUDED.source_occurred_at,updated_at=NOW()
                    WHERE EXCLUDED.profile_version > customer_profiles.profile_version RETURNING customer_id""",
                    (p["customer_id"],p["profile_version"],p["preferred_budget"],p["max_budget"],
                     json.dumps(p["preferred_cuisines"]),json.dumps(p["preferred_platforms"]),
                     json.dumps(p["blocked_restaurants"]),json.dumps(p["blocked_platforms"]),p["minimum_rating"],
                     p["preferred_eta_minutes"],p["max_eta_minutes"],json.dumps(p["dietary_constraints"]),
                     p["event_id"],p["occurred_at"]))
                applied = cur.fetchone() is not None
        return {"applied":applied,"reason":"PROFILE_UPSERTED" if applied else "STALE_VERSION"}

    def publish_update(self, customer_id: str, profile: dict[str, Any]) -> dict[str, Any]:
        """Publish a complete next-version profile snapshot; projection remains asynchronous."""
        current = self.get(customer_id)
        version = (current["profile_version"] if current else 0) + 1
        from datetime import datetime, timezone
        import uuid
        event_id = f"profile_api_{uuid.uuid4().hex}"
        now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        payload = {"customer_id":customer_id,"profile_version":version,**profile}
        event = {"event_id":event_id,"event_type":"CUSTOMER_PREFERENCES_UPDATED","schema_version":"1.0",
            "occurred_at":now,"produced_at":now,"source":"dealpulse-api","entity_id":customer_id,"payload":payload}
        from kafka import KafkaProducer
        import os
        producer = KafkaProducer(bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS","localhost:9092").split(","),
            value_serializer=lambda value: json.dumps(value,separators=(",",":")).encode("utf-8"),
            key_serializer=lambda value: value.encode("utf-8"))
        try:
            metadata = producer.send("customer-profile-events", key=customer_id, value=event).get(timeout=10)
            return {"accepted":True,"event_id":event_id,"profile_version":version,"partition":metadata.partition,"offset":metadata.offset}
        finally:
            producer.close()
