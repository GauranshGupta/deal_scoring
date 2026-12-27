"""PostgreSQL read model for the latest personalized score per customer-offer pair."""

from __future__ import annotations

import json
from typing import Any, Optional


class PostgresScoreRepository:
    """Idempotently persist score events and retain the newest snapshot per pair."""

    def __init__(self, dsn: Optional[str] = None) -> None:
        import os

        self._dsn = dsn or os.environ.get(
            "DATABASE_URL",
            "postgresql://dealpulse:dealpulse_local_dev@localhost:5432/dealpulse",
        )

    def _connect(self):
        import psycopg

        return psycopg.connect(self._dsn)

    @staticmethod
    def _parse_score_event(raw_event: str) -> Optional[dict[str, Any]]:
        try:
            event = json.loads(raw_event)
        except (TypeError, json.JSONDecodeError):
            return None
        if not isinstance(event, dict):
            return None

        request_id = event.get("request_id")
        customer_id = event.get("customer_id")
        offer_id = event.get("offer_id")
        profile_version = event.get("profile_version")
        offer_version = event.get("offer_version")
        model_version = event.get("model_version")
        result = event.get("result")

        if not all(isinstance(value, str) and value.strip() for value in (
            request_id, customer_id, offer_id, model_version
        )):
            return None
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 1
               for value in (profile_version, offer_version)):
            return None
        if not isinstance(result, dict):
            return None
        if result.get("customer_id") != customer_id or result.get("offer_id") != offer_id:
            return None
        if result.get("model_version") != model_version:
            return None
        if result.get("status") not in {"scored", "ineligible", "insufficient_data"}:
            return None

        score = result.get("personalization_score")
        if score is not None and (
            isinstance(score, bool) or not isinstance(score, (int, float)) or not 0 <= score <= 100
        ):
            return None
        confidence = result.get("data_confidence")
        if isinstance(confidence, bool) or not isinstance(confidence, (int, float)):
            return None
        if not 0 <= confidence <= 1:
            return None
        feature_scores = result.get("feature_scores", {})
        reason_codes = result.get("reason_codes", [])
        if not isinstance(feature_scores, dict) or not isinstance(reason_codes, (list, tuple)):
            return None
        if any(
            isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 100
            for value in feature_scores.values()
        ):
            return None
        if any(not isinstance(reason, str) for reason in reason_codes):
            return None

        return {
            "request_id": request_id,
            "customer_id": customer_id,
            "offer_id": offer_id,
            "profile_version": profile_version,
            "offer_version": offer_version,
            "model_version": model_version,
            "status": result["status"],
            "personalization_score": score,
            "feature_scores": feature_scores,
            "data_confidence": confidence,
            "reason_codes": list(reason_codes),
        }

    def apply_score_event(self, raw_event: str) -> dict[str, Any]:
        """Persist one score; DB commit happens before the Kafka offset is committed."""
        event = self._parse_score_event(raw_event)
        if event is None:
            return {"applied": False, "reason": "INVALID_SCORE_EVENT"}

        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO processed_score_requests (request_id)
                    VALUES (%s)
                    ON CONFLICT (request_id) DO NOTHING
                    RETURNING request_id
                    """,
                    (event["request_id"],),
                )
                if cursor.fetchone() is None:
                    return {"applied": False, "reason": "DUPLICATE_REQUEST"}

                cursor.execute(
                    """
                    INSERT INTO personalized_scores (
                        customer_id, offer_id, profile_version, offer_version,
                        model_version, status, personalization_score, feature_scores,
                        data_confidence, reason_codes, last_request_id, scored_at
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s::jsonb,
                        %s, %s::jsonb, %s, NOW()
                    )
                    ON CONFLICT (customer_id, offer_id)
                    DO UPDATE SET
                        profile_version = EXCLUDED.profile_version,
                        offer_version = EXCLUDED.offer_version,
                        model_version = EXCLUDED.model_version,
                        status = EXCLUDED.status,
                        personalization_score = EXCLUDED.personalization_score,
                        feature_scores = EXCLUDED.feature_scores,
                        data_confidence = EXCLUDED.data_confidence,
                        reason_codes = EXCLUDED.reason_codes,
                        last_request_id = EXCLUDED.last_request_id,
                        scored_at = EXCLUDED.scored_at,
                        updated_at = NOW()
                    WHERE
                        EXCLUDED.profile_version >= personalized_scores.profile_version
                        AND EXCLUDED.offer_version >= personalized_scores.offer_version
                        AND (
                            EXCLUDED.profile_version > personalized_scores.profile_version
                            OR EXCLUDED.offer_version > personalized_scores.offer_version
                        )
                    RETURNING customer_id
                    """,
                    (
                        event["customer_id"], event["offer_id"],
                        event["profile_version"], event["offer_version"],
                        event["model_version"], event["status"],
                        event["personalization_score"],
                        json.dumps(event["feature_scores"]),
                        event["data_confidence"], json.dumps(event["reason_codes"]),
                        event["request_id"],
                    ),
                )
                applied = cursor.fetchone() is not None

        return {
            "applied": applied,
            "reason": "SCORE_UPSERTED" if applied else "STALE_OR_EQUAL_VERSION",
            "customer_id": event["customer_id"],
            "offer_id": event["offer_id"],
        }
