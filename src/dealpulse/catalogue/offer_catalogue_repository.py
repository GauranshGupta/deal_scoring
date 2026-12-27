"""Idempotent PostgreSQL projection of full offer snapshot events."""

from __future__ import annotations

import json
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Optional


class OfferCatalogueRepository:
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
    def parse_offer_snapshot(raw_event: str) -> Optional[dict[str, Any]]:
        try:
            event = json.loads(raw_event)
        except (TypeError, json.JSONDecodeError):
            return None
        if not isinstance(event, dict):
            return None

        payload = event.get("payload")
        if not isinstance(payload, dict):
            return None

        event_id = event.get("event_id")
        event_type = event.get("event_type")
        occurred_at = event.get("occurred_at")
        if not all(isinstance(value, str) and value.strip() for value in (
            event_id, event_type, occurred_at
        )):
            return None
        if event_type not in {
            "OFFER_CREATED", "OFFER_PRICE_UPDATED",
            "OFFER_DISCOUNT_UPDATED", "OFFER_AVAILABILITY_CHANGED",
        }:
            return None

        offer_id = payload.get("offer_id")
        if not isinstance(offer_id, str) or not offer_id.strip():
            return None
        if event.get("entity_id") != offer_id:
            return None

        version = payload.get("offer_version")
        if isinstance(version, bool) or not isinstance(version, int) or version < 1:
            return None

        required_strings = (
            "restaurant_id", "canonical_product_id", "platform_id",
            "item_name", "cuisine", "currency", "item_price",
        )
        if any(
            not isinstance(payload.get(field), str) or not payload[field].strip()
            for field in required_strings
        ):
            return None
        currency = payload["currency"].strip().upper()
        if len(currency) != 3 or not currency.isalpha():
            return None

        try:
            price = Decimal(payload["item_price"])
        except (InvalidOperation, ValueError):
            return None
        if not price.is_finite() or price < 0:
            return None

        available = payload.get("is_available")
        if not isinstance(available, bool):
            return None

        eta = payload.get("estimated_delivery_minutes")
        if eta is not None and (
            isinstance(eta, bool) or not isinstance(eta, int) or eta < 0
        ):
            return None

        discount = payload.get("discount")
        if discount is not None and not isinstance(discount, dict):
            return None

        def optional_timestamp(field: str):
            value = payload.get(field)
            if value is None:
                return None
            if not isinstance(value, str):
                raise ValueError(field)
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                raise ValueError(field) from None
            if parsed.tzinfo is None:
                raise ValueError(field)
            return parsed

        try:
            valid_from = optional_timestamp("valid_from")
            valid_until = optional_timestamp("valid_until")
            occurred = datetime.fromisoformat(occurred_at.replace("Z", "+00:00"))
        except ValueError:
            return None
        if occurred.tzinfo is None:
            return None
        if valid_from and valid_until and valid_until < valid_from:
            return None

        return {
            "event_id": event_id,
            "occurred_at": occurred,
            "offer_id": offer_id,
            "offer_version": version,
            "restaurant_id": payload["restaurant_id"],
            "canonical_product_id": payload["canonical_product_id"],
            "platform_id": payload["platform_id"],
            "item_name": payload["item_name"],
            "cuisine": payload["cuisine"],
            "currency": currency,
            "item_price": price,
            "discount": discount,
            "is_available": available,
            "estimated_delivery_minutes": eta,
            "valid_from": valid_from,
            "valid_until": valid_until,
        }

    def apply_offer_snapshot(self, raw_event: str) -> dict[str, Any]:
        offer = self.parse_offer_snapshot(raw_event)
        if offer is None:
            return {"applied": False, "reason": "INVALID_OFFER_EVENT"}

        with self._connect() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO processed_offer_events (event_id)
                    VALUES (%s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (offer["event_id"],),
                )
                if cursor.fetchone() is None:
                    return {"applied": False, "reason": "DUPLICATE_EVENT"}

                cursor.execute(
                    """
                    INSERT INTO offers (
                        offer_id, offer_version, restaurant_id, canonical_product_id,
                        platform_id, item_name, cuisine, currency, item_price,
                        discount, is_available, estimated_delivery_minutes,
                        valid_from, valid_until, source_event_id, source_occurred_at
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s::jsonb, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (offer_id) DO UPDATE SET
                        offer_version = EXCLUDED.offer_version,
                        restaurant_id = EXCLUDED.restaurant_id,
                        canonical_product_id = EXCLUDED.canonical_product_id,
                        platform_id = EXCLUDED.platform_id,
                        item_name = EXCLUDED.item_name,
                        cuisine = EXCLUDED.cuisine,
                        currency = EXCLUDED.currency,
                        item_price = EXCLUDED.item_price,
                        discount = EXCLUDED.discount,
                        is_available = EXCLUDED.is_available,
                        estimated_delivery_minutes = EXCLUDED.estimated_delivery_minutes,
                        valid_from = EXCLUDED.valid_from,
                        valid_until = EXCLUDED.valid_until,
                        source_event_id = EXCLUDED.source_event_id,
                        source_occurred_at = EXCLUDED.source_occurred_at,
                        updated_at = NOW()
                    WHERE EXCLUDED.offer_version > offers.offer_version
                    RETURNING offer_id
                    """,
                    (
                        offer["offer_id"], offer["offer_version"],
                        offer["restaurant_id"], offer["canonical_product_id"],
                        offer["platform_id"], offer["item_name"], offer["cuisine"],
                        offer["currency"], offer["item_price"],
                        json.dumps(offer["discount"]),
                        offer["is_available"], offer["estimated_delivery_minutes"],
                        offer["valid_from"], offer["valid_until"],
                        offer["event_id"], offer["occurred_at"],
                    ),
                )
                applied = cursor.fetchone() is not None

        return {
            "applied": applied,
            "reason": "OFFER_UPSERTED" if applied else "STALE_OR_EQUAL_VERSION",
            "offer_id": offer["offer_id"],
            "offer_version": offer["offer_version"],
        }
