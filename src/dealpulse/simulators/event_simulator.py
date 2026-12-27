"""Generate realistic, schema-aligned DealPulse events without Kafka dependencies.

The simulator emits dictionaries matching docs/design/event-contracts.md.
Kafka producers will be a separate adapter in a later task.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Dict, Iterator, List, Optional


@dataclass(frozen=True)
class SimulatorConfig:
    """Controls the size and reproducibility of one synthetic event run."""

    customer_count: int = 20
    restaurant_count: int = 8
    offers_per_restaurant: int = 5
    random_event_count: int = 200
    seed: int = 42
    start_time: datetime = datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc)

    def __post_init__(self) -> None:
        for name in (
            "customer_count",
            "restaurant_count",
            "offers_per_restaurant",
            "random_event_count",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{name} must be an integer")
            if value < 0:
                raise ValueError(f"{name} cannot be negative")

        if self.customer_count == 0:
            raise ValueError("customer_count must be greater than zero")
        if self.restaurant_count == 0:
            raise ValueError("restaurant_count must be greater than zero")
        if self.offers_per_restaurant == 0:
            raise ValueError("offers_per_restaurant must be greater than zero")
        if not isinstance(self.seed, int) or isinstance(self.seed, bool):
            raise TypeError("seed must be an integer")
        if not isinstance(self.start_time, datetime):
            raise TypeError("start_time must be a datetime")
        if self.start_time.tzinfo is None or self.start_time.utcoffset() is None:
            raise ValueError("start_time must be timezone-aware")


class EventSimulator:
    """Generate customer, profile, restaurant, offer and order events.

    The simulator is deterministic for a fixed config and seed. It keeps small
    in-memory reference collections so generated events refer to known entities.
    It does not connect to Kafka and does not implement scoring.
    """

    CUISINES = ("indian", "italian", "chinese", "mexican", "american")
    PLATFORMS = ("platform_a", "platform_b")
    DISHES = {
        "indian": ("Paneer Biryani", "Masala Dosa", "Chole Bhature"),
        "italian": ("Margherita Pizza", "Pasta Alfredo", "Veg Lasagna"),
        "chinese": ("Hakka Noodles", "Veg Manchurian", "Fried Rice"),
        "mexican": ("Veg Burrito", "Tacos", "Quesadilla"),
        "american": ("Veg Burger", "Loaded Fries", "Grilled Sandwich"),
    }

    def __init__(self, config: Optional[SimulatorConfig] = None) -> None:
        self.config = config or SimulatorConfig()
        self._random = random.Random(self.config.seed)
        self._sequence = 0
        self._clock = self.config.start_time.astimezone(timezone.utc)
        self.customers = [f"customer_{i:04d}" for i in range(1, self.config.customer_count + 1)]
        self.restaurants = [
            f"restaurant_{i:04d}" for i in range(1, self.config.restaurant_count + 1)
        ]
        self.offers: List[Dict[str, object]] = []
        self._orders: Dict[str, str] = {}
        self._build_offers()

    def generate(self) -> Iterator[dict]:
        """Yield initial snapshots followed by a mixed stream of activity events."""
        for customer_id in self.customers:
            yield self._profile_created(customer_id)

        for restaurant_id in self.restaurants:
            yield self._restaurant_status(restaurant_id, "ACTIVE")

        for offer in self.offers:
            yield self._offer_created(offer)

        for _ in range(self.config.random_event_count):
            event_kind = self._random.choice(
                ("search", "view", "click", "save", "price", "discount", "availability", "order")
            )
            if event_kind == "search":
                yield self._customer_search()
            elif event_kind == "view":
                yield self._customer_offer_event("CUSTOMER_VIEWED_OFFER")
            elif event_kind == "click":
                yield self._customer_offer_event("CUSTOMER_CLICKED_OFFER")
            elif event_kind == "save":
                yield self._customer_offer_event("CUSTOMER_SAVED_OFFER")
            elif event_kind == "price":
                yield self._offer_price_update()
            elif event_kind == "discount":
                yield self._offer_discount_update()
            elif event_kind == "availability":
                yield self._offer_availability_update()
            else:
                yield from self._order_lifecycle()

    def _build_offers(self) -> None:
        offer_number = 1
        for restaurant_id in self.restaurants:
            for _ in range(self.config.offers_per_restaurant):
                cuisine = self._random.choice(self.CUISINES)
                dish = self._random.choice(self.DISHES[cuisine])
                price = Decimal(self._random.randrange(120, 601, 10))
                self.offers.append(
                    {
                        "offer_id": f"offer_{offer_number:05d}",
                        "offer_version": 1,
                        "restaurant_id": restaurant_id,
                        "canonical_product_id": f"product_{cuisine}_{dish.lower().replace(' ', '_')}",
                        "platform_id": self._random.choice(self.PLATFORMS),
                        "item_name": dish,
                        "cuisine": cuisine,
                        "currency": "INR",
                        "item_price": price,
                        "discount": None,
                        "is_available": True,
                        "estimated_delivery_minutes": self._random.randint(15, 55),
                    }
                )
                offer_number += 1

    def _next_event(self, event_type: str, entity_id: str, payload: dict) -> dict:
        self._sequence += 1
        self._clock += timedelta(seconds=self._random.randint(1, 8))
        timestamp = self._clock.isoformat().replace("+00:00", "Z")
        return {
            "event_id": f"evt_{self._sequence:09d}",
            "event_type": event_type,
            "schema_version": "1.0",
            "occurred_at": timestamp,
            "produced_at": timestamp,
            "source": "dealpulse-python-simulator",
            "entity_id": entity_id,
            "payload": payload,
        }

    def _profile_created(self, customer_id: str) -> dict:
        preferred_cuisine = self._random.choice(self.CUISINES)
        budget = self._random.randrange(200, 601, 50)
        profile = {
            "customer_id": customer_id,
            "profile_version": 1,
            "preferred_budget": str(Decimal(budget)),
            "max_budget": str(Decimal(budget + 100)),
            "preferred_cuisines": {preferred_cuisine: 1.0},
            "preferred_platforms": {self._random.choice(self.PLATFORMS): 0.8},
            "blocked_restaurants": [],
            "blocked_platforms": [],
            "minimum_rating": 3.0,
            "preferred_eta_minutes": 30,
            "max_eta_minutes": 60,
            "dietary_constraints": [],
        }
        return self._next_event("CUSTOMER_PROFILE_CREATED", customer_id, profile)

    def _restaurant_status(self, restaurant_id: str, status: str) -> dict:
        return self._next_event(
            "RESTAURANT_STATUS_CHANGED",
            restaurant_id,
            {
                "restaurant_id": restaurant_id,
                "platform_id": self._random.choice(self.PLATFORMS),
                "status": status,
                "display_name": f"Restaurant {restaurant_id[-4:]}",
                "rating": round(self._random.uniform(3.2, 4.9), 1),
                "review_count": self._random.randint(20, 2500),
            },
        )

    def _offer_snapshot(self, offer: Dict[str, object]) -> dict:
        return {
            "offer_id": offer["offer_id"],
            "offer_version": offer["offer_version"],
            "restaurant_id": offer["restaurant_id"],
            "canonical_product_id": offer["canonical_product_id"],
            "platform_id": offer["platform_id"],
            "item_name": offer["item_name"],
            "cuisine": offer["cuisine"],
            "currency": offer["currency"],
            "item_price": str(offer["item_price"]),
            "discount": offer["discount"],
            "is_available": offer["is_available"],
            "estimated_delivery_minutes": offer["estimated_delivery_minutes"],
        }

    def _offer_created(self, offer: Dict[str, object]) -> dict:
        return self._next_event("OFFER_CREATED", str(offer["offer_id"]), self._offer_snapshot(offer))

    def _customer_search(self) -> dict:
        customer_id = self._random.choice(self.customers)
        cuisine = self._random.choice(self.CUISINES)
        return self._next_event(
            "CUSTOMER_SEARCHED",
            customer_id,
            {"customer_id": customer_id, "search_query": cuisine},
        )

    def _customer_offer_event(self, event_type: str) -> dict:
        customer_id = self._random.choice(self.customers)
        offer = self._random.choice(self.offers)
        return self._next_event(
            event_type,
            customer_id,
            {"customer_id": customer_id, "offer_id": offer["offer_id"]},
        )

    def _offer_price_update(self) -> dict:
        offer = self._random.choice(self.offers)
        change = Decimal(self._random.choice((-30, -20, -10, 10, 20, 30)))
        offer["item_price"] = max(Decimal("50"), offer["item_price"] + change)
        offer["offer_version"] = int(offer["offer_version"]) + 1
        return self._next_event("OFFER_PRICE_UPDATED", str(offer["offer_id"]), self._offer_snapshot(offer))

    def _offer_discount_update(self) -> dict:
        offer = self._random.choice(self.offers)
        if self._random.random() < 0.35:
            offer["discount"] = None
        else:
            offer["discount"] = {
                "type": "PERCENTAGE",
                "value": self._random.choice((10, 15, 20, 25, 30, 40)),
            }
        offer["offer_version"] = int(offer["offer_version"]) + 1
        return self._next_event(
            "OFFER_DISCOUNT_UPDATED", str(offer["offer_id"]), self._offer_snapshot(offer)
        )

    def _offer_availability_update(self) -> dict:
        offer = self._random.choice(self.offers)
        offer["is_available"] = not bool(offer["is_available"])
        offer["offer_version"] = int(offer["offer_version"]) + 1
        return self._next_event(
            "OFFER_AVAILABILITY_CHANGED", str(offer["offer_id"]), self._offer_snapshot(offer)
        )

    def _order_lifecycle(self) -> Iterator[dict]:
        customer_id = self._random.choice(self.customers)
        offer = self._random.choice(self.offers)
        order_id = f"order_{self._sequence + 1:09d}"
        statuses = ["ORDER_PLACED", "ORDER_ACCEPTED"]
        if self._random.random() < 0.8:
            statuses.append("ORDER_DELIVERED")
        else:
            statuses.append("ORDER_CANCELLED")

        for status in statuses:
            payload = {
                "order_id": order_id,
                "customer_id": customer_id,
                "offer_id": offer["offer_id"],
                "restaurant_id": offer["restaurant_id"],
                "platform_id": offer["platform_id"],
                "status": status.removeprefix("ORDER_"),
                "checkout_total": str(offer["item_price"]),
                "currency": "INR",
            }
            yield self._next_event(status, order_id, payload)
