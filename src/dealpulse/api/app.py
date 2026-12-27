"""DealPulse read APIs and event-backed customer preference updates."""
from __future__ import annotations
import os
from datetime import datetime
from decimal import Decimal
from typing import Any
from fastapi import FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from dealpulse.scoring.postgres_score_repository import PostgresScoreRepository
from dealpulse.profiles.profile_repository import CustomerProfileRepository


class RestaurantDetails(BaseModel):
    display_name: str | None = None
    rating: float | None = None
    review_count: int | None = None
    status: str | None = None


class OfferDetails(BaseModel):
    catalogue_offer_version: int = Field(validation_alias="offer_version")
    restaurant_id: str
    canonical_product_id: str
    platform_id: str
    item_name: str
    cuisine: str
    currency: str
    item_price: Decimal
    discount: dict[str, Any] | None
    is_available: bool
    estimated_delivery_minutes: int | None
    valid_from: datetime | None
    valid_until: datetime | None
    updated_at: datetime
    restaurant: RestaurantDetails


class DealScore(BaseModel):
    customer_id: str
    offer_id: str
    status: str
    personalization_score: float | None
    feature_scores: dict[str, float]
    data_confidence: float = Field(ge=0, le=1)
    reason_codes: list[str]
    profile_version: int
    offer_version: int
    model_version: str
    scored_at: datetime
    updated_at: datetime
    offer: OfferDetails


class CustomerDealsResponse(BaseModel):
    customer_id: str
    items: list[DealScore]
    total: int
    limit: int
    offset: int


class CustomerProfileUpdate(BaseModel):
    preferred_budget: Decimal = Field(ge=0)
    max_budget: Decimal = Field(ge=0)
    preferred_cuisines: dict[str, float] = Field(default_factory=dict)
    preferred_platforms: dict[str, float] = Field(default_factory=dict)
    blocked_restaurants: list[str] = Field(default_factory=list)
    blocked_platforms: list[str] = Field(default_factory=list)
    minimum_rating: float | None = Field(default=None, ge=0, le=5)
    preferred_eta_minutes: int | None = Field(default=None, ge=0)
    max_eta_minutes: int | None = Field(default=None, ge=0)
    dietary_constraints: list[str] = Field(default_factory=list)

    def validate_profile(self):
        if self.max_budget < self.preferred_budget:
            raise ValueError("max_budget must be greater than or equal to preferred_budget")
        if self.preferred_eta_minutes is not None and self.max_eta_minutes is not None and self.max_eta_minutes < self.preferred_eta_minutes:
            raise ValueError("max_eta_minutes must be greater than or equal to preferred_eta_minutes")
        for mapping in (self.preferred_cuisines, self.preferred_platforms):
            if any(not 0 <= value <= 1 for value in mapping.values()):
                raise ValueError("preference strengths must be between 0 and 1")
        return self


def create_app(score_repository: Any | None = None,
               profile_repository: Any | None = None) -> FastAPI:
    application = FastAPI(
        title="DealPulse API", version="0.3.0",
        description="Personalized deals, current catalogue enrichment, and event-backed customer profiles.",
    )
    # The local frontend is served separately by python -m http.server on port 5173.
    application.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
        allow_credentials=False,
        allow_methods=["GET", "PUT", "OPTIONS"],
        allow_headers=["*"],
    )
    application.state.score_repository = score_repository or PostgresScoreRepository()
    application.state.profile_repository = profile_repository or CustomerProfileRepository()

    @application.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @application.get("/api/v1/customers/{customer_id}/deals", response_model=CustomerDealsResponse)
    def get_customer_deals(customer_id: str,
        include_ineligible: bool = False,
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0)) -> dict[str, Any]:
        if not customer_id.strip():
            raise HTTPException(status_code=400, detail="customer_id must not be empty")
        try:
            result = application.state.score_repository.list_customer_scores(
                customer_id, include_ineligible=include_ineligible, limit=limit, offset=offset)
        except Exception as error:
            raise HTTPException(status_code=503, detail="Deal read model is temporarily unavailable") from error
        return {"customer_id": customer_id, **result}

    @application.get("/api/v1/customers/{customer_id}/profile")
    def get_customer_profile(customer_id: str) -> dict[str, Any]:
        try:
            profile = application.state.profile_repository.get(customer_id)
        except Exception as error:
            raise HTTPException(status_code=503, detail="Customer profile read model is temporarily unavailable") from error
        if profile is None:
            raise HTTPException(status_code=404, detail="Customer profile not found")
        return profile

    @application.put("/api/v1/customers/{customer_id}/profile", status_code=status.HTTP_202_ACCEPTED)
    def update_customer_profile(customer_id: str, profile: CustomerProfileUpdate) -> dict[str, Any]:
        if not customer_id.strip():
            raise HTTPException(status_code=400, detail="customer_id must not be empty")
        try:
            profile.validate_profile()
            result = application.state.profile_repository.publish_update(
                customer_id, profile.model_dump(mode="json"))
        except ValueError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except Exception as error:
            raise HTTPException(status_code=503, detail="Customer profile update could not be published") from error
        return {"customer_id": customer_id, **result, "projection_status": "pending"}

    return application


app = create_app()


def main() -> None:
    import uvicorn
    uvicorn.run(
        "dealpulse.api.app:app",
        host=os.environ.get("API_HOST", "127.0.0.1"),
        port=int(os.environ.get("API_PORT", "8000")),
        reload=False,
    )


if __name__ == "__main__":
    main()
