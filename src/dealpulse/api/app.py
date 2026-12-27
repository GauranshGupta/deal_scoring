"""Read-only FastAPI endpoints for personalized, catalogue-enriched deals."""

from __future__ import annotations

import os
from datetime import datetime
from decimal import Decimal
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from dealpulse.scoring.postgres_score_repository import PostgresScoreRepository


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


def create_app(score_repository: Any | None = None) -> FastAPI:
    """Create the API; repository injection keeps endpoint tests database-free."""
    application = FastAPI(
        title="DealPulse API",
        version="0.2.0",
        description="Read-only API for personalized deals enriched by the offer catalogue.",
    )
    application.state.score_repository = (
        score_repository or PostgresScoreRepository()
    )

    @application.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @application.get(
        "/api/v1/customers/{customer_id}/deals",
        response_model=CustomerDealsResponse,
    )
    def get_customer_deals(
        customer_id: str,
        include_ineligible: bool = False,
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
    ) -> dict[str, Any]:
        if not customer_id.strip():
            raise HTTPException(status_code=400, detail="customer_id must not be empty")
        try:
            result = application.state.score_repository.list_customer_scores(
                customer_id,
                include_ineligible=include_ineligible,
                limit=limit,
                offset=offset,
            )
        except Exception as error:
            raise HTTPException(
                status_code=503,
                detail="Score read model is temporarily unavailable",
            ) from error

        return {"customer_id": customer_id, **result}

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
