CREATE TABLE IF NOT EXISTS processed_score_requests (
    request_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS personalized_scores (
    customer_id TEXT NOT NULL,
    offer_id TEXT NOT NULL,
    profile_version INTEGER NOT NULL CHECK (profile_version >= 1),
    offer_version INTEGER NOT NULL CHECK (offer_version >= 1),
    model_version TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('scored', 'ineligible', 'insufficient_data')),
    personalization_score DOUBLE PRECISION,
    feature_scores JSONB NOT NULL DEFAULT '{}'::jsonb,
    data_confidence DOUBLE PRECISION NOT NULL CHECK (data_confidence >= 0 AND data_confidence <= 1),
    reason_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
    last_request_id TEXT NOT NULL,
    scored_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (customer_id, offer_id)
);

CREATE INDEX IF NOT EXISTS idx_personalized_scores_customer_rank
    ON personalized_scores (customer_id, personalization_score DESC NULLS LAST, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_personalized_scores_offer
    ON personalized_scores (offer_id, updated_at DESC);
