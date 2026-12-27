CREATE TABLE IF NOT EXISTS processed_restaurant_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS restaurants (
    restaurant_id TEXT NOT NULL,
    platform_id TEXT NOT NULL,
    status TEXT NOT NULL,
    display_name TEXT,
    rating DOUBLE PRECISION CHECK (rating IS NULL OR (rating >= 0 AND rating <= 5)),
    review_count INTEGER CHECK (review_count IS NULL OR review_count >= 0),
    source_event_id TEXT NOT NULL,
    source_occurred_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (restaurant_id, platform_id)
);
CREATE INDEX IF NOT EXISTS idx_restaurants_status ON restaurants(status);

CREATE TABLE IF NOT EXISTS processed_customer_profile_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS customer_profiles (
    customer_id TEXT PRIMARY KEY,
    profile_version INTEGER NOT NULL CHECK (profile_version >= 1),
    preferred_budget NUMERIC(12,2) NOT NULL CHECK (preferred_budget >= 0),
    max_budget NUMERIC(12,2) NOT NULL CHECK (max_budget >= preferred_budget),
    preferred_cuisines JSONB NOT NULL DEFAULT '{}'::jsonb,
    preferred_platforms JSONB NOT NULL DEFAULT '{}'::jsonb,
    blocked_restaurants JSONB NOT NULL DEFAULT '[]'::jsonb,
    blocked_platforms JSONB NOT NULL DEFAULT '[]'::jsonb,
    minimum_rating DOUBLE PRECISION CHECK (minimum_rating IS NULL OR (minimum_rating >= 0 AND minimum_rating <= 5)),
    preferred_eta_minutes INTEGER CHECK (preferred_eta_minutes IS NULL OR preferred_eta_minutes >= 0),
    max_eta_minutes INTEGER CHECK (max_eta_minutes IS NULL OR max_eta_minutes >= 0),
    dietary_constraints JSONB NOT NULL DEFAULT '[]'::jsonb,
    source_event_id TEXT NOT NULL,
    source_occurred_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (max_eta_minutes IS NULL OR preferred_eta_minutes IS NULL OR max_eta_minutes >= preferred_eta_minutes)
);
