CREATE TABLE IF NOT EXISTS processed_offer_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS offers (
    offer_id TEXT PRIMARY KEY,
    offer_version INTEGER NOT NULL CHECK (offer_version >= 1),
    restaurant_id TEXT NOT NULL,
    canonical_product_id TEXT NOT NULL,
    platform_id TEXT NOT NULL,
    item_name TEXT NOT NULL,
    cuisine TEXT NOT NULL,
    currency CHAR(3) NOT NULL,
    item_price NUMERIC(12, 2) NOT NULL CHECK (item_price >= 0),
    discount JSONB,
    is_available BOOLEAN NOT NULL,
    estimated_delivery_minutes INTEGER CHECK (
        estimated_delivery_minutes IS NULL OR estimated_delivery_minutes >= 0
    ),
    valid_from TIMESTAMPTZ,
    valid_until TIMESTAMPTZ,
    source_event_id TEXT NOT NULL,
    source_occurred_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (valid_until IS NULL OR valid_from IS NULL OR valid_until >= valid_from)
);

CREATE INDEX IF NOT EXISTS idx_offers_available
    ON offers (is_available, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_offers_restaurant
    ON offers (restaurant_id);

CREATE INDEX IF NOT EXISTS idx_offers_product
    ON offers (canonical_product_id);
