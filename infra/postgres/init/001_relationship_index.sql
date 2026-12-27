CREATE TABLE IF NOT EXISTS processed_customer_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS customer_offer_relationships (
    customer_id TEXT NOT NULL,
    offer_id TEXT NOT NULL,
    interaction_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    first_interaction_at TIMESTAMPTZ NOT NULL,
    last_interaction_at TIMESTAMPTZ NOT NULL,
    last_event_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (customer_id, offer_id)
);

CREATE INDEX IF NOT EXISTS idx_relationships_by_offer
    ON customer_offer_relationships (offer_id, customer_id);

CREATE INDEX IF NOT EXISTS idx_relationships_by_customer
    ON customer_offer_relationships (customer_id, offer_id);

COMMENT ON TABLE customer_offer_relationships IS
    'Observed customer-offer relationships derived from view, click and save events.';
COMMENT ON TABLE processed_customer_events IS
    'Event-ID deduplication ledger; insertion and relationship mutation share one transaction.';
