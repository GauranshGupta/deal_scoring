CREATE TABLE IF NOT EXISTS recompute_outbox (
    request_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    offer_id TEXT NOT NULL,
    trigger_event_id TEXT NOT NULL,
    trigger_event_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PUBLISHED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_recompute_outbox_pending
    ON recompute_outbox (created_at)
    WHERE status = 'PENDING';
