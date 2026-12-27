-- Durable idempotency and monotonic entity versions for profile/offer fan-out.
CREATE TABLE IF NOT EXISTS processed_relationship_trigger_events (
    event_id TEXT PRIMARY KEY,
    entity_type TEXT NOT NULL CHECK (entity_type IN ('customer', 'offer')),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS relationship_entity_versions (
    entity_type TEXT NOT NULL CHECK (entity_type IN ('customer', 'offer')),
    entity_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (entity_type, entity_id)
);
