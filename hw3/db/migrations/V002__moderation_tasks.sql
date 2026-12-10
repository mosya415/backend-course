CREATE TABLE moderation_results (
    id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    item_id INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'completed', 'failed')),
    is_violation BOOLEAN,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at TIMESTAMPTZ,
    CHECK (
        (status = 'pending' AND is_violation IS NULL AND error_message IS NULL AND processed_at IS NULL)
        OR (status = 'completed' AND is_violation IS NOT NULL AND error_message IS NULL AND processed_at IS NOT NULL)
        OR (status = 'failed' AND is_violation IS NULL AND error_message IS NOT NULL AND processed_at IS NOT NULL)
    )
);
CREATE INDEX moderation_results_item_idx ON moderation_results (item_id);
CREATE INDEX moderation_results_pending_idx ON moderation_results (created_at) WHERE status = 'pending';
CREATE INDEX moderation_results_failed_idx ON moderation_results (processed_at) WHERE status = 'failed';

CREATE TABLE outbox (
    event_id UUID PRIMARY KEY,
    sequence_id BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    topic TEXT NOT NULL,
    key TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_pending_idx ON outbox (sequence_id) WHERE published_at IS NULL;
CREATE INDEX outbox_pending_key_idx ON outbox (topic, key, sequence_id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_idx ON outbox (published_at) WHERE published_at IS NOT NULL;

CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX processed_events_age_idx ON processed_events (processed_at);
