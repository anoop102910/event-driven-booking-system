CREATE TABLE IF NOT EXISTS idempotency_records (
    key TEXT NOT NULL,
    scope TEXT NOT NULL,
    response_payload JSONB,
    status TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (key, scope)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_created_at ON idempotency_records(created_at);
