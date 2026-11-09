
CREATE TABLE IF NOT EXISTS event_idempotency (
    event_id TEXT PRIMARY KEY,

    status TEXT NOT NULL
        CHECK (status IN ('PROCESSING', 'COMPLETED')),

    claim_token TEXT,
    lease_until TIMESTAMPTZ,

    attempt_count INTEGER NOT NULL DEFAULT 1
        CHECK (attempt_count >= 1),

    last_error TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,

    CONSTRAINT processing_requires_claim
        CHECK (
            status <> 'PROCESSING'
            OR (
                claim_token IS NOT NULL
                AND lease_until IS NOT NULL
            )
        ),

    CONSTRAINT completed_has_no_active_claim
        CHECK (
            status <> 'COMPLETED'
            OR (
                claim_token IS NULL
                AND lease_until IS NULL
                AND completed_at IS NOT NULL
            )
        )
);

CREATE INDEX IF NOT EXISTS idx_event_idempotency_expired_leases
    ON event_idempotency (lease_until)
    WHERE status = 'PROCESSING';

CREATE INDEX IF NOT EXISTS idx_event_idempotency_completed_at
    ON event_idempotency (completed_at)
    WHERE status = 'COMPLETED';
