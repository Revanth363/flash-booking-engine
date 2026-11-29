-- Schema for Transactional Outbox Pattern (ADR-10)
CREATE TABLE IF NOT EXISTS outbox_events (
    outbox_id      UUID PRIMARY KEY,
    aggregate_type VARCHAR(50) NOT NULL,
    aggregate_id   UUID NOT NULL,
    event_type     VARCHAR(50) NOT NULL,
    payload        JSONB NOT NULL,
    status         VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED')),
    retry_count    INT NOT NULL DEFAULT 0,
    locked_by      TEXT,
    locked_until   TIMESTAMPTZ,
    retry_after    TIMESTAMPTZ,
    last_error     TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
ON outbox_events (retry_after, created_at)
WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_outbox_expired_leases
ON outbox_events (locked_until)
WHERE status = 'PROCESSING';
