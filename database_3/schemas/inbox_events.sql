-- Schema for Inbox Deduplication Pattern (ADR-10 / Distributed Consumers)
CREATE TABLE IF NOT EXISTS inbox_events (
    inbox_id       UUID PRIMARY KEY,
    consumer_name  VARCHAR(100) NOT NULL,
    event_id       UUID NOT NULL,
    status         VARCHAR(20) NOT NULL DEFAULT 'PROCESSED' CHECK (status IN ('PROCESSED', 'FAILED')),
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_inbox_consumer_event UNIQUE (consumer_name, event_id)
);

CREATE INDEX IF NOT EXISTS idx_inbox_consumer ON inbox_events (consumer_name, event_id);
