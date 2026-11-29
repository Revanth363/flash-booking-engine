package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Event represents a domain event stored in the transactional outbox.
type Event struct {
	OutboxID      string          `json:"outbox_id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Payload       json.RawMessage `json:"payload"`
	Status        string          `json:"status"`
	RetryCount    int             `json:"retry_count"`
	CreatedAt     time.Time       `json:"created_at"`
}

// Store inserts a domain event into the outbox within an existing database transaction.
func Store(ctx context.Context, tx pgx.Tx, aggregateType, aggregateID, eventType string, payload interface{}) error {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal outbox payload: %w", err)
	}

	outboxID := uuid.NewString()
	query := `
		INSERT INTO outbox_events (outbox_id, aggregate_type, aggregate_id, event_type, payload, status, retry_count, created_at)
		VALUES ($1, $2, $3, $4, $5, 'PENDING', 0, CURRENT_TIMESTAMP);
	`

	_, err = tx.Exec(ctx, query, outboxID, aggregateType, aggregateID, eventType, payloadBytes)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	return nil
}
