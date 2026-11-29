package outbox

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestOutboxRelay_MaxRetriesDeadLetter:
// Verifies that after reaching maxRetries (e.g. 3), an unpublishable event transitions to FAILED
// with last_error populated for dead-letter investigation, instead of retrying indefinitely.
func TestOutboxRelay_MaxRetriesDeadLetter(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	failingPub := &mockPublisher{shouldFail: true}

	// 1. Seed a test outbox event directly
	testBookingID := uuid.NewString()
	testPayload := map[string]interface{}{
		"booking_id": testBookingID,
		"event":      "DeadLetterTest",
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx error: %v", err)
	}
	defer tx.Rollback(ctx)

	err = Store(ctx, tx, "BOOKING", testBookingID, "DeadLetterTest", testPayload)
	if err != nil {
		t.Fatalf("store outbox error: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit outbox error: %v", err)
	}

	var outboxID string
	err = pool.QueryRow(ctx, `SELECT outbox_id FROM outbox_events WHERE aggregate_id = $1`, testBookingID).Scan(&outboxID)
	if err != nil {
		t.Fatalf("query outbox error: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM outbox_events WHERE outbox_id = $1`, outboxID)
	}()

	// 2. Initialize RelayWorker with maxRetries = 2
	relay := NewRelayWorker(pool, failingPub, logger, 1*time.Second, 10)
	relay.SetMaxRetries(2)

	// Attempt 1: Fails -> status should remain PENDING, retry_count = 1
	_, _ = relay.processBatch(ctx)

	var status1 string
	var retries1 int
	var lastErr1 string
	_ = pool.QueryRow(ctx, `SELECT status, retry_count, COALESCE(last_error, '') FROM outbox_events WHERE outbox_id = $1`, outboxID).
		Scan(&status1, &retries1, &lastErr1)

	if status1 != "PENDING" || retries1 != 1 {
		t.Fatalf("attempt 1 failed: status=%s (expected PENDING), retries=%d (expected 1)", status1, retries1)
	}
	if lastErr1 == "" {
		t.Errorf("attempt 1: expected last_error to be recorded")
	}

	// Reset retry_after so attempt 2 can run immediately without waiting for backoff
	_, _ = pool.Exec(ctx, `UPDATE outbox_events SET retry_after = NULL WHERE outbox_id = $1`, outboxID)

	// Attempt 2: Reaches maxRetries (2) -> status must transition to FAILED
	_, _ = relay.processBatch(ctx)

	var status2 string
	var retries2 int
	var lastErr2 string
	_ = pool.QueryRow(ctx, `SELECT status, retry_count, COALESCE(last_error, '') FROM outbox_events WHERE outbox_id = $1`, outboxID).
		Scan(&status2, &retries2, &lastErr2)

	if status2 != "FAILED" {
		t.Errorf("invariant violated: expected status 'FAILED' after max retries, got '%s'", status2)
	}
	if retries2 != 2 {
		t.Errorf("expected retry_count = 2, got %d", retries2)
	}
	if lastErr2 == "" {
		t.Errorf("expected last_error to record failure reason")
	}

	t.Logf("PASS: Event %s transitioned to FAILED after %d retries with error: %s", outboxID, retries2, lastErr2)
}
