package outbox

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestOutboxRelay_StaleClaimTokenFencing:
// Validates that if the same worker claims an event, its lease expires, and the worker reclaims
// it with a new fencing token, any late attempt to mark published using the OLD token is rejected.
//
// Invariants Assertions:
// 1. markPublished with old token X affects strictly 0 rows.
// 2. The event in PostgreSQL retains status = 'PROCESSING' (never prematurely marked 'PUBLISHED').
// 3. locked_by remains strictly token Y (never overwritten or cleared by token X).
// 4. locked_until remains token Y's future timestamp (never cleared to NULL).
// 5. published_at remains NULL.
// 6. When the valid operation completes using token Y, it succeeds and transitions to 'PUBLISHED'.
func TestOutboxRelay_StaleClaimTokenFencing(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	mockPub := &mockPublisher{shouldFail: false}

	// 1. Seed an outbox event
	testBookingID := uuid.NewString()
	testPayload := map[string]interface{}{
		"booking_id": testBookingID,
		"event":      "FencingTokenTest",
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin tx error: %v", err)
	}
	defer tx.Rollback(ctx)

	err = Store(ctx, tx, "BOOKING", testBookingID, "FencingTokenTest", testPayload)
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

	relay := NewRelayWorker(pool, mockPub, logger, 1*time.Second, 10)

	// Step 1: Simulate Claim 1 with token X
	tokenX := "claim-token-X-" + uuid.NewString()
	expiredUntil := time.Now().Add(-5 * time.Second) // Expired lease
	_, err = pool.Exec(ctx, `
		UPDATE outbox_events 
		SET status = 'PROCESSING', locked_by = $1, locked_until = $2 
		WHERE outbox_id = $3`,
		tokenX, expiredUntil, outboxID)
	if err != nil {
		t.Fatalf("seed token X claim error: %v", err)
	}

	// Step 2: Simulate Claim 2 (same worker reclaims with fresh token Y and active lease)
	tokenY := "claim-token-Y-" + uuid.NewString()
	activeUntil := time.Now().Add(30 * time.Second)
	_, err = pool.Exec(ctx, `
		UPDATE outbox_events 
		SET status = 'PROCESSING', locked_by = $1, locked_until = $2 
		WHERE outbox_id = $3`,
		tokenY, activeUntil, outboxID)
	if err != nil {
		t.Fatalf("seed token Y claim error: %v", err)
	}

	// Step 3: Late completion attempt using stale token X
	// Expect this to fail or affect 0 rows
	err = relay.markPublishedWithToken(ctx, []string{outboxID}, tokenX)
	if err != nil {
		t.Fatalf("unexpected error during markPublishedWithToken: %v", err)
	}

	// Step 4: Verify Database Invariants
	var status string
	var lockedBy string
	var lockedUntil time.Time
	var publishedAt *time.Time
	err = pool.QueryRow(ctx, `
		SELECT status, COALESCE(locked_by, ''), locked_until, published_at 
		FROM outbox_events WHERE outbox_id = $1`, outboxID).
		Scan(&status, &lockedBy, &lockedUntil, &publishedAt)
	if err != nil {
		t.Fatalf("query post-stale outbox error: %v", err)
	}

	// Invariant 1: Status must still be PROCESSING (not PUBLISHED)
	if status != "PROCESSING" {
		t.Errorf("INVARIANT VIOLATED: status was altered by stale token to '%s', expected 'PROCESSING'", status)
	}

	// Invariant 2: locked_by must still be token Y
	if lockedBy != tokenY {
		t.Errorf("INVARIANT VIOLATED: locked_by was modified to '%s', expected '%s'", lockedBy, tokenY)
	}

	// Invariant 3: locked_until must remain in the future (token Y's lease)
	if lockedUntil.Before(time.Now()) {
		t.Errorf("INVARIANT VIOLATED: locked_until was cleared or expired: %v", lockedUntil)
	}

	// Invariant 4: published_at must be NULL
	if publishedAt != nil {
		t.Errorf("INVARIANT VIOLATED: published_at was populated by stale token: %v", publishedAt)
	}

	// Step 5: Now the legitimate operation completes using token Y
	err = relay.markPublishedWithToken(ctx, []string{outboxID}, tokenY)
	if err != nil {
		t.Fatalf("token Y markPublished error: %v", err)
	}

	var finalStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM outbox_events WHERE outbox_id = $1`, outboxID).Scan(&finalStatus)
	if finalStatus != "PUBLISHED" {
		t.Errorf("expected final status to be 'PUBLISHED', got '%s'", finalStatus)
	}

	t.Logf("PASS: Stale token X was fenced off. Event remained owned by token Y and successfully published.")
}
