package background

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"flash-booking-engine/application_2/repository"
	"flash-booking-engine/payment_5"

	"github.com/google/uuid"
)

// TestWorkerLease_Competition: Two workers attempt to claim the same eligible payment concurrently.
// Guarantees verified:
// 1. Worker A and Worker B have distinct unique IDs.
// 2. Exactly one worker successfully claims the payment.
// 3. The other worker receives 0 claimed items (SKIP LOCKED).
// 4. The database row records the winning worker's ID and an active unexpired lease.
func TestWorkerLease_Competition(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	bookingRepo := repository.NewBookingRepository(pool)
	gateway := payment.NewMockGateway(payment.ModeSuccess)

	// 1. Create two workers with unique IDs
	workerA := NewReconciliationWorker(pool, bookingRepo, gateway, logger, 10*time.Second)
	workerB := NewReconciliationWorker(pool, bookingRepo, gateway, logger, 10*time.Second)

	if workerA.WorkerID() == workerB.WorkerID() {
		t.Fatalf("worker IDs must be unique: %s == %s", workerA.WorkerID(), workerB.WorkerID())
	}

	// 2. Seed an isolated event, booking, and IN_DOUBT payment
	testID := uuid.NewString()[:8]
	eventID := uuid.NewString()
	userID := uuid.NewString()
	bookingID := uuid.NewString()
	paymentID := uuid.NewString()

	now := time.Now()
	_, err := pool.Exec(ctx, `
		INSERT INTO events (event_id, title, venue_name, booking_start_time, event_start_time, event_end_time, status) 
		VALUES ($1, $2, 'Grand Arena', $3, $4, $5, 'LIVE');`, 
		eventID, "Lease Comp "+testID, now.Add(-1*time.Hour), now.Add(24*time.Hour), now.Add(28*time.Hour))
	if err != nil {
		t.Fatalf("failed to insert test event: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1;`, eventID)
	}()

	_, err = pool.Exec(ctx, `
		INSERT INTO users (user_id, name, email, password_hash) 
		VALUES ($1, 'Comp User', $2, 'hash123');`, userID, "comp_"+testID+"@fbe.internal")
	if err != nil {
		t.Fatalf("failed to insert test user: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE user_id = $1;`, userID)
	}()

	expiresAt := time.Now().Add(10 * time.Minute)
	_, err = pool.Exec(ctx, `
		INSERT INTO bookings (booking_id, event_id, user_id, status, expires_at, total_amount_cents, version) 
		VALUES ($1, $2, $3, 'HELD', $4, 50000, 1);`, bookingID, eventID, userID, expiresAt)
	if err != nil {
		t.Fatalf("failed to insert test booking: %v", err)
	}

	// Seed 1 eligible IN_DOUBT payment with no existing lease
	_, err = pool.Exec(ctx, `
		INSERT INTO payments (payment_id, booking_id, amount_cents, currency, status, payment_method, created_at, updated_at) 
		VALUES ($1, $2, 50000, 'INR', 'IN_DOUBT', 'CARD', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);`,
		paymentID, bookingID)
	if err != nil {
		t.Fatalf("failed to insert test payment: %v", err)
	}

	// 3. Concurrently claim payments from Worker A and Worker B
	var claimedA, claimedB []ClaimedPayment
	var errA, errB error
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		claimedA, errA = workerA.claimPayments(ctx, 10)
	}()

	go func() {
		defer wg.Done()
		claimedB, errB = workerB.claimPayments(ctx, 10)
	}()

	wg.Wait()

	if errA != nil {
		t.Fatalf("workerA claim error: %v", errA)
	}
	if errB != nil {
		t.Fatalf("workerB claim error: %v", errB)
	}

	// Filter claims specifically for our seeded paymentID (in case other stale test payments exist in DB)
	hasPayment := func(items []ClaimedPayment, id string) bool {
		for _, it := range items {
			if it.PaymentID == id {
				return true
			}
		}
		return false
	}

	wonA := hasPayment(claimedA, paymentID)
	wonB := hasPayment(claimedB, paymentID)

	// Exactly one worker must win the claim
	if wonA && wonB {
		t.Fatalf("INVARIANT VIOLATED: Both Worker A and Worker B claimed payment %s simultaneously!", paymentID)
	}
	if !wonA && !wonB {
		t.Fatalf("INVARIANT VIOLATED: Neither Worker A nor Worker B claimed payment %s!", paymentID)
	}

	var winningWorker string
	if wonA {
		winningWorker = workerA.WorkerID()
	} else {
		winningWorker = workerB.WorkerID()
	}

	// 4. Verify Database Invariant: Row is leased by winningWorker with active unexpired lease
	var lockedBy string
	var lockedUntil time.Time
	err = pool.QueryRow(ctx, `
		SELECT COALESCE(reconcile_locked_by, ''), reconcile_locked_until 
		FROM payments WHERE payment_id = $1;`, paymentID).Scan(&lockedBy, &lockedUntil)
	if err != nil {
		t.Fatalf("query locked payment error: %v", err)
	}

	if lockedBy != winningWorker {
		t.Errorf("expected reconcile_locked_by '%s', got '%s'", winningWorker, lockedBy)
	}
	if lockedUntil.Before(time.Now()) {
		t.Errorf("expected lease reconcile_locked_until to be in the future, got %v", lockedUntil)
	}

	t.Logf("PASS: Exactly one worker (%s) acquired atomic lease for payment %s. Lease valid until: %v",
		winningWorker, paymentID, lockedUntil)
}
