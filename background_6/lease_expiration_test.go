package background

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"flash-booking-engine/application_2/repository"
	"flash-booking-engine/payment_5"

	"github.com/google/uuid"
)

// TestWorkerLease_ExpiredLeaseRecovery:
// Scenario: Worker A claims payment P, but crashes or takes too long (lease expires).
// Worker B must be able to claim the payment after reconcile_locked_until has passed.
func TestWorkerLease_ExpiredLeaseRecovery(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	bookingRepo := repository.NewBookingRepository(pool)
	gateway := payment.NewMockGateway(payment.ModeSuccess)

	workerA := NewReconciliationWorker(pool, bookingRepo, gateway, logger, 10*time.Second)
	workerB := NewReconciliationWorker(pool, bookingRepo, gateway, logger, 10*time.Second)

	// 1. Seed event, user, booking, and payment
	testID := uuid.NewString()[:8]
	eventID := uuid.NewString()
	userID := uuid.NewString()
	bookingID := uuid.NewString()
	paymentID := uuid.NewString()

	now := time.Now()
	_, err := pool.Exec(ctx, `
		INSERT INTO events (event_id, title, venue_name, booking_start_time, event_start_time, event_end_time, status) 
		VALUES ($1, $2, 'Grand Arena', $3, $4, $5, 'LIVE');`, 
		eventID, "Lease Expire "+testID, now.Add(-1*time.Hour), now.Add(24*time.Hour), now.Add(28*time.Hour))
	if err != nil {
		t.Fatalf("failed to insert test event: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1;`, eventID)
	}()

	_, err = pool.Exec(ctx, `
		INSERT INTO users (user_id, name, email, password_hash) 
		VALUES ($1, 'Expired User', $2, 'hash123');`, userID, "exp_"+testID+"@fbe.internal")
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

	// 2. Seed payment with an EXPIRED lease held by Worker A (expired 10 seconds ago)
	expiredUntil := time.Now().Add(-10 * time.Second)
	_, err = pool.Exec(ctx, `
		INSERT INTO payments (payment_id, booking_id, amount_cents, currency, status, payment_method, reconcile_locked_by, reconcile_locked_until, created_at, updated_at) 
		VALUES ($1, $2, 50000, 'INR', 'IN_DOUBT', 'CARD', $3, $4, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);`,
		paymentID, bookingID, workerA.WorkerID(), expiredUntil)
	if err != nil {
		t.Fatalf("failed to insert test payment: %v", err)
	}

	// 3. Worker B attempts to claim payments
	claimedB, err := workerB.claimPayments(ctx, 10)
	if err != nil {
		t.Fatalf("workerB claim failed: %v", err)
	}

	found := false
	for _, it := range claimedB {
		if it.PaymentID == paymentID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("Worker B failed to recover payment %s whose lease had expired!", paymentID)
	}

	// 4. Verify in DB: lease has transferred to Worker B with future expiration
	var currentLockedBy string
	var currentLockedUntil time.Time
	err = pool.QueryRow(ctx, `
		SELECT COALESCE(reconcile_locked_by, ''), reconcile_locked_until 
		FROM payments WHERE payment_id = $1;`, paymentID).Scan(&currentLockedBy, &currentLockedUntil)
	if err != nil {
		t.Fatalf("query payment error: %v", err)
	}

	if currentLockedBy != workerB.WorkerID() {
		t.Errorf("expected lease owner to be Worker B (%s), got '%s'", workerB.WorkerID(), currentLockedBy)
	}
	if currentLockedUntil.Before(time.Now()) {
		t.Errorf("expected new lease to be in the future, got %v", currentLockedUntil)
	}

	t.Logf("PASS: Expired lease from %s successfully recovered and claimed by Worker B (%s)",
		workerA.WorkerID(), workerB.WorkerID())
}
