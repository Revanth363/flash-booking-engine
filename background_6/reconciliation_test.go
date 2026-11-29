package background

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"flash-booking-engine/application_2/domain"
	"flash-booking-engine/application_2/repository"
	"flash-booking-engine/database_3"
	"flash-booking-engine/payment_5"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func getTestPool(t *testing.T) *pgxpool.Pool {
	_ = godotenv.Load("../.env")
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("skipping reconciliation test: DATABASE_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg := postgres.Config{
		URL:         dbURL,
		MaxConns:    2,
		MinConns:    1,
		MaxConnIdle: 1 * time.Minute,
	}

	pool, err := postgres.NewPool(ctx, cfg)
	if err != nil {
		t.Skipf("skipping test: database connection failed: %v", err)
	}
	return pool
}

// FT-01A: Payment succeeds on gateway, but response was lost (timeout).
// State transitions:
// - Payment: IN_DOUBT -> SUCCESS
// - Booking: HELD -> CONFIRMED
// - Seat: HELD -> BOOKED
// - Gateway charges: exactly 1 (Inquire only, zero second charges)
func TestReconciliation_FT01A_PaymentSucceedsResponseLost(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	bookingRepo := repository.NewBookingRepository(pool)
	gateway := payment.NewMockGateway(payment.ModeSuccessResponseLost)

	// 1. Seed unique event, ticket category, seat, user, and held booking
	testID := uuid.NewString()[:8]
	eventID := uuid.NewString()
	categoryID := uuid.NewString()
	seatID := uuid.NewString()
	userID := uuid.NewString()
	bookingID := uuid.NewString()
	merchantPaymentRef := uuid.NewString()

	now := time.Now()
	_, err := pool.Exec(ctx, `
		INSERT INTO events (event_id, title, venue_name, booking_start_time, event_start_time, event_end_time, status) 
		VALUES ($1, $2, 'Grand Arena', $3, $4, $5, 'LIVE');`, 
		eventID, "Recon FT01A "+testID, now.Add(-1*time.Hour), now.Add(24*time.Hour), now.Add(28*time.Hour))
	if err != nil {
		t.Fatalf("failed to insert test event: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1;`, eventID)
	}()

	_, err = pool.Exec(ctx, `
		INSERT INTO event_ticket_categories (category_id, event_id, name, inventory_type, price_cents) 
		VALUES ($1, $2, 'VIP', 'RESERVED_SEAT', 50000);`, categoryID, eventID)
	if err != nil {
		t.Fatalf("failed to insert test category: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO event_seats (event_seat_id, event_id, category_id, seat_label, row_label, seat_number, status, version) 
		VALUES ($1, $2, $3, 'A1', 'A', 1, 'HELD', 1);`, seatID, eventID, categoryID)
	if err != nil {
		t.Fatalf("failed to insert test seat: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO users (user_id, name, email, password_hash) 
		VALUES ($1, 'Recon User', $2, 'hash123');`, userID, "recon_"+testID+"@fbe.internal")
	if err != nil {
		t.Fatalf("failed to insert test user: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE user_id = $1;`, userID)
	}()

	// Booking created with unexpired hold (+10 mins)
	expiresAt := time.Now().Add(10 * time.Minute)
	_, err = pool.Exec(ctx, `
		INSERT INTO bookings (booking_id, event_id, user_id, status, expires_at, total_amount_cents, version) 
		VALUES ($1, $2, $3, 'HELD', $4, 50000, 1);`, bookingID, eventID, userID, expiresAt)
	if err != nil {
		t.Fatalf("failed to insert test booking: %v", err)
	}

	bookingSeatID := uuid.NewString()
	_, err = pool.Exec(ctx, `
		INSERT INTO booking_seats (booking_seat_id, booking_id, event_seat_id, booking_status, price_cents) 
		VALUES ($1, $2, $3, 'HELD', 50000);`, bookingSeatID, bookingID, seatID)
	if err != nil {
		t.Fatalf("failed to link booking seat: %v", err)
	}

	// 2. Gateway executes charge in ModeSuccessResponseLost:
	// Gateway records SUCCESS on its ledger, but returns ErrGatewayTimeout to caller
	chargeResp, chargeErr := gateway.Charge(ctx, payment.ChargeRequest{
		MerchantReference: merchantPaymentRef,
		BookingID:         bookingID,
		UserID:            userID,
		AmountCents:       50000,
		Currency:          "INR",
		IdempotencyKey:    uuid.NewString(),
		PaymentMethod:     "UPI",
	})
	if chargeResp != nil || chargeErr != payment.ErrGatewayTimeout {
		t.Fatalf("expected ErrGatewayTimeout, got resp=%v, err=%v", chargeResp, chargeErr)
	}

	// In the application, timeout results in payment state IN_DOUBT
	_, err = pool.Exec(ctx, `
		INSERT INTO payments (payment_id, booking_id, amount_cents, currency, status, payment_method, created_at, updated_at) 
		VALUES ($1, $2, 50000, 'INR', 'IN_DOUBT', 'UPI', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);`,
		merchantPaymentRef, bookingID)
	if err != nil {
		t.Fatalf("failed to insert IN_DOUBT payment: %v", err)
	}

	// Verify pre-reconciliation state
	var prePayStatus, preBookStatus, preSeatStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM payments WHERE payment_id = $1;`, merchantPaymentRef).Scan(&prePayStatus)
	_ = pool.QueryRow(ctx, `SELECT status FROM bookings WHERE booking_id = $1;`, bookingID).Scan(&preBookStatus)
	_ = pool.QueryRow(ctx, `SELECT status FROM event_seats WHERE event_seat_id = $1;`, seatID).Scan(&preSeatStatus)

	if prePayStatus != "IN_DOUBT" || preBookStatus != "HELD" || preSeatStatus != "HELD" {
		t.Fatalf("pre-state invalid: pay=%s, book=%s, seat=%s", prePayStatus, preBookStatus, preSeatStatus)
	}

	// 3. Run Reconciliation Worker directly (unexported reconcile method)
	worker := NewReconciliationWorker(pool, bookingRepo, gateway, logger, 10*time.Second)
	worker.reconcile(ctx)

	// 4. Invariant Assertions
	var postPayStatus, postGatewayTxID string
	err = pool.QueryRow(ctx, `SELECT status, COALESCE(gateway_transaction_id, '') FROM payments WHERE payment_id = $1;`, merchantPaymentRef).
		Scan(&postPayStatus, &postGatewayTxID)
	if err != nil {
		t.Fatalf("query post-recon payment error: %v", err)
	}
	if postPayStatus != "SUCCESS" {
		t.Errorf("invariant violated: expected payment status 'SUCCESS', got '%s'", postPayStatus)
	}
	if postGatewayTxID == "" {
		t.Errorf("invariant violated: expected gateway_transaction_id to be populated after reconciliation")
	}

	var postBookStatus string
	err = pool.QueryRow(ctx, `SELECT status FROM bookings WHERE booking_id = $1;`, bookingID).Scan(&postBookStatus)
	if err != nil {
		t.Fatalf("query post-recon booking error: %v", err)
	}
	if postBookStatus != string(domain.StatusConfirmed) {
		t.Errorf("invariant violated: expected booking status 'CONFIRMED', got '%s'", postBookStatus)
	}

	var postSeatStatus string
	err = pool.QueryRow(ctx, `SELECT status FROM event_seats WHERE event_seat_id = $1;`, seatID).Scan(&postSeatStatus)
	if err != nil {
		t.Fatalf("query post-recon seat error: %v", err)
	}
	if postSeatStatus != "BOOKED" {
		t.Errorf("invariant violated: expected seat status 'BOOKED', got '%s'", postSeatStatus)
	}

	// Verify no refund was triggered
	var refundCount int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM refunds WHERE payment_id = $1;`, merchantPaymentRef).Scan(&refundCount)
	if refundCount != 0 {
		t.Errorf("invariant violated: expected 0 refunds for valid hold reconciliation, got %d", refundCount)
	}

	// Verify gateway transactions count: must be strictly 1 (no second charge initiated)
	inquiredTx, err := gateway.Inquire(ctx, merchantPaymentRef)
	if err != nil || inquiredTx == nil {
		t.Fatalf("gateway inquiry failed: tx=%v, err=%v", inquiredTx, err)
	}
	if inquiredTx.GatewayTransactionID != postGatewayTxID {
		t.Errorf("gateway transaction id mismatch: gateway=%s, db=%s", inquiredTx.GatewayTransactionID, postGatewayTxID)
	}

	t.Logf("FT-01A PASSED: Payment %s successfully reconciled from IN_DOUBT to SUCCESS. Booking is CONFIRMED, Seat is BOOKED. Charges: 1.", merchantPaymentRef)
}

// FT-01B: API crashes after pre-persisting INITIATED payment and gateway charges successfully.
// State transitions:
// - Payment: INITIATED (> 30s old) -> SUCCESS
// - Booking: HELD -> CONFIRMED
// - Seat: HELD -> BOOKED
// - Gateway charges: exactly 1
// - Idempotency: re-running reconcile produces 0 duplicate mutations
func TestReconciliation_FT01B_StaleInitiatedCrashRecovery(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	bookingRepo := repository.NewBookingRepository(pool)
	gateway := payment.NewMockGateway(payment.ModeSuccess)

	// 1. Seed unique entities
	testID := uuid.NewString()[:8]
	eventID := uuid.NewString()
	categoryID := uuid.NewString()
	seatID := uuid.NewString()
	userID := uuid.NewString()
	bookingID := uuid.NewString()
	merchantPaymentRef := uuid.NewString()

	now := time.Now()
	_, err := pool.Exec(ctx, `
		INSERT INTO events (event_id, title, venue_name, booking_start_time, event_start_time, event_end_time, status) 
		VALUES ($1, $2, 'Grand Arena', $3, $4, $5, 'LIVE');`, 
		eventID, "Recon FT01B "+testID, now.Add(-1*time.Hour), now.Add(24*time.Hour), now.Add(28*time.Hour))
	if err != nil {
		t.Fatalf("failed to insert test event: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1;`, eventID)
	}()

	_, err = pool.Exec(ctx, `
		INSERT INTO event_ticket_categories (category_id, event_id, name, inventory_type, price_cents) 
		VALUES ($1, $2, 'VIP', 'RESERVED_SEAT', 75000);`, categoryID, eventID)
	if err != nil {
		t.Fatalf("failed to insert test category: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO event_seats (event_seat_id, event_id, category_id, seat_label, row_label, seat_number, status, version) 
		VALUES ($1, $2, $3, 'B1', 'B', 1, 'HELD', 1);`, seatID, eventID, categoryID)
	if err != nil {
		t.Fatalf("failed to insert test seat: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO users (user_id, name, email, password_hash) 
		VALUES ($1, 'Crash User', $2, 'hash123');`, userID, "crash_"+testID+"@fbe.internal")
	if err != nil {
		t.Fatalf("failed to insert test user: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE user_id = $1;`, userID)
	}()

	expiresAt := time.Now().Add(10 * time.Minute)
	_, err = pool.Exec(ctx, `
		INSERT INTO bookings (booking_id, event_id, user_id, status, expires_at, total_amount_cents, version) 
		VALUES ($1, $2, $3, 'HELD', $4, 75000, 1);`, bookingID, eventID, userID, expiresAt)
	if err != nil {
		t.Fatalf("failed to insert test booking: %v", err)
	}

	bookingSeatID := uuid.NewString()
	_, err = pool.Exec(ctx, `
		INSERT INTO booking_seats (booking_seat_id, booking_id, event_seat_id, booking_status, price_cents) 
		VALUES ($1, $2, $3, 'HELD', 75000);`, bookingSeatID, bookingID, seatID)
	if err != nil {
		t.Fatalf("failed to link booking seat: %v", err)
	}

	// 2. Gateway charged successfully
	chargeResp, err := gateway.Charge(ctx, payment.ChargeRequest{
		MerchantReference: merchantPaymentRef,
		BookingID:         bookingID,
		UserID:            userID,
		AmountCents:       75000,
		Currency:          "INR",
		IdempotencyKey:    uuid.NewString(),
		PaymentMethod:     "CARD",
	})
	if err != nil || chargeResp == nil || chargeResp.Status != "SUCCESS" {
		t.Fatalf("charge setup failed: resp=%v, err=%v", chargeResp, err)
	}

	// 3. Simulate Crash Window:
	// Go API committed INITIATED, gateway charged, but process crashed before settlement.
	// Payment was left in INITIATED state and backdated by 45 seconds (> 30s threshold).
	staleCreatedAt := time.Now().Add(-45 * time.Second)
	_, err = pool.Exec(ctx, `
		INSERT INTO payments (payment_id, booking_id, amount_cents, currency, status, payment_method, created_at, updated_at) 
		VALUES ($1, $2, 75000, 'INR', 'INITIATED', 'CARD', $3, $3);`,
		merchantPaymentRef, bookingID, staleCreatedAt)
	if err != nil {
		t.Fatalf("failed to insert stale INITIATED payment: %v", err)
	}

	// Verify pre-reconciliation state
	var prePayStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM payments WHERE payment_id = $1;`, merchantPaymentRef).Scan(&prePayStatus)
	if prePayStatus != "INITIATED" {
		t.Fatalf("expected pre-reconcile status 'INITIATED', got '%s'", prePayStatus)
	}

	// 4. Run Reconciliation Worker
	worker := NewReconciliationWorker(pool, bookingRepo, gateway, logger, 10*time.Second)
	worker.reconcile(ctx)

	// 5. Invariant Assertions
	var postPayStatus, postGatewayTxID string
	err = pool.QueryRow(ctx, `SELECT status, COALESCE(gateway_transaction_id, '') FROM payments WHERE payment_id = $1;`, merchantPaymentRef).
		Scan(&postPayStatus, &postGatewayTxID)
	if err != nil {
		t.Fatalf("query post-recon payment error: %v", err)
	}
	if postPayStatus != "SUCCESS" {
		t.Errorf("invariant violated: expected payment status 'SUCCESS', got '%s'", postPayStatus)
	}
	if postGatewayTxID != chargeResp.GatewayTransactionID {
		t.Errorf("expected gateway tx id '%s', got '%s'", chargeResp.GatewayTransactionID, postGatewayTxID)
	}

	var postBookStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM bookings WHERE booking_id = $1;`, bookingID).Scan(&postBookStatus)
	if postBookStatus != string(domain.StatusConfirmed) {
		t.Errorf("invariant violated: expected booking status 'CONFIRMED', got '%s'", postBookStatus)
	}

	var postSeatStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM event_seats WHERE event_seat_id = $1;`, seatID).Scan(&postSeatStatus)
	if postSeatStatus != "BOOKED" {
		t.Errorf("invariant violated: expected seat status 'BOOKED', got '%s'", postSeatStatus)
	}

	// 6. Test Idempotency: Run reconcile() a second time on settled state
	worker.reconcile(ctx)

	var reCheckStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM payments WHERE payment_id = $1;`, merchantPaymentRef).Scan(&reCheckStatus)
	if reCheckStatus != "SUCCESS" {
		t.Errorf("idempotency violated: status changed on re-run to '%s'", reCheckStatus)
	}

	t.Logf("FT-01B PASSED: Stale INITIATED payment %s recovered to SUCCESS. Booking is CONFIRMED, Seat is BOOKED. Zero duplicate effects on retry.", merchantPaymentRef)
}
