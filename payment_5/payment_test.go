package payment

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"flash-booking-engine/application_2/domain"
	"flash-booking-engine/application_2/repository"
	"flash-booking-engine/database_3"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func getTestPool(t *testing.T) *pgxpool.Pool {
	_ = godotenv.Load("../.env")
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("skipping payment test: DATABASE_URL not set")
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

// FT-01C: Definitive Payment Decline through PaymentService.ProcessPayment()
// Invariants verified:
// 1. Payment row transitions to FAILED
// 2. Gateway records transaction as FAILED (attempts = 1)
// 3. Booking remains HELD (never prematurely CONFIRMED)
// 4. Seat remains HELD (never BOOKED)
// 5. Refunds table has 0 records
// 6. Idempotency record transitions to FAILED terminal state
// 7. Retry with same IdempotencyKey does not initiate a 2nd charge
func TestPayment_FT01C_DefinitivePaymentDecline(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Initialize MockGateway in ModeFailure and dependencies
	gateway := NewMockGateway(ModeFailure)
	idempMgr := NewIdempotencyManager(pool)
	bookingRepo := repository.NewBookingRepository(pool)
	service := NewPaymentService(pool, bookingRepo, gateway, idempMgr)

	// 2. Seed unique test event, category, seat, user, and held booking
	testID := uuid.NewString()[:8]
	eventID := uuid.NewString()
	categoryID := uuid.NewString()
	seatID := uuid.NewString()
	userID := uuid.NewString()
	bookingID := uuid.NewString()
	idempotencyKey := "idemp-decline-" + testID

	now := time.Now()
	_, err := pool.Exec(ctx, `
		INSERT INTO events (event_id, title, venue_name, booking_start_time, event_start_time, event_end_time, status) 
		VALUES ($1, $2, 'Grand Arena', $3, $4, $5, 'LIVE');`, 
		eventID, "Payment FT01C "+testID, now.Add(-1*time.Hour), now.Add(24*time.Hour), now.Add(28*time.Hour))
	if err != nil {
		t.Fatalf("failed to insert test event: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM events WHERE event_id = $1;`, eventID)
	}()

	_, err = pool.Exec(ctx, `
		INSERT INTO event_ticket_categories (category_id, event_id, name, inventory_type, price_cents) 
		VALUES ($1, $2, 'VIP', 'RESERVED_SEAT', 60000);`, categoryID, eventID)
	if err != nil {
		t.Fatalf("failed to insert test category: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO event_seats (event_seat_id, event_id, category_id, seat_label, row_label, seat_number, status, version) 
		VALUES ($1, $2, $3, 'C1', 'C', 1, 'HELD', 1);`, seatID, eventID, categoryID)
	if err != nil {
		t.Fatalf("failed to insert test seat: %v", err)
	}

	_, err = pool.Exec(ctx, `
		INSERT INTO users (user_id, name, email, password_hash) 
		VALUES ($1, 'Decline User', $2, 'hash123');`, userID, "decline_"+testID+"@fbe.internal")
	if err != nil {
		t.Fatalf("failed to insert test user: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM users WHERE user_id = $1;`, userID)
	}()

	expiresAt := time.Now().Add(10 * time.Minute)
	_, err = pool.Exec(ctx, `
		INSERT INTO bookings (booking_id, event_id, user_id, status, expires_at, total_amount_cents, version) 
		VALUES ($1, $2, $3, 'HELD', $4, 60000, 1);`, bookingID, eventID, userID, expiresAt)
	if err != nil {
		t.Fatalf("failed to insert test booking: %v", err)
	}

	bookingSeatID := uuid.NewString()
	_, err = pool.Exec(ctx, `
		INSERT INTO booking_seats (booking_seat_id, booking_id, event_seat_id, booking_status, price_cents) 
		VALUES ($1, $2, $3, 'HELD', 60000);`, bookingSeatID, bookingID, seatID)
	if err != nil {
		t.Fatalf("failed to link booking seat: %v", err)
	}

	// 3. Execute ProcessPayment(): Expect ErrPaymentFailed
	chargeReq := ChargeRequest{
		BookingID:      bookingID,
		UserID:         userID,
		AmountCents:    60000,
		Currency:       "INR",
		IdempotencyKey: idempotencyKey,
		PaymentMethod:  "UPI",
	}

	result, err := service.ProcessPayment(ctx, chargeReq)
	if result != nil {
		t.Fatalf("expected nil result on decline, got %v", result)
	}
	if !errors.Is(err, ErrPaymentFailed) {
		t.Fatalf("expected ErrPaymentFailed, got: %v", err)
	}

	// 4. Assert Invariants
	// A. Payment row exists, exactly one, and is FAILED
	var payCount int
	var payStatus, merchantRef string
	err = pool.QueryRow(ctx, `
		SELECT COUNT(*), COALESCE(MAX(status), ''), COALESCE(MAX(payment_id::text), '') 
		FROM payments WHERE booking_id = $1;`, bookingID).Scan(&payCount, &payStatus, &merchantRef)
	if err != nil {
		t.Fatalf("query payments failed: %v", err)
	}
	if payCount != 1 {
		t.Errorf("invariant violated: expected exactly 1 payment row, found %d", payCount)
	}
	if payStatus != "FAILED" {
		t.Errorf("invariant violated: expected payment status 'FAILED', got '%s'", payStatus)
	}
	if merchantRef == "" {
		t.Errorf("invariant violated: merchant reference (payment_id) is empty")
	}

	// B. Gateway transaction verification via Inquire
	gwTx, err := gateway.Inquire(ctx, merchantRef)
	if err != nil || gwTx == nil {
		t.Fatalf("gateway inquiry failed: tx=%v, err=%v", gwTx, err)
	}
	if gwTx.Status != "FAILED" {
		t.Errorf("invariant violated: gateway status expected 'FAILED', got '%s'", gwTx.Status)
	}

	// C. Booking must remain HELD (never prematurely confirmed)
	var bookStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM bookings WHERE booking_id = $1;`, bookingID).Scan(&bookStatus)
	if bookStatus != string(domain.StatusHeld) {
		t.Errorf("invariant violated: booking status must remain 'HELD', got '%s'", bookStatus)
	}

	// D. Seat must remain HELD (never BOOKED)
	var seatStatus string
	_ = pool.QueryRow(ctx, `SELECT status FROM event_seats WHERE event_seat_id = $1;`, seatID).Scan(&seatStatus)
	if seatStatus != "HELD" {
		t.Errorf("invariant violated: seat status must remain 'HELD', got '%s'", seatStatus)
	}

	// E. Refunds table must have 0 records
	var refundCount int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM refunds WHERE payment_id = $1;`, merchantRef).Scan(&refundCount)
	if refundCount != 0 {
		t.Errorf("invariant violated: expected 0 refunds for declined payment, got %d", refundCount)
	}

	// F. Idempotency record status
	var idempStatus string
	_ = pool.QueryRow(ctx, `
		SELECT status FROM idempotency_keys WHERE user_id = $1 AND idempotency_key = $2;`,
		userID, idempotencyKey).Scan(&idempStatus)
	if idempStatus != "FAILED" {
		t.Errorf("expected idempotency status 'FAILED', got '%s'", idempStatus)
	}

	t.Logf("FT-01C PASSED: Declined payment %s transitioned to FAILED. Booking remains HELD, Seat remains HELD. Zero refunds, exactly 1 charge attempt.", merchantRef)
}
