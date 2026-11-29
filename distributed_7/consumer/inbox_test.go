package consumer

import (
	"context"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"flash-booking-engine/database_3"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
)

func getTestPool(t *testing.T) *pgxpool.Pool {
	_ = godotenv.Load("../../.env")
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("skipping inbox test: DATABASE_URL not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg := postgres.Config{
		URL:         dbURL,
		MaxConns:    2,
		MinConns:    1,
		MaxConnIdle: 1 * time.Minute,
		MaxConnLife: 5 * time.Minute,
	}

	pool, err := postgres.NewPool(ctx, cfg)
	if err != nil {
		t.Fatalf("failed to connect to db: %v", err)
	}
	return pool
}

func TestInboxConsumer_Deduplication(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	consumerName := "test-email-service"
	testEventID := uuid.NewString()
	testBookingID := uuid.NewString()

	// Track how many times our business handler is executed
	var handlerExecutionCount int32

	businessHandler := func(ctx context.Context, tx pgx.Tx, eventType string, payload []byte) error {
		atomic.AddInt32(&handlerExecutionCount, 1)
		return nil
	}

	consumer := &InboxConsumer{
		pool:         pool,
		logger:       logger,
		consumerName: consumerName,
		handler:      businessHandler,
	}

	kafkaMsg := kafka.Message{
		Key:   []byte(testBookingID),
		Value: []byte(`{"booking_id":"` + testBookingID + `","status":"CONFIRMED"}`),
		Headers: []kafka.Header{
			{Key: "event_id", Value: []byte(testEventID)},
			{Key: "event_type", Value: []byte("BookingConfirmed")},
		},
	}

	// Step 1: Deliver E101 for the first time
	err := consumer.processMessage(ctx, kafkaMsg)
	if err != nil {
		t.Fatalf("first delivery failed: %v", err)
	}

	// Assertions for First Delivery:
	// 1. Business handler must have executed exactly once
	if atomic.LoadInt32(&handlerExecutionCount) != 1 {
		t.Fatalf("expected handler to execute 1 time on first delivery, got %d", handlerExecutionCount)
	}

	// 2. Inbox table must contain exactly 1 entry for (consumer_name, event_id)
	var inboxCount int
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM inbox_events WHERE consumer_name = $1 AND event_id = $2`, consumerName, testEventID).Scan(&inboxCount)
	if err != nil {
		t.Fatalf("failed to query inbox_events: %v", err)
	}
	if inboxCount != 1 {
		t.Fatalf("expected 1 record in inbox_events, got %d", inboxCount)
	}

	// Step 2: Simulate duplicate delivery (Kafka at-least-once re-delivers the exact same message)
	err = consumer.processMessage(ctx, kafkaMsg)
	if err != nil {
		t.Fatalf("second delivery should succeed as a no-op, but got error: %v", err)
	}

	// Assertions for Duplicate Delivery:
	// 1. Business handler must NOT execute again (count must remain 1)
	if count := atomic.LoadInt32(&handlerExecutionCount); count != 1 {
		t.Fatalf("duplicate delivery violated idempotency! Handler executed %d times (expected 1)", count)
	}

	// 2. Inbox table must still have exactly 1 record
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM inbox_events WHERE consumer_name = $1 AND event_id = $2`, consumerName, testEventID).Scan(&inboxCount)
	if err != nil {
		t.Fatalf("failed to query inbox_events after duplicate: %v", err)
	}
	if inboxCount != 1 {
		t.Fatalf("expected 1 record in inbox_events after duplicate, got %d", inboxCount)
	}

	// Clean up test data
	_, _ = pool.Exec(ctx, `DELETE FROM inbox_events WHERE consumer_name = $1 AND event_id = $2`, consumerName, testEventID)
}
