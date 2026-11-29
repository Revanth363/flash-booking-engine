package outbox

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"flash-booking-engine/database_3"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
)

// mockPublisher simulates Kafka success or outage
type mockPublisher struct {
	shouldFail bool
	published  []kafka.Message
}

func (m *mockPublisher) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	if m.shouldFail {
		return errors.New("kafka broker connection refused (simulated outage)")
	}
	m.published = append(m.published, msgs...)
	return nil
}

func getTestPool(t *testing.T) *pgxpool.Pool {
	_ = godotenv.Load("../../.env")
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("skipping outbox test: DATABASE_URL not set")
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

func TestOutboxRelay_KafkaFailureAndRecovery(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	// Step 1: Insert a PENDING outbox event directly in DB
	testBookingID := uuid.NewString()
	testPayload := map[string]interface{}{
		"booking_id": testBookingID,
		"status":     "CONFIRMED",
		"seat_id":    "seat-vip-101",
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("failed to begin tx: %v", err)
	}
	defer tx.Rollback(ctx)

	err = Store(ctx, tx, "BOOKING", testBookingID, "BookingConfirmed", testPayload)
	if err != nil {
		t.Fatalf("failed to store outbox event: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("failed to commit outbox event: %v", err)
	}

	// Verify the event is in PostgreSQL with status 'PENDING'
	var status string
	var outboxID string
	queryStatus := `SELECT outbox_id, status FROM outbox_events WHERE aggregate_id = $1 AND status = 'PENDING'`
	err = pool.QueryRow(ctx, queryStatus, testBookingID).Scan(&outboxID, &status)
	if err != nil {
		t.Fatalf("failed to query inserted outbox event: %v", err)
	}
	if status != "PENDING" {
		t.Fatalf("expected initial status PENDING, got %s", status)
	}

	// Step 2: Run RelayWorker with FAILING Kafka publisher (simulating outage)
	failingPub := &mockPublisher{shouldFail: true}
	relayWithFailure := NewRelayWorker(pool, failingPub, logger, 1*time.Second, 10)

	_, err = relayWithFailure.processBatch(ctx)
	if err == nil {
		t.Fatalf("expected relay to return error when Kafka is down, got nil")
	}

	// Step 3: Verify the event is STILL 'PENDING' in DB (Not lost! Zero delete on fail)
	err = pool.QueryRow(ctx, `SELECT status FROM outbox_events WHERE outbox_id = $1`, outboxID).Scan(&status)
	if err != nil {
		t.Fatalf("failed to query outbox event after failure: %v", err)
	}
	if status != "PENDING" {
		t.Fatalf("expected status to remain PENDING during Kafka outage, got %s", status)
	}

	// Step 4: Kafka recovers! Run RelayWorker with WORKING publisher
	// Reset retry_after so recovery worker claims it immediately without waiting for backoff
	_, _ = pool.Exec(ctx, `UPDATE outbox_events SET retry_after = NULL WHERE outbox_id = $1`, outboxID)

	recoveringPub := &mockPublisher{shouldFail: false}
	relayRecovered := NewRelayWorker(pool, recoveringPub, logger, 1*time.Second, 10)

	count, err := relayRecovered.processBatch(ctx)
	if err != nil {
		t.Fatalf("expected successful batch after Kafka recovery, got error: %v", err)
	}
	if count < 1 {
		t.Fatalf("expected at least 1 event published, got %d", count)
	}

	// Step 5: Verify the event in PostgreSQL transitioned to 'PUBLISHED' with published_at timestamp
	var publishedAt *time.Time
	err = pool.QueryRow(ctx, `SELECT status, published_at FROM outbox_events WHERE outbox_id = $1`, outboxID).Scan(&status, &publishedAt)
	if err != nil {
		t.Fatalf("failed to query outbox event after recovery: %v", err)
	}

	if status != "PUBLISHED" {
		t.Fatalf("expected status to be PUBLISHED, got %s", status)
	}
	if publishedAt == nil {
		t.Fatalf("expected published_at timestamp to be set, got nil")
	}

	// Step 6: Verify Kafka publisher received the exact message with partition key
	foundInKafka := false
	for _, msg := range recoveringPub.published {
		if string(msg.Key) == testBookingID {
			foundInKafka = true
			break
		}
	}
	if !foundInKafka {
		t.Fatalf("expected Kafka message with key %s, but was not found in published messages", testBookingID)
	}

	// Clean up test event
	_, _ = pool.Exec(ctx, `DELETE FROM outbox_events WHERE outbox_id = $1`, outboxID)
}
