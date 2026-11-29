package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"flash-booking-engine/distributed_7/outbox"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

// recordingPublisher records all messages published to Kafka
type recordingPublisher struct {
	messages []kafka.Message
}

func (p *recordingPublisher) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	p.messages = append(p.messages, msgs...)
	return nil
}

// TestOutboxToInbox_EndToEndCrashDuplicateDelivery:
// Simulates the classic at-least-once edge case:
// 1. Worker A claims outbox event and publishes to Kafka.
// 2. Worker A crashes before executing markPublished() -> DB outbox row remains PROCESSING.
// 3. Worker A's lease expires.
// 4. Worker B claims the event and publishes it again to Kafka (DUPLICATE MESSAGE GENERATED).
// 5. Worker B marks the event as PUBLISHED in PostgreSQL.
// 6. Inbox Consumer processes both Kafka messages.
//
// Invariant Assertions:
// 1. Broker received exactly 2 messages with identical event_id headers.
// 2. Outbox row in PostgreSQL reached status = 'PUBLISHED'.
// 3. Downstream Business Handler executed strictly ONCE (idempotency guarantee).
// 4. Exactly 1 record exists in inbox_events table.
// 5. Duplicate delivery is absorbed and acknowledged without throwing an error.
func TestOutboxToInbox_EndToEndCrashDuplicateDelivery(t *testing.T) {
	pool := getTestPool(t)
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	publisher := &recordingPublisher{}

	// Step 1: Create business event in PostgreSQL via Transactional Outbox
	testBookingID := uuid.NewString()
	testPayload := map[string]interface{}{
		"booking_id": testBookingID,
		"event_type": "BookingConfirmed",
		"amount_inr": 2500,
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin outbox tx error: %v", err)
	}
	defer tx.Rollback(ctx)

	err = outbox.Store(ctx, tx, "BOOKING", testBookingID, "BookingConfirmed", testPayload)
	if err != nil {
		t.Fatalf("store outbox event error: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit outbox tx error: %v", err)
	}

	var outboxID string
	err = pool.QueryRow(ctx, `SELECT outbox_id FROM outbox_events WHERE aggregate_id = $1`, testBookingID).Scan(&outboxID)
	if err != nil {
		t.Fatalf("query outbox event error: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM outbox_events WHERE outbox_id = $1`, outboxID)
	}()

	// Step 2: Worker A claims the event, publishes to Kafka, then CRASHES before markPublished()
	workerA := outbox.NewRelayWorker(pool, publisher, logger, 1*time.Second, 10)
	tokenA := fmt.Sprintf("%s:%s", workerA.WorkerID(), uuid.NewString())

	// Simulate Worker A's claim
	_, err = pool.Exec(ctx, `
		UPDATE outbox_events 
		SET status = 'PROCESSING', locked_by = $1, locked_until = CURRENT_TIMESTAMP + INTERVAL '30 seconds' 
		WHERE outbox_id = $2`,
		tokenA, outboxID)
	if err != nil {
		t.Fatalf("worker A claim error: %v", err)
	}

	// Worker A publishes to Kafka
	msg1 := kafka.Message{
		Key:   []byte(testBookingID),
		Value: []byte(fmt.Sprintf(`{"booking_id":"%s","status":"CONFIRMED"}`, testBookingID)),
		Headers: []kafka.Header{
			{Key: "event_id", Value: []byte(outboxID)},
			{Key: "event_type", Value: []byte("BookingConfirmed")},
		},
		Time: time.Now().UTC(),
	}
	_ = publisher.WriteMessages(ctx, msg1)

	// SIMULATED CRASH: Worker A dies here! markPublished() is NEVER called.
	// Outbox row in PostgreSQL remains in 'PROCESSING'.

	// Step 3: Advance time so Worker A's lease expires
	_, err = pool.Exec(ctx, `
		UPDATE outbox_events 
		SET locked_until = CURRENT_TIMESTAMP - INTERVAL '5 seconds' 
		WHERE outbox_id = $1`, outboxID)
	if err != nil {
		t.Fatalf("expire lease error: %v", err)
	}

	// Step 4: Worker B recovers the event, publishes to Kafka, and marks PUBLISHED
	workerB := outbox.NewRelayWorker(pool, publisher, logger, 1*time.Second, 10)
	count, err := workerB.ProcessBatch(ctx)
	if err != nil {
		t.Fatalf("worker B processBatch error: %v", err)
	}
	if count < 1 {
		t.Fatalf("expected Worker B to claim and publish at least 1 event, got %d", count)
	}

	// Step 5: Verify Broker state and PostgreSQL Outbox state
	// 5.1 Publisher must have received exactly 2 messages for this outbox event
	var matchingMessages []kafka.Message
	for _, msg := range publisher.messages {
		for _, h := range msg.Headers {
			if h.Key == "event_id" && string(h.Value) == outboxID {
				matchingMessages = append(matchingMessages, msg)
			}
		}
	}
	if len(matchingMessages) != 2 {
		t.Fatalf("expected Kafka to receive exactly 2 messages (due to crash recovery), got %d", len(matchingMessages))
	}

	// 5.2 Outbox row in PostgreSQL must now be 'PUBLISHED'
	var outboxStatus string
	var publishedAt *time.Time
	err = pool.QueryRow(ctx, `SELECT status, published_at FROM outbox_events WHERE outbox_id = $1`, outboxID).
		Scan(&outboxStatus, &publishedAt)
	if err != nil {
		t.Fatalf("query outbox status error: %v", err)
	}
	if outboxStatus != "PUBLISHED" {
		t.Errorf("expected outbox status 'PUBLISHED', got '%s'", outboxStatus)
	}
	if publishedAt == nil {
		t.Errorf("expected published_at timestamp to be set")
	}

	// Step 6: Inbox Consumer processes both duplicate deliveries sequentially
	consumerName := "inventory-sync-service"
	defer func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM inbox_events WHERE consumer_name = $1 AND event_id = $2`, consumerName, outboxID)
	}()

	var businessHandlerInvocations int32
	businessHandler := func(ctx context.Context, tx pgx.Tx, eventType string, payload []byte) error {
		atomic.AddInt32(&businessHandlerInvocations, 1)
		return nil
	}

	inboxConsumer := &InboxConsumer{
		pool:         pool,
		logger:       logger,
		consumerName: consumerName,
		handler:      businessHandler,
	}

	// Delivery 1 (from Worker A)
	err = inboxConsumer.ProcessMessage(ctx, matchingMessages[0])
	if err != nil {
		t.Fatalf("delivery 1 failed: %v", err)
	}

	// Delivery 2 (from Worker B - Duplicate delivery from crash republish)
	err = inboxConsumer.ProcessMessage(ctx, matchingMessages[1])
	if err != nil {
		t.Fatalf("delivery 2 (duplicate) should be acknowledged without error, got: %v", err)
	}

	// Step 7: Invariant Assertions on Inbox Consumer
	// 7.1 Business Handler must have executed strictly ONCE
	finalInvocations := atomic.LoadInt32(&businessHandlerInvocations)
	if finalInvocations != 1 {
		t.Errorf("INVARIANT VIOLATED: business handler executed %d times instead of exactly 1!", finalInvocations)
	}

	// 7.2 Exactly 1 row in inbox_events
	var inboxRows int
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM inbox_events WHERE consumer_name = $1 AND event_id = $2`,
		consumerName, outboxID).Scan(&inboxRows)
	if err != nil {
		t.Fatalf("query inbox count error: %v", err)
	}
	if inboxRows != 1 {
		t.Errorf("expected exactly 1 row in inbox_events, got %d", inboxRows)
	}

	t.Logf("PASS: End-to-end crash-recovery duplicate delivery verified. Kafka published twice, Outbox is PUBLISHED, Inbox handler executed strictly 1 time.")
}
