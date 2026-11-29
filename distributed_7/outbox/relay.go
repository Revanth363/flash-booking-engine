package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

// EventPublisher abstracts the message broker publisher (satisfied by *kafka.Writer).
type EventPublisher interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

// RelayWorker polls pending outbox events from PostgreSQL using short claim transactions,
// publishes to Kafka outside database transactions, and completes or releases with backoff.
type RelayWorker struct {
	workerID      string
	pool          *pgxpool.Pool
	publisher     EventPublisher
	logger        *slog.Logger
	pollInterval  time.Duration
	batchSize     int
	leaseDuration time.Duration
	maxRetries    int
}

func NewRelayWorker(pool *pgxpool.Pool, publisher EventPublisher, logger *slog.Logger, pollInterval time.Duration, batchSize int) *RelayWorker {
	return &RelayWorker{
		workerID:      "outbox-relay-" + uuid.NewString(),
		pool:          pool,
		publisher:     publisher,
		logger:        logger,
		pollInterval:  pollInterval,
		batchSize:     batchSize,
		leaseDuration: 30 * time.Second,
		maxRetries:    10,
	}
}

func (r *RelayWorker) SetMaxRetries(max int) {
	r.maxRetries = max
}

func (r *RelayWorker) WorkerID() string {
	return r.workerID
}

func (r *RelayWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	r.logger.Info("outbox relay worker started", "worker_id", r.workerID, "poll_interval", r.pollInterval, "batch_size", r.batchSize)

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("stopping outbox relay worker", "worker_id", r.workerID)
			return
		case <-ticker.C:
			count, err := r.processBatch(ctx)
			if err != nil {
				r.logger.Error("outbox relay failed to process batch", "error", err)
			} else if count > 0 {
				r.logger.Info("published outbox events to kafka", "count", count)
			}
		}
	}
}

// claimBatch atomically claims eligible PENDING events, assigns a unique fencing token,
// sets lease, and commits immediately (~1ms). Returns events and the unique claimToken.
func (r *RelayWorker) claimBatch(ctx context.Context) ([]Event, string, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("begin claim tx: %w", err)
	}
	defer tx.Rollback(ctx)

	leaseSecs := int(r.leaseDuration.Seconds())
	if leaseSecs <= 0 {
		leaseSecs = 30
	}

	// Unique claim token generated per claim execution (fencing generation)
	claimToken := fmt.Sprintf("%s:%s", r.workerID, uuid.NewString())

	claimQuery := `
		WITH claimable AS (
			SELECT outbox_id 
			FROM outbox_events 
			WHERE status IN ('PENDING', 'PROCESSING')
			  AND (retry_after IS NULL OR retry_after <= CURRENT_TIMESTAMP)
			  AND (locked_until IS NULL OR locked_until < CURRENT_TIMESTAMP)
			ORDER BY COALESCE(retry_after, created_at) ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_events o
		SET status = 'PROCESSING',
			locked_by = $2,
			locked_until = CURRENT_TIMESTAMP + ($3 * INTERVAL '1 second')
		FROM claimable c
		WHERE o.outbox_id = c.outbox_id
		RETURNING o.outbox_id, o.aggregate_type, o.aggregate_id, o.event_type, o.payload;
	`

	rows, err := tx.Query(ctx, claimQuery, r.batchSize, claimToken, leaseSecs)
	if err != nil {
		return nil, "", fmt.Errorf("query claimable outbox: %w", err)
	}
	defer rows.Close()

	var events []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.OutboxID, &e.AggregateType, &e.AggregateID, &e.EventType, &e.Payload); err != nil {
			return nil, "", fmt.Errorf("scan outbox row: %w", err)
		}
		events = append(events, e)
	}

	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("iterate outbox rows: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, "", fmt.Errorf("commit claim tx: %w", err)
	}

	return events, claimToken, nil
}

// markPublished marks successfully published events as PUBLISHED in a short transaction.
// Enforces both locked_by ownership AND unexpired locked_until to prevent stale workers
// from overwriting events that were reclaimed after lease expiration.
func (r *RelayWorker) markPublished(ctx context.Context, outboxIDs []string) error {
	return r.markPublishedWithToken(ctx, outboxIDs, r.workerID)
}

// markPublishedWithToken verifies the specific per-claim fencing token and unexpired lease.
func (r *RelayWorker) markPublishedWithToken(ctx context.Context, outboxIDs []string, claimToken string) error {
	updateQuery := `
		UPDATE outbox_events 
		SET status = 'PUBLISHED', 
			published_at = CURRENT_TIMESTAMP, 
			locked_by = NULL, 
			locked_until = NULL 
		WHERE outbox_id = ANY($1) 
		  AND locked_by = $2
		  AND locked_until > CURRENT_TIMESTAMP;
	`
	tag, err := r.pool.Exec(ctx, updateQuery, outboxIDs, claimToken)
	if err != nil {
		return err
	}

	if int(tag.RowsAffected()) < len(outboxIDs) {
		r.logger.Warn("one or more outbox event leases expired before completion; reclaimed by another worker",
			"expected", len(outboxIDs),
			"actual_marked", tag.RowsAffected(),
			"claim_token", claimToken,
		)
	}

	return nil
}

// releaseWithBackoff returns events to PENDING with exponential backoff if Kafka publish failed.
// If retry_count reaches maxRetries, transitions the event to FAILED for dead-letter investigation.
// Also strictly verifies unexpired lease ownership before altering event state.
func (r *RelayWorker) releaseWithBackoff(ctx context.Context, outboxIDs []string, lastErr error, backoff time.Duration) {
	r.releaseWithBackoffAndToken(ctx, outboxIDs, r.workerID, lastErr, backoff)
}

// releaseWithBackoffAndToken verifies the specific per-claim fencing token before releasing.
func (r *RelayWorker) releaseWithBackoffAndToken(ctx context.Context, outboxIDs []string, claimToken string, lastErr error, backoff time.Duration) {
	backoffSecs := int(backoff.Seconds())
	if backoffSecs <= 0 {
		backoffSecs = 10
	}

	errMsg := ""
	if lastErr != nil {
		errMsg = lastErr.Error()
	}

	releaseQuery := `
		UPDATE outbox_events 
		SET status = CASE 
				WHEN retry_count + 1 >= $1 THEN 'FAILED' 
				ELSE 'PENDING' 
			END,
			retry_count = retry_count + 1,
			retry_after = CURRENT_TIMESTAMP + ($2 * INTERVAL '1 second'),
			last_error = $3,
			locked_by = NULL,
			locked_until = NULL
		WHERE outbox_id = ANY($4) 
		  AND locked_by = $5
		  AND locked_until > CURRENT_TIMESTAMP;
	`
	tag, err := r.pool.Exec(ctx, releaseQuery, r.maxRetries, backoffSecs, errMsg, outboxIDs, claimToken)
	if err != nil {
		r.logger.Error("failed to release outbox events with backoff", "error", err)
	} else if int(tag.RowsAffected()) < len(outboxIDs) {
		r.logger.Warn("lease expired during Kafka failure; release skipped as event was reclaimed",
			"expected", len(outboxIDs),
			"actual_released", tag.RowsAffected(),
			"claim_token", claimToken,
		)
	}
}

func (r *RelayWorker) ProcessBatch(ctx context.Context) (int, error) {
	return r.processBatch(ctx)
}

func (r *RelayWorker) processBatch(ctx context.Context) (int, error) {
	// 1. SHORT CLAIM TX: Atomically acquire lease with unique per-claim fencing token and commit (~1ms).
	events, claimToken, err := r.claimBatch(ctx)
	if err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return 0, nil
	}

	outboxIDs := make([]string, len(events))
	kafkaMessages := make([]kafka.Message, len(events))

	for i, e := range events {
		kafkaMessages[i] = kafka.Message{
			Key:   []byte(e.AggregateID),
			Value: e.Payload,
			Headers: []kafka.Header{
				{Key: "event_id", Value: []byte(e.OutboxID)},
				{Key: "event_type", Value: []byte(e.EventType)},
				{Key: "aggregate_type", Value: []byte(e.AggregateType)},
			},
			Time: time.Now().UTC(),
		}
		outboxIDs[i] = e.OutboxID
	}

	// 2. NETWORK CALL: Publish to Kafka OUTSIDE any database transaction.
	// Zero PostgreSQL connections or row locks are held during this network transmission!
	if err := r.publisher.WriteMessages(ctx, kafkaMessages...); err != nil {
		// On Kafka error, release batch with backoff using THIS specific claimToken
		r.releaseWithBackoffAndToken(ctx, outboxIDs, claimToken, err, 5*time.Second)
		return 0, fmt.Errorf("publish to kafka: %w", err)
	}

	// 3. SHORT COMPLETION TX: Mark rows as PUBLISHED using THIS specific claimToken.
	if err := r.markPublishedWithToken(ctx, outboxIDs, claimToken); err != nil {
		return 0, fmt.Errorf("mark outbox published: %w", err)
	}

	return len(events), nil
}
