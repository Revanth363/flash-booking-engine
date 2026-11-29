package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

// EventHandler defines the business logic to process a domain message.
type EventHandler func(ctx context.Context, tx pgx.Tx, eventType string, payload []byte) error

// InboxConsumer consumes messages from Kafka and guarantees effectively-once processing using the Inbox pattern.
type InboxConsumer struct {
	reader       *kafka.Reader
	pool         *pgxpool.Pool
	logger       *slog.Logger
	consumerName string
	handler      EventHandler
}

func NewInboxConsumer(brokers []string, topic string, groupID string, pool *pgxpool.Pool, logger *slog.Logger, consumerName string, handler EventHandler) *InboxConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       10e3, // 10KB
		MaxBytes:       10e6, // 10MB
		CommitInterval: 1 * time.Second,
	})

	return &InboxConsumer{
		reader:       reader,
		pool:         pool,
		logger:       logger,
		consumerName: consumerName,
		handler:      handler,
	}
}

func (c *InboxConsumer) Start(ctx context.Context) {
	c.logger.Info("inbox consumer started", "consumer", c.consumerName)

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				c.logger.Info("stopping inbox consumer")
				_ = c.reader.Close()
				return
			}
			c.logger.Error("failed to fetch kafka message", "error", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		if err := c.processMessage(ctx, msg); err != nil {
			c.logger.Error("failed to process kafka message, will retry", "offset", msg.Offset, "error", err)
			continue
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("failed to commit kafka offset", "offset", msg.Offset, "error", err)
		}
	}
}

func (c *InboxConsumer) ProcessMessage(ctx context.Context, msg kafka.Message) error {
	return c.processMessage(ctx, msg)
}

func (c *InboxConsumer) processMessage(ctx context.Context, msg kafka.Message) error {
	var eventID string
	var eventType string

	for _, h := range msg.Headers {
		if h.Key == "event_id" {
			eventID = string(h.Value)
		} else if h.Key == "event_type" {
			eventType = string(h.Value)
		}
	}

	if eventID == "" {
		eventID = uuid.NewString()
	}

	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx for inbox: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step 1: Idempotency deduplication check in inbox_events
	inboxID := uuid.NewString()
	insertInboxQuery := `
		INSERT INTO inbox_events (inbox_id, consumer_name, event_id, status, processed_at)
		VALUES ($1, $2, $3, 'PROCESSED', CURRENT_TIMESTAMP)
		ON CONFLICT (consumer_name, event_id) DO NOTHING;
	`
	cmdTag, err := tx.Exec(ctx, insertInboxQuery, inboxID, c.consumerName, eventID)
	if err != nil {
		return fmt.Errorf("insert into inbox_events: %w", err)
	}

	// If 0 rows affected, message was already processed (duplicate message discarded)
	if cmdTag.RowsAffected() == 0 {
		c.logger.Info("duplicate event ignored by inbox", "consumer", c.consumerName, "event_id", eventID)
		return nil
	}

	// Step 2: Execute domain handler within same ACID transaction
	if c.handler != nil {
		if err := c.handler(ctx, tx, eventType, msg.Value); err != nil {
			return fmt.Errorf("domain event handler: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit inbox transaction: %w", err)
	}

	c.logger.Info("event processed cleanly by inbox", "consumer", c.consumerName, "event_id", eventID, "event_type", eventType)
	return nil
}
