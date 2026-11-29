package distributed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"flash-booking-engine/metrics_8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// SeatItem represents public seat map availability details.
type SeatItem struct {
	SeatID     string `json:"seat_id"`
	SeatLabel  string `json:"seat_label"`
	RowLabel   string `json:"row_label"`
	SeatNumber int    `json:"seat_number"`
	Status     string `json:"status"` // AVAILABLE, HELD, BOOKED
	PriceCents int64  `json:"price_cents"`
}

// EventSeatMap represents the complete seat map for an event.
type EventSeatMap struct {
	EventID   string     `json:"event_id"`
	Seats     []SeatItem `json:"seats"`
	UpdatedAt time.Time  `json:"updated_at"`
}

// SeatMapCache implements Cache-Aside with Singleflight and TTL Jitter (ADR-05).
type SeatMapCache struct {
	pool        *pgxpool.Pool
	redis       *redis.Client
	sfGroup     singleflight.Group
	baseTTL     time.Duration
	jitter      time.Duration
	fetchLoader func(ctx context.Context, eventID string) (*EventSeatMap, error)
}

func NewSeatMapCache(pool *pgxpool.Pool, redisClient *redis.Client, baseTTL time.Duration, jitter time.Duration) *SeatMapCache {
	c := &SeatMapCache{
		pool:    pool,
		redis:   redisClient,
		baseTTL: baseTTL,
		jitter:  jitter,
	}
	c.fetchLoader = c.fetchFromDB
	return c
}

// GetSeatMap retrieves the seat map from Redis, falling back to PostgreSQL via Singleflight.
func (c *SeatMapCache) GetSeatMap(ctx context.Context, eventID string) (*EventSeatMap, error) {
	cacheKey := fmt.Sprintf("event:seats:%s", eventID)

	// 1. Try reading from Redis
	if c.redis != nil {
		val, err := c.redis.Get(ctx, cacheKey).Result()
		if err == nil {
			var seatMap EventSeatMap
			if err := json.Unmarshal([]byte(val), &seatMap); err == nil {
				metrics.SeatCacheRequestsTotal.WithLabelValues("hit").Inc()
				return &seatMap, nil
			}
		} else if !errors.Is(err, redis.Nil) {
			// Redis read error (e.g. timeout) - proceed to DB fallback
		}
	}

	metrics.SeatCacheRequestsTotal.WithLabelValues("miss").Inc()

	// 2. Cache Miss: Execute DB fetch wrapped in singleflight to prevent Thundering Herd (ADR-05)
	res, err, _ := c.sfGroup.Do(cacheKey, func() (interface{}, error) {
		// Double-check Redis inside singleflight closure in case a preceding caller just populated it
		if c.redis != nil {
			val, err := c.redis.Get(ctx, cacheKey).Result()
			if err == nil {
				var seatMap EventSeatMap
				if err := json.Unmarshal([]byte(val), &seatMap); err == nil {
					return &seatMap, nil
				}
			}
		}

		seatMap, err := c.fetchLoader(ctx, eventID)
		if err != nil {
			return nil, err
		}

		// 3. Cache the fetched seat map in Redis with jittered TTL (ADR-05)
		if c.redis != nil {
			payload, err := json.Marshal(seatMap)
			if err == nil {
				ttl := c.calculateJitterTTL()
				_ = c.redis.Set(ctx, cacheKey, payload, ttl).Err()
			}
		}

		return seatMap, nil
	})

	if err != nil {
		return nil, err
	}

	return res.(*EventSeatMap), nil
}

// Invalidate forces cache invalidation when seats change state.
func (c *SeatMapCache) Invalidate(ctx context.Context, eventID string) error {
	if c.redis == nil {
		return nil
	}
	cacheKey := fmt.Sprintf("event:seats:%s", eventID)
	return c.redis.Del(ctx, cacheKey).Err()
}

func (c *SeatMapCache) fetchFromDB(ctx context.Context, eventID string) (*EventSeatMap, error) {
	query := `
		SELECT s.event_seat_id, s.seat_label, s.row_label, s.seat_number, s.status, c.price_cents
		FROM event_seats s
		JOIN event_ticket_categories c ON s.category_id = c.category_id
		WHERE s.event_id = $1
		ORDER BY s.row_label, s.seat_number ASC;
	`
	rows, err := c.pool.Query(ctx, query, eventID)
	if err != nil {
		return nil, fmt.Errorf("query seats from db: %w", err)
	}
	defer rows.Close()

	seats := make([]SeatItem, 0, 64)
	for rows.Next() {
		var s SeatItem
		if err := rows.Scan(&s.SeatID, &s.SeatLabel, &s.RowLabel, &s.SeatNumber, &s.Status, &s.PriceCents); err != nil {
			return nil, fmt.Errorf("scan seat item: %w", err)
		}
		seats = append(seats, s)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate seat rows: %w", err)
	}

	if len(seats) == 0 {
		return nil, pgx.ErrNoRows
	}

	return &EventSeatMap{
		EventID:   eventID,
		Seats:     seats,
		UpdatedAt: time.Now().UTC(),
	}, nil
}

func (c *SeatMapCache) calculateJitterTTL() time.Duration {
	if c.jitter <= 0 {
		return c.baseTTL
	}
	randomJitter := time.Duration(rand.Int63n(int64(c.jitter)))
	return c.baseTTL + randomJitter
}

// SetFetchLoaderForTest allows injection of mock database loader for deterministic testing.
func (c *SeatMapCache) SetFetchLoaderForTest(loader func(ctx context.Context, eventID string) (*EventSeatMap, error)) {
	c.fetchLoader = loader
}
