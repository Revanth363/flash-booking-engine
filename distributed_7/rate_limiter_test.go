package distributed_test

import (
	"context"
	"testing"
	"time"

	"flash-booking-engine/distributed_7"

	"github.com/redis/go-redis/v9"
)

func TestRedisRateLimiter(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skip("skipping redis rate limiter test: local redis container not reachable")
	}

	limiter, err := distributed.NewRedisRateLimiter(ctx, client, 5, 2)
	if err != nil {
		t.Fatalf("failed to create redis rate limiter: %v", err)
	}

	userID := "test-user-rate-limit-001"

	for i := 1; i <= 5; i++ {
		allowed, err := limiter.Allow(ctx, userID)
		if err != nil {
			t.Fatalf("iteration %d: unexpected error: %v", i, err)
		}
		if !allowed {
			t.Fatalf("iteration %d: expected request to be allowed within limit 5", i)
		}
	}

	allowed, err := limiter.Allow(ctx, userID)
	if err != nil {
		t.Fatalf("unexpected error on 6th request: %v", err)
	}
	if allowed {
		t.Fatal("expected 6th request to be BLOCKED (rate limit exceeded)")
	}

	time.Sleep(2100 * time.Millisecond)

	allowedAfterReset, err := limiter.Allow(ctx, userID)
	if err != nil {
		t.Fatalf("unexpected error after window reset: %v", err)
	}
	if !allowedAfterReset {
		t.Fatal("expected request to be allowed after 2-second rate limit window reset")
	}
}
