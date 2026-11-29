package distributed_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"flash-booking-engine/distributed_7"

	"github.com/redis/go-redis/v9"
)

func TestRateLimiterMiddleware(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skip("skipping middleware test: redis container not reachable")
	}

	// Limit to 3 requests per 2 seconds
	limiter, err := distributed.NewRedisRateLimiter(ctx, client, 3, 2)
	if err != nil {
		t.Fatalf("failed to create rate limiter: %v", err)
	}

	handler := distributed.RateLimiterMiddleware(limiter, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	}))

	reqIP := "192.168.1.100:12345"

	// 1st, 2nd, 3rd requests should succeed
	for i := 1; i <= 3; i++ {
		req := httptest.NewRequest("GET", "/api/v1/events", nil)
		req.RemoteAddr = reqIP
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: expected status 200, got %d", i, rec.Code)
		}
	}

	// 4th request should be rejected with 429
	req := httptest.NewRequest("GET", "/api/v1/events", nil)
	req.RemoteAddr = reqIP
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("request 4: expected status 429, got %d", rec.Code)
	}
}
