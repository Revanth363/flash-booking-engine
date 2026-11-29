package distributed_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"flash-booking-engine/distributed_7"

	"github.com/redis/go-redis/v9"
)

func TestSeatMapCache_RedisHitAndInvalidation(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skip("skipping seat cache test: redis container not reachable")
	}

	cache := distributed.NewSeatMapCache(nil, client, 5*time.Second, 1*time.Second)

	testEventID := "test-event-uuid-001"
	cacheKey := "event:seats:" + testEventID

	// Seed cache directly to verify Redis hit path
	testPayload := `{"event_id":"test-event-uuid-001","seats":[{"seat_id":"s1","seat_label":"A1","row_label":"A","seat_number":1,"status":"AVAILABLE","price_cents":1500000}],"updated_at":"2026-11-27T10:00:00Z"}`
	if err := client.Set(ctx, cacheKey, testPayload, 5*time.Second).Err(); err != nil {
		t.Fatalf("failed to seed redis cache: %v", err)
	}

	seatMap, err := cache.GetSeatMap(ctx, testEventID)
	if err != nil {
		t.Fatalf("unexpected error getting seat map: %v", err)
	}

	if len(seatMap.Seats) != 1 || seatMap.Seats[0].SeatLabel != "A1" {
		t.Fatalf("unexpected seat map content: %+v", seatMap)
	}

	// Invalidate cache
	if err := cache.Invalidate(ctx, testEventID); err != nil {
		t.Fatalf("failed to invalidate cache: %v", err)
	}

	// Verify key is gone from Redis
	exists, err := client.Exists(ctx, cacheKey).Result()
	if err != nil {
		t.Fatalf("redis exists query failed: %v", err)
	}
	if exists != 0 {
		t.Fatalf("expected key %s to be evicted after invalidation", cacheKey)
	}
}

func TestSeatMapCache_SingleflightStampedePrevention(t *testing.T) {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Skip("skipping test: redis container not reachable")
	}

	cache := distributed.NewSeatMapCache(nil, client, 5*time.Second, 1*time.Second)

	testEventID := "test-event-stampede-999"
	cacheKey := "event:seats:" + testEventID
	_ = client.Del(ctx, cacheKey).Err() // Ensure cache miss

	var dbQueryCount int32

	// Custom loader simulating a slow database query (100ms)
	cache.SetFetchLoaderForTest(func(ctx context.Context, eventID string) (*distributed.EventSeatMap, error) {
		time.Sleep(100 * time.Millisecond) // Simulates heavy SQL query under load
		atomic.AddInt32(&dbQueryCount, 1)
		return &distributed.EventSeatMap{
			EventID: eventID,
			Seats: []distributed.SeatItem{
				{SeatID: "s-stampede-1", SeatLabel: "VIP-1", RowLabel: "VIP", SeatNumber: 1, Status: "AVAILABLE", PriceCents: 1500000},
			},
			UpdatedAt: time.Now().UTC(),
		}, nil
	})

	const concurrentCallers = 100
	var wg sync.WaitGroup
	wg.Add(concurrentCallers)

	startBarrier := make(chan struct{})

	for i := 0; i < concurrentCallers; i++ {
		go func() {
			defer wg.Done()
			<-startBarrier // Synchronize all goroutines to hit at the exact same instant

			seatMap, err := cache.GetSeatMap(context.Background(), testEventID)
			if err != nil {
				t.Errorf("unexpected error from GetSeatMap: %v", err)
				return
			}
			if len(seatMap.Seats) != 1 || seatMap.Seats[0].SeatLabel != "VIP-1" {
				t.Errorf("corrupted seat map returned: %+v", seatMap)
			}
		}()
	}

	// Release all 100 callers simultaneously
	close(startBarrier)
	wg.Wait()

	// Assertions:
	// Under 100 simultaneous cache misses, Singleflight MUST ensure exactly 1 database fetch.
	finalDBHits := atomic.LoadInt32(&dbQueryCount)
	if finalDBHits != 1 {
		t.Fatalf("Cache Stampede detected! Expected exactly 1 DB query, but %d queries hit the DB", finalDBHits)
	}

	// Verify the result is now cached in Redis
	exists, err := client.Exists(ctx, cacheKey).Result()
	if err != nil || exists == 0 {
		t.Fatalf("expected seat map to be populated in Redis cache after singleflight call")
	}

	_ = client.Del(ctx, cacheKey).Err()
}

