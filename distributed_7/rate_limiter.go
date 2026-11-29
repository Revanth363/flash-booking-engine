package distributed

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const tokenBucketLuaScript = `
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local current_time = tonumber(ARGV[2])
local window = tonumber(ARGV[3])

local current_count = redis.call('GET', key)
if current_count and tonumber(current_count) >= limit then
    return 0
else
    redis.call('INCRBY', key, 1)
    if not current_count then
        redis.call('EXPIRE', key, window)
    end
    return 1
end
`

type LocalFallbackLimiter struct {
	mu      sync.Mutex
	buckets map[string]*localBucket
	limit   int
	window  time.Duration
}

type localBucket struct {
	count     int
	resetTime time.Time
}

func newLocalFallback(limit int, window time.Duration) *LocalFallbackLimiter {
	return &LocalFallbackLimiter{
		buckets: make(map[string]*localBucket),
		limit:   limit,
		window:  window,
	}
}

func (l *LocalFallbackLimiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	b, exists := l.buckets[key]
	if !exists || now.After(b.resetTime) {
		l.buckets[key] = &localBucket{
			count:     1,
			resetTime: now.Add(l.window),
		}
		return true
	}

	if b.count >= l.limit {
		return false
	}

	b.count++
	return true
}

type RedisRateLimiter struct {
	client        *redis.Client
	luaSHA        string
	limit         int
	windowSeconds int
	fallback      *LocalFallbackLimiter
}

func NewRedisRateLimiter(ctx context.Context, client *redis.Client, limit int, windowSeconds int) (*RedisRateLimiter, error) {
	sha, err := client.ScriptLoad(ctx, tokenBucketLuaScript).Result()
	if err != nil {
		return nil, fmt.Errorf("load token bucket lua script: %w", err)
	}

	return &RedisRateLimiter{
		client:        client,
		luaSHA:        sha,
		limit:         limit,
		windowSeconds: windowSeconds,
		fallback:      newLocalFallback(limit, time.Duration(windowSeconds)*time.Second),
	}, nil
}

func (r *RedisRateLimiter) Allow(ctx context.Context, identifier string) (bool, error) {
	key := fmt.Sprintf("rate_limit:%s", identifier)
	now := time.Now().Unix()

	evalCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	result, err := r.client.EvalSha(evalCtx, r.luaSHA, []string{key}, r.limit, now, r.windowSeconds).Result()
	if err != nil {
		// ADR-04: Graceful Degradation / Local Fallback when Redis is unreachable or timing out
		allowed := r.fallback.allow(identifier)
		return allowed, nil
	}

	allowedInt, ok := result.(int64)
	if !ok {
		return false, fmt.Errorf("unexpected lua result type: %T", result)
	}

	return allowedInt == 1, nil
}
