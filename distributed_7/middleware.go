package distributed

import (
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"

	"flash-booking-engine/application_2/services"
)

// RateLimiterMiddleware enforces distributed rate limiting using Redis token bucket with local fallback.
func RateLimiterMiddleware(limiter *RedisRateLimiter, logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			identifier := extractClientIdentifier(r)

			allowed, err := limiter.Allow(r.Context(), identifier)
			if err != nil {
				logger.Error("rate limiter error, falling back to allow", "identifier", identifier, "error", err)
				next.ServeHTTP(w, r)
				return
			}

			if !allowed {
				logger.Warn("rate limit exceeded", "identifier", identifier, "path", r.URL.Path)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"status":  "error",
					"code":    "RATE_LIMIT_EXCEEDED",
					"message": "Too many requests. Please slow down and try again.",
				})
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

// extractClientIdentifier extracts the user ID if authenticated, or the client IP address.
func extractClientIdentifier(r *http.Request) string {
	if claims, ok := r.Context().Value(services.UserContextKey).(*services.UserClaims); ok && claims != nil {
		return "user:" + claims.UserID
	}

	// Fallback to client IP
	xff := r.Header.Get("X-Forwarded-For")
	if xff != "" {
		parts := strings.Split(xff, ",")
		return "ip:" + strings.TrimSpace(parts[0])
	}

	xri := r.Header.Get("X-Real-IP")
	if xri != "" {
		return "ip:" + strings.TrimSpace(xri)
	}

	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return "ip:" + r.RemoteAddr
	}
	return "ip:" + ip
}
