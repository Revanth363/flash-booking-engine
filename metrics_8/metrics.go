package metrics

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// HTTP Golden Signals
	HTTPRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fbe_http_requests_total",
			Help: "Total number of HTTP requests processed by method, path, and response code",
		},
		[]string{"method", "path", "status"},
	)

	HTTPRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "fbe_http_request_duration_seconds",
			Help:    "HTTP request latency distributions in seconds",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		},
		[]string{"method", "path", "status"},
	)

	// Layer 1 Admission Semaphore
	SemaphoreActiveSlots = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "fbe_semaphore_active_slots",
			Help: "Current number of admission semaphore slots held",
		},
		[]string{"handler"},
	)

	SemaphoreRejectionsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fbe_semaphore_rejections_total",
			Help: "Total number of requests rejected by admission semaphore (HTTP 503)",
		},
		[]string{"handler"},
	)

	// Distributed Cache
	SeatCacheRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fbe_seat_cache_requests_total",
			Help: "Total seat map cache requests partitioned by result (hit, miss, bypass)",
		},
		[]string{"result"},
	)

	// Rate Limiting (Redis & Local Fallback)
	RateLimitDecisionsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "fbe_ratelimit_decisions_total",
			Help: "Total rate limit decisions by tier (redis, in_memory) and outcome (allowed, rejected)",
		},
		[]string{"tier", "outcome"},
	)

	// PostgreSQL Connection Pool Metrics
	DBPoolAcquireDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "fbe_db_pool_acquire_duration_seconds",
			Help:    "Time spent waiting to acquire a connection from the database pool",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2},
		},
	)

	DBPoolTotalConns = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fbe_db_pool_total_connections",
			Help: "Total number of established connections in the pool",
		},
	)

	DBPoolIdleConns = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fbe_db_pool_idle_connections",
			Help: "Number of idle connections available in the pool",
		},
	)

	DBPoolAcquiredConns = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fbe_db_pool_acquired_connections",
			Help: "Number of connections currently checked out / in active use",
		},
	)

	// Outbox Metrics
	OutboxEventsPending = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fbe_outbox_events_pending_count",
			Help: "Current count of PENDING events in outbox_events",
		},
	)

	OutboxEventsProcessing = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fbe_outbox_events_processing_count",
			Help: "Current count of events leased (PROCESSING) by relay workers",
		},
	)

	OutboxEventsFailed = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fbe_outbox_events_failed_count",
			Help: "Current count of dead-lettered FAILED events in outbox_events",
		},
	)

	OutboxOldestPendingAge = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "fbe_outbox_oldest_pending_age_seconds",
			Help: "Age in seconds of the oldest uncommitted outbox event",
		},
	)
)

// responseWriterInterceptor intercepts HTTP status codes for accurate Prometheus recording
type responseWriterInterceptor struct {
	http.ResponseWriter
	statusCode int
}

func (w *responseWriterInterceptor) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

// HTTPMetricsMiddleware instruments all incoming HTTP requests for Prometheus
func HTTPMetricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		interceptor := &responseWriterInterceptor{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
		}

		next.ServeHTTP(interceptor, r)

		duration := time.Since(start).Seconds()
		statusStr := strconv.Itoa(interceptor.statusCode)

		// Record Golden Signals
		HTTPRequestsTotal.WithLabelValues(r.Method, r.URL.Path, statusStr).Inc()
		HTTPRequestDuration.WithLabelValues(r.Method, r.URL.Path, statusStr).Observe(duration)
	})
}

// StartBackgroundMetricsCollector polls pgxpool stats and outbox metrics on a background ticker
func StartBackgroundMetricsCollector(ctx context.Context, pool *pgxpool.Pool, interval time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				collectPoolStats(pool)
				collectOutboxStats(ctx, pool)
			}
		}
	}()
}

func collectPoolStats(pool *pgxpool.Pool) {
	stat := pool.Stat()
	DBPoolTotalConns.Set(float64(stat.TotalConns()))
	DBPoolIdleConns.Set(float64(stat.IdleConns()))
	DBPoolAcquiredConns.Set(float64(stat.AcquiredConns()))
}

func collectOutboxStats(ctx context.Context, pool *pgxpool.Pool) {
	queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	query := `
		SELECT 
			COUNT(*) FILTER (WHERE status = 'PENDING'),
			COUNT(*) FILTER (WHERE status = 'PROCESSING'),
			COUNT(*) FILTER (WHERE status = 'FAILED'),
			COALESCE(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - MIN(created_at))) FILTER (WHERE status = 'PENDING'), 0)
		FROM outbox_events;
	`
	var pending, processing, failed int64
	var oldestAge float64

	err := pool.QueryRow(queryCtx, query).Scan(&pending, &processing, &failed, &oldestAge)
	if err == nil {
		OutboxEventsPending.Set(float64(pending))
		OutboxEventsProcessing.Set(float64(processing))
		OutboxEventsFailed.Set(float64(failed))
		OutboxOldestPendingAge.Set(oldestAge)
	}
}

// Handler returns the Prometheus HTTP metrics handler
func Handler() http.Handler {
	return promhttp.Handler()
}
