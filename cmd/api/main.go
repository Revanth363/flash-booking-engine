package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"flash-booking-engine/application_2/api"
	"flash-booking-engine/application_2/repository"
	"flash-booking-engine/application_2/services"
	"flash-booking-engine/background_6"
	"flash-booking-engine/database_3"
	"flash-booking-engine/distributed_7"
	"flash-booking-engine/distributed_7/consumer"
	"flash-booking-engine/distributed_7/outbox"
	metrics_8 "flash-booking-engine/metrics_8"
	"flash-booking-engine/payment_5"

	"github.com/jackc/pgx/v5"
	"github.com/joho/godotenv"
	"github.com/segmentio/kafka-go"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := godotenv.Load(".env"); err != nil {
		logger.Warn("no .env file found, reading from system env")
	}

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		logger.Error("DATABASE_URL is not set")
		os.Exit(1)
	}

	jwtSecret := os.Getenv("JWT_SECRET")
	if jwtSecret == "" {
		jwtSecret = "fbe_super_secure_production_secret_key_2026"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dbConfig := postgres.Config{
		URL:         dbURL,
		MaxConns:    10,
		MinConns:    2,
		MaxConnIdle: 5 * time.Minute,
		MaxConnLife: 30 * time.Minute,
	}

	pool, err := postgres.NewPool(ctx, dbConfig)
	if err != nil {
		logger.Error("failed to connect to postgres pool", "error", err)
		os.Exit(1)
	}
	defer pool.Close()
	logger.Info("connected to PostgreSQL connection pool successfully")

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	redisClient, err := distributed.NewRedisClient(ctx, distributed.RedisConfig{
		Addr: redisAddr,
	})
	if err != nil {
		logger.Warn("failed to connect to Redis, falling back to local rate limiting", "error", err)
	} else {
		defer redisClient.Close()
		logger.Info("connected to Redis successfully", "addr", redisAddr)
	}

	rateLimiter, err := distributed.NewRedisRateLimiter(ctx, redisClient, 20, 1)
	if err != nil {
		logger.Warn("failed to initialize redis rate limiter, fallback active", "error", err)
	}
	rateLimitMiddleware := distributed.RateLimiterMiddleware(rateLimiter, logger)

	userRepo := repository.NewUserRepository(pool)
	authService := services.NewAuthService(userRepo, jwtSecret, 24*time.Hour)
	authHandler := api.NewAuthHandler(authService)

	bookingRepo := repository.NewBookingRepository(pool)
	bookingService := services.NewBookingService(pool, bookingRepo, 10)
	bookingHandler := api.NewBookingHandler(bookingService, logger, 8)

	mockGateway := payment.NewMockGateway(payment.ModeSuccess)
	idempMgr := payment.NewIdempotencyManager(pool)
	paymentService := payment.NewPaymentService(pool, bookingRepo, mockGateway, idempMgr)
	paymentHandler := payment.NewPaymentHandler(paymentService, logger)

	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()

	// Start background Prometheus metric collectors for DB pool & outbox queue depth
	metrics_8.StartBackgroundMetricsCollector(workerCtx, pool, 2*time.Second)

	expWorker := background.NewExpirationWorker(bookingRepo, logger, 5*time.Second, 20)
	go expWorker.Start(workerCtx)

	reconWorker := background.NewReconciliationWorker(pool, bookingRepo, mockGateway, logger, 10*time.Second)
	go reconWorker.Start(workerCtx)

	// Kafka Producer for Transactional Outbox Relay
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:9094"
	}
	kafkaTopic := "booking-events"

	kafkaWriter := &kafka.Writer{
		Addr:         kafka.TCP(kafkaBroker),
		Topic:        kafkaTopic,
		Balancer:     &kafka.Hash{}, // Keyed hashing guarantees partition ordering by booking_id
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireOne,
	}
	defer kafkaWriter.Close()

	outboxRelay := outbox.NewRelayWorker(pool, kafkaWriter, logger, 2*time.Second, 50)
	go outboxRelay.Start(workerCtx)

	// Kafka Consumer with Inbox Deduplication
	inboxConsumer := consumer.NewInboxConsumer(
		[]string{kafkaBroker},
		kafkaTopic,
		"fbe-booking-consumer-group",
		pool,
		logger,
		"booking-auditor",
		func(ctx context.Context, tx pgx.Tx, eventType string, payload []byte) error {
			logger.Info("inbox consumer received domain event", "type", eventType, "payload_len", len(payload))
			return nil
		},
	)
	go inboxConsumer.Start(workerCtx)

	seatCache := distributed.NewSeatMapCache(pool, redisClient, 5*time.Second, 1*time.Second)

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics_8.Handler())
	mux.HandleFunc("GET /healthz", bookingHandler.HealthCheck)
	mux.HandleFunc("POST /api/v1/auth/register", authHandler.Register)
	mux.HandleFunc("POST /api/v1/auth/login", authHandler.Login)
	mux.HandleFunc("GET /api/v1/events/{id}/seats", func(w http.ResponseWriter, r *http.Request) {
		eventID := r.PathValue("id")
		seatMap, err := seatCache.GetSeatMap(r.Context(), eventID)
		if err != nil {
			logger.Error("failed to get seat map", "event_id", eventID, "error", err)
			http.Error(w, `{"error":"event not found or unavailable"}`, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(seatMap)
	})

	authMiddleware := api.AuthMiddleware(authService)
	mux.Handle("POST /api/v1/bookings/hold", rateLimitMiddleware(authMiddleware(http.HandlerFunc(bookingHandler.ReserveSeat))))
	mux.Handle("POST /api/v1/payments/charge", rateLimitMiddleware(authMiddleware(http.HandlerFunc(paymentHandler.ProcessPayment))))

	port := strings.TrimSpace(os.Getenv("PORT"))
	if port == "" {
		port = "8080"
	}

	server := &http.Server{
		Addr:         ":" + port,
		Handler:      metrics_8.HTTPMetricsMiddleware(mux),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Info("server starting", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "error", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down server gracefully...")
	workerCancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("server forced to shutdown", "error", err)
	}
	logger.Info("server and workers exited cleanly")
}
