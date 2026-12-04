# Flash Booking Engine (FBE)

A distributed, high-concurrency ticket reservation engine built in **Go** and **PostgreSQL**, designed to handle flash-sale traffic spikes while preventing double-bookings, duplicate charges, and database connection pool exhaustion.

---

## Problem Statement

During high-demand ticket sales (e.g., concerts or train bookings), thousands of concurrent users compete for a small, fixed number of seats at the exact same moment. Without proper concurrency control and load shedding, systems fail in predictable ways:

1. **Overselling / Double-Bookings:** Concurrent transactions read the same `AVAILABLE` seat and both book it.
2. **Database Collapse:** Unbounded traffic exhausts the PostgreSQL connection pool, causing cascading timeouts and server crashes.
3. **In-Doubt Payments:** A payment gateway charges a card, but the network response is lost or the API server crashes before saving the result.
4. **Lost or Duplicate Events:** Publishing to Kafka inside a database transaction holds DB locks open during network stalls, while crashing after publishing causes duplicate downstream processing.

Flash Booking Engine solves each of these problems with explicit, tested distributed-systems patterns.

---

## System Architecture

```text
                         +-------------------+
                         |   k6 / Clients    |
                         +---------+---------+
                                   |
                                   v
                    +--------------+--------------+
                    |   Nginx L7 Load Balancer    |
                    |  (least_conn + failover)    |
                    +--------------+--------------+
                                   |
                 +-----------------+-----------------+
                 |                                   |
                 v                                   v
      +----------+----------+             +----------+----------+
      |  Go API Node 1      |             |  Go API Node 2      |
      |  (Port 8080)        |             |  (Port 8081)        |
      |  - Redis Limiter    |             |  - Redis Limiter    |
      |  - Semaphore (8)    |             |  - Semaphore (8)    |
      |  - /metrics         |             |  - /metrics         |
      +----------+----------+             +----------+----------+
                 |                                   |
                 +-----------------+-----------------+
                                   |
        +--------------------------+--------------------------+
        |                          |                          |
        v                          v                          v
+-------+-------+         +--------+--------+        +--------+--------+
|    Redis 7    |         |   PostgreSQL    |        |  Apache Kafka   |
| - Rate Limit  |         |  (ACID + Locks) |        |  (KRaft Mode)   |
| - Seat Cache  |         |  - Outbox Table |        |  - Event Stream |
| - volatile-lru|         |  - Inbox Table  |        |                 |
+---------------+         +-----------------+        +-----------------+
```

---

## Core Engineering Design

### 1. Seat Reservation & Concurrency Control
- **Pessimistic Row Locking:** Seat holds use `SELECT ... FOR UPDATE NOWAIT` inside an ACID transaction. If another request already holds the row lock, the second request fails immediately with `HTTP 409 Conflict` instead of waiting in a queue.
- **Database Integrity:** A partial unique index on active seat bookings enforces at the storage layer that no seat can be double-booked.

### 2. Multi-Tier Load Shedding & Caching
- **Perimeter Rate Limiter (Redis):** An atomic token-bucket rate limiter drops excess flash-sale traffic at the edge with `HTTP 429 Too Many Requests` in `< 2 ms`. If Redis becomes unreachable, it automatically falls back to a local in-memory token bucket.
- **Layer-1 Admission Semaphore:** A bounded Go semaphore caps concurrent database-bound reservation requests per node, shedding overflow with `HTTP 503 Service Unavailable` before the PostgreSQL connection pool (10 connections per node) can saturate.
- **Cache-Aside & Stampede Prevention:** Seat-map reads are cached in Redis with `volatile-lru` eviction (256 MB limit, AOF persistence). On a cache miss, `singleflight` double-checked locking collapses concurrent requests into a single PostgreSQL query.

### 3. Payment State Machine & Reconciliation (`FT-01`)
- **Pre-Persistence:** Payment intents are persisted as `INITIATED` in PostgreSQL before calling the external payment gateway.
- **In-Doubt Handling:** If the gateway times out, the payment moves to `IN_DOUBT`. If the gateway returns a definitive decline, the payment is marked `FAILED` while the seat remains `HELD` for retry.
- **Distributed Reconciliation Worker:** A background worker claims stale `INITIATED` or `IN_DOUBT` records using `FOR UPDATE SKIP LOCKED` leases, queries the gateway (`Inquire()`) outside any database transaction, and settles the booking idempotently without double-charging.

### 4. Transactional Outbox & Consumer Inbox (`FT-04`)
- **Claim-Commit-Publish:** The outbox relay claims a batch of pending events in a short (~1 ms) transaction using `FOR UPDATE SKIP LOCKED`, commits, and publishes to Kafka **outside** any database transaction.
- **Per-Claim Fencing Tokens:** Each claim generates a unique `workerID:UUID` fencing token. Completion and backoff updates verify both the active token and unexpired lease, preventing stale workers from overwriting newer claims.
- **Dead-Letter Handling:** Failed Kafka publishes are released with exponential backoff and transition to `FAILED` after exceeding the configured retry limit.
- **Idempotent Consumer Inbox:** Downstream consumers record processed `event_id` values in `inbox_events` with a unique constraint, ensuring duplicate Kafka deliveries execute business logic at most once.

### 5. Observability (`/metrics`)
Native Prometheus instrumentation via `prometheus/client_golang` exposes:
- `fbe_http_requests_total` & `fbe_http_request_duration_seconds`
- `fbe_semaphore_active_slots` & `fbe_semaphore_rejections_total`
- `fbe_seat_cache_requests_total` (`hit` / `miss`)
- `fbe_db_pool_acquired_connections`, `idle`, `total`, & `acquire_duration_seconds`
- `fbe_outbox_events_pending_count`, `processing_count`, `failed_count`, & `oldest_pending_age_seconds`

---

## Tech Stack

- **Language:** Go
- **Database:** PostgreSQL (`pgx/v5`)
- **Cache & Rate Limiting:** Redis 7 Alpine (`volatile-lru`, AOF)
- **Message Broker:** Apache Kafka (KRaft)
- **Reverse Proxy:** Nginx Alpine (`least_conn` + health checks)
- **Observability:** Prometheus (`client_golang`)
- **Load Testing:** Grafana k6
- **Containers:** Docker Compose

---

## Project Structure

```text
flash-booking-engine/
├── application_2/          # HTTP handlers, services, and repositories
├── background_6/           # Distributed reconciliation worker & lease tests
├── cmd/api/                # Application entrypoint (main.go)
├── database_3/             # PostgreSQL schemas and migrations
├── distributed_7/          # Rate limiter, seat cache, outbox relay, inbox consumer
├── load_tests/             # Grafana k6 load & surge test scripts
├── metrics_8/              # Prometheus metrics & HTTP middleware
├── payment_5/              # Payment service, idempotency, and mock gateway
├── traffic_1/              # Nginx reverse proxy configuration
├── docker-compose.yml      # Local Redis, Kafka, Postgres, and Nginx stack
└── performance-benchmarks.txt
```

---

## Running Locally

### 1. Start Infrastructure
```bash
docker compose up -d
```

### 2. Run Database Migrations
```bash
go run ./database_3/migrate
```

### 3. Start API Instances
```bash
# Terminal 1
PORT=8080 go run ./cmd/api

# Terminal 2
PORT=8081 go run ./cmd/api
```

### 4. Run Tests & Load Benchmarks
```bash
# Run unit and chaos/integration tests
go test ./...

# Run 500-VU surge test through Nginx
k6 run load_tests/scale_up_benchmark.js
```

---

## Verified Benchmark & Chaos Results

### 500-VU Scale-Up Surge (k6 via Nginx)
- **Total HTTP Requests:** 23,501 (160.4 req/s average) across 500 peak VUs
- **Unexpected 5xx Errors:** **0.00%** (0 unhandled server crashes)
- **Traffic Distribution:** 98.51% shed by Redis rate limiter (`429`), 0.20% shed by Go semaphore (`503`), 1.41% lock conflicts (`409`), 10 winning holds (`201`)
- **Double-Booking Invariant:** **0** duplicate active holds observed across all 60 VIP seats
- **Cache Hit Ratio:** **85.9%** aggregate across both Go nodes
- **DB Pool Usage:** Peak 3–4 connections used out of 10 per node

### Chaos Engineering Matrix
| Test | Failure Scenario | Result |
| :--- | :--- | :--- |
| **FT-01A** | Payment charged, network response lost | **PASS** — Reconciled via `Inquire()`, 0 duplicate charges |
| **FT-01B** | API crashes mid-payment on `INITIATED` | **PASS** — Sweeper recovered stale record idempotently |
| **FT-01C** | Payment gateway returns definitive decline | **PASS** — Marked `FAILED`, seat kept `HELD`, 0 refunds |
| **FT-02** | Redis rate limiter unreachable | **PASS** — Automatic fallback to local token bucket |
| **FT-03** | Redis cache miss under 100 concurrent requests | **PASS** — `singleflight` collapsed to 1 DB read |
| **FT-04** | Kafka broker halted during outbox relay | **PASS** — Exponential backoff, dead-letter, fencing tokens |
| **FT-05** | Node 1 killed (`SIGKILL`) under load | **PASS** — Nginx failover to Node 2 with 0 `502` errors |
| **FT-06 / 07** | Worker lease competition & expiration | **PASS** — `FOR UPDATE SKIP LOCKED` + lease recovery |
| **FT-08** | Duplicate Kafka message delivery | **PASS** — Inbox unique constraint enforced once-only handling |

Full empirical data and post-mortem analysis are documented in [performance-benchmarks.txt](performance-benchmarks.txt).
