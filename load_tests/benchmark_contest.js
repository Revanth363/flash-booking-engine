import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// Custom metrics to distinguish business contention from system failures
const holdSuccessCounter = new Counter('hold_success_total');
const holdConflictCounter = new Counter('hold_conflict_409_total');
const rateLimitCounter = new Counter('rate_limit_429_total');
const unexpectedErrorCounter = new Counter('unexpected_error_5xx_total');

const seatMapLatency = new Trend('seat_map_latency_ms');
const seatHoldLatency = new Trend('seat_hold_latency_ms');
const paymentLatency = new Trend('payment_latency_ms');

export const options = {
  setupTimeout: '120s',
  scenarios: {
    // 50 users competing simultaneously for 10 contested seats
    flash_contest: {
      executor: 'per-vu-iterations',
      vus: 50,
      iterations: 1, // Each user performs 1 full booking attempt (realistic user behavior)
      maxDuration: '45s',
    },
  },
  thresholds: {
    // Zero internal server errors (5xx)
    'unexpected_error_5xx_total': ['count==0'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const EVENT_ID = '018f9e61-7e32-7230-bc2d-56543b578c01';

export function setup() {
  console.log(`Setup: Pre-authenticating 50 test users against ${BASE_URL}...`);
  const users = [];
  for (let i = 1; i <= 50; i++) {
    const email = `bench_user_${i}_${Date.now()}@example.com`;
    const password = 'Password123!';
    
    // Register
    http.post(`${BASE_URL}/api/v1/auth/register`, JSON.stringify({
      name: `User ${i}`,
      email: email,
      password: password,
    }), { headers: { 'Content-Type': 'application/json' } });

    // Login
    const loginRes = http.post(`${BASE_URL}/api/v1/auth/login`, JSON.stringify({
      email: email,
      password: password,
    }), { headers: { 'Content-Type': 'application/json' } });

    if (loginRes.status === 200) {
      const resp = JSON.parse(loginRes.body);
      users.push({
        userId: resp.data.user_id,
        token: resp.data.tokens.access_token,
      });
    }
  }
  console.log(`Setup finished: ${users.length} users authenticated.`);
  return { users: users };
}

export default function (data) {
  if (!data.users || data.users.length === 0) return;

  const user = data.users[__VU - 1];
  const authHeaders = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${user.token}`,
  };

  // Step 1: Read Cached Seat Map
  const mapStart = Date.now();
  const seatMapRes = http.get(`${BASE_URL}/api/v1/events/${EVENT_ID}/seats`);
  seatMapLatency.add(Date.now() - mapStart);
  check(seatMapRes, { 'seat map status 200': (r) => r.status === 200 });

  // Think time: 10ms - 50ms (simulating human click on a seat)
  sleep(0.02);

  // Step 2: Race for 10 Contested VIP seats (A1 to A10)
  // 50 users compete for 10 seats (5x oversubscription)
  const contestedSeatNum = (__VU % 10) + 1; // 1 to 10
  const seatId = `018f9e61-7e32-7230-bc2d-56543b5701${contestedSeatNum < 10 ? '0' + contestedSeatNum : contestedSeatNum}`;

  const holdPayload = JSON.stringify({
    event_id: EVENT_ID,
    seat_id: seatId,
    ticket_category_id: '018f9e61-7e32-7230-bc2d-56543b578c02',
    price_cents: 1500000,
  });

  const holdStart = Date.now();
  const holdRes = http.post(`${BASE_URL}/api/v1/bookings/hold`, holdPayload, { headers: authHeaders });
  seatHoldLatency.add(Date.now() - holdStart);

  if (holdRes.status === 201) {
    holdSuccessCounter.add(1);
    const booking = JSON.parse(holdRes.body);

    // Step 3: Immediate Payment Confirmation
    const payStart = Date.now();
    const payRes = http.post(`${BASE_URL}/api/v1/payments/charge`, JSON.stringify({
      booking_id: booking.booking_id,
      amount_cents: 1500000,
      currency: 'INR',
      payment_method: 'UPI',
    }), {
      headers: Object.assign({}, authHeaders, { 'Idempotency-Key': `idemp-bench-${booking.booking_id}` }),
    });
    paymentLatency.add(Date.now() - payStart);

    check(payRes, { 'payment confirmed 200': (r) => r.status === 200 });
  } else if (holdRes.status === 409) {
    // Correct pessimistic row lock rejection (NOWAIT)
    holdConflictCounter.add(1);
  } else if (holdRes.status === 429) {
    // Correct rate limit shedding (Redis token bucket)
    rateLimitCounter.add(1);
  } else if (holdRes.status === 503) {
    // Correct Layer 1 admission semaphore shedding (protecting DB pool)
    rateLimitCounter.add(1);
  } else {
    // Unexpected error
    unexpectedErrorCounter.add(1);
    console.error(`Unexpected hold failure: status=${holdRes.status} body=${holdRes.body}`);
  }
}
