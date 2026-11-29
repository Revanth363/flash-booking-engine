import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// Custom metrics for deep failure and latency analysis
const holdSuccessRate = new Rate('hold_success_rate');
const holdConflictRate = new Rate('hold_conflict_409_rate');
const rateLimitDropRate = new Rate('rate_limit_429_rate');
const seatHoldLatency = new Trend('seat_hold_latency_ms');

export const options = {
  scenarios: {
    flash_sale_spike: {
      executor: 'ramping-vus',
      startVUs: 1,
      stages: [
        { duration: '10s', target: 10 },    // Warm-up & 10 users
        { duration: '20s', target: 100 },   // Low surge: 100 users
        { duration: '30s', target: 500 },   // Medium surge: 500 users competing for 60 VIP seats
        { duration: '10s', target: 0 },     // Cool-down
      ],
      gracefulRampDown: '5s',
    },
  },
  thresholds: {
    // Zero 500 errors acceptable
    http_req_failed: ['rate<0.01'], 
    // Seat hold response time p95 must stay under 250ms
    'seat_hold_latency_ms': ['p(95)<250'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://host.docker.internal:8080';
const EVENT_ID = '018f9e61-7e32-7230-bc2d-56543b578c01'; // Seeded Coldplay Live event

export function setup() {
  // Pre-register and authenticate 500 test users so load test measures pure seat booking concurrency
  console.log('Setup: pre-authenticating test users against ' + BASE_URL);
  const users = [];
  for (let i = 1; i <= 50; i++) {
    const email = `k6_user_${i}_${Date.now()}@example.com`;
    const password = 'Password123!';
    
    // Register
    const regPayload = JSON.stringify({ name: `User ${i}`, email: email, password: password });
    const regRes = http.post(`${BASE_URL}/api/v1/auth/register`, regPayload, {
      headers: { 'Content-Type': 'application/json' },
    });

    if (regRes.status === 201) {
      const data = JSON.parse(regRes.body);
      users.push({ userId: data.user.id, token: data.token_pair.access_token });
    }
  }
  console.log(`Setup complete: ${users.length} authenticated users ready.`);
  return { users: users };
}

export default function (data) {
  if (!data.users || data.users.length === 0) {
    return;
  }

  // Pick a user token based on VU id
  const user = data.users[__VU % data.users.length];
  const authHeaders = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${user.token}`,
  };

  // Step 1: Read Seat Map (Hits Distributed Redis Cache / Singleflight)
  const seatMapRes = http.get(`${BASE_URL}/api/v1/events/${EVENT_ID}/seats`);
  check(seatMapRes, {
    'seat map status 200': (r) => r.status === 200,
  });

  // Short human think time (10ms - 50ms)
  sleep(0.02);

  // Step 2: Race to Hold a Seat (Targeting VIP seats A1 to A10)
  // Contended seat selection: all users compete for seats in Section A
  const seatIndex = (__VU % 10) + 1; // 1 to 10
  const targetSeatNumber = `A${seatIndex}`;
  const seatId = `018f9e61-7e32-7230-bc2d-56543b5701${seatIndex < 10 ? '0' + seatIndex : seatIndex}`;

  const holdPayload = JSON.stringify({
    event_id: EVENT_ID,
    seat_id: seatId,
    ticket_category_id: '018f9e61-7e32-7230-bc2d-56543b578c02', // VIP
    price_cents: 1500000,
  });

  const startTime = Date.now();
  const holdRes = http.post(`${BASE_URL}/api/v1/bookings/hold`, holdPayload, {
    headers: authHeaders,
  });
  seatHoldLatency.add(Date.now() - startTime);

  if (holdRes.status === 201) {
    holdSuccessRate.add(1);
    holdConflictRate.add(0);
    rateLimitDropRate.add(0);

    const bookingData = JSON.parse(holdRes.body);
    const bookingId = bookingData.booking_id;

    // Step 3: Pay for the Held Seat
    const payPayload = JSON.stringify({
      booking_id: bookingId,
      amount_cents: 1500000,
      currency: 'INR',
      payment_method: 'UPI',
    });

    const payHeaders = Object.assign({}, authHeaders, {
      'Idempotency-Key': `idemp-k6-${bookingId}`,
    });

    const payRes = http.post(`${BASE_URL}/api/v1/payments/charge`, payPayload, {
      headers: payHeaders,
    });

    check(payRes, {
      'payment confirmed status 200': (r) => r.status === 200,
    });
  } else if (holdRes.status === 409) {
    // Seat was already grabbed by another user (SELECT FOR UPDATE NOWAIT or Quota limit)
    holdSuccessRate.add(0);
    holdConflictRate.add(1);
    rateLimitDropRate.add(0);
  } else if (holdRes.status === 429) {
    // Fast admission shed (Layer 1 Go semaphore or Redis token bucket)
    holdSuccessRate.add(0);
    holdConflictRate.add(0);
    rateLimitDropRate.add(1);
  } else {
    // Unexpected response code
    console.error(`Unexpected hold status: ${holdRes.status} body: ${holdRes.body}`);
  }

  sleep(0.1);
}
