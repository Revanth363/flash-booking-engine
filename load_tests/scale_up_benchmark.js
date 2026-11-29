import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// Custom metrics
const holdSuccessRate = new Rate('hold_success_rate');
const holdConflictRate = new Rate('hold_conflict_409_rate');
const rateLimitDropRate = new Rate('rate_limit_429_503_rate');
const unexpected5xxRate = new Rate('unexpected_5xx_rate');
const seatMapLatency = new Trend('seat_map_latency_ms');
const seatHoldLatency = new Trend('seat_hold_latency_ms');

export const options = {
  scenarios: {
    scale_up_surge: {
      executor: 'ramping-vus',
      startVUs: 1,
      stages: [
        { duration: '10s', target: 50 },    // Warm-up to 50 VUs
        { duration: '15s', target: 100 },   // Surge to 100 VUs
        { duration: '20s', target: 250 },   // Surge to 250 VUs
        { duration: '20s', target: 500 },   // Flash peak at 500 VUs
        { duration: '10s', target: 0 },     // Ramp-down
      ],
      gracefulRampDown: '5s',
    },
  },
  thresholds: {
    // Zero unhandled 5xx server crashes (503 semaphore shedding is intentional)
    'unexpected_5xx_rate': ['rate<0.001'],
  },
  setupTimeout: '180s',
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost';
const EVENT_ID = '018f9e61-7e32-7230-bc2d-56543b578c01';

export function setup() {
  console.log(`Setup: pre-authenticating 25 test users against ${BASE_URL}...`);
  const users = [];

  for (let i = 1; i <= 25; i++) {
    const email = `scaleup_user_${i}_${Date.now()}@example.com`;
    const password = 'Password123!';
    
    // Register
    const regPayload = JSON.stringify({ name: `User ${i}`, email: email, password: password });
    const regRes = http.post(`${BASE_URL}/api/v1/auth/register`, regPayload, {
      headers: { 'Content-Type': 'application/json' },
      timeout: '15s',
    });

    if (regRes.status === 201) {
      // Login to get access token
      const loginPayload = JSON.stringify({ email: email, password: password });
      const loginRes = http.post(`${BASE_URL}/api/v1/auth/login`, loginPayload, {
        headers: { 'Content-Type': 'application/json' },
        timeout: '15s',
      });

      if (loginRes.status === 200) {
        const body = JSON.parse(loginRes.body);
        const token = body.data?.tokens?.access_token;
        const userId = body.data?.user_id;
        if (token) {
          users.push({ userId: userId, token: token });
        }
      }
    }
  }

  console.log(`Setup complete: ${users.length} authenticated users ready.`);
  return { users: users };
}

export default function (data) {
  if (!data.users || data.users.length === 0) {
    return;
  }

  const user = data.users[__VU % data.users.length];
  const authHeaders = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${user.token}`,
  };

  // Step 1: Query Seat Map (Hits Redis Cache / Singleflight Double-Checked Lock)
  const mapStart = Date.now();
  const seatMapRes = http.get(`${BASE_URL}/api/v1/events/${EVENT_ID}/seats`, { timeout: '15s' });
  seatMapLatency.add(Date.now() - mapStart);

  check(seatMapRes, {
    'seat map status 200': (r) => r.status === 200,
  });

  // Contention: all users compete for seats in Section A (A1 to A10)
  const seatIndex = (__VU % 10) + 1;
  const seatId = `018f9e61-7e32-7230-bc2d-56543b5701${seatIndex < 10 ? '0' + seatIndex : seatIndex}`;

  const holdPayload = JSON.stringify({
    event_id: EVENT_ID,
    seat_id: seatId,
    ticket_category_id: '018f9e61-7e32-7230-bc2d-56543b578c02',
    price_cents: 1500000,
  });

  // Step 2: Race for Hold
  const holdStart = Date.now();
  const holdRes = http.post(`${BASE_URL}/api/v1/bookings/hold`, holdPayload, {
    headers: authHeaders,
    timeout: '15s',
  });
  seatHoldLatency.add(Date.now() - holdStart);

  if (holdRes.status === 200 || holdRes.status === 201) {
    holdSuccessRate.add(1);
    holdConflictRate.add(0);
    rateLimitDropRate.add(0);
    unexpected5xxRate.add(0);

    const bookingData = JSON.parse(holdRes.body);
    const bookingId = bookingData.data?.booking_id || bookingData.booking_id;

    if (bookingId) {
      // Step 3: Settle Payment
      const payPayload = JSON.stringify({
        booking_id: bookingId,
        amount_cents: 1500000,
        currency: 'INR',
        payment_method: 'UPI',
      });

      const payHeaders = Object.assign({}, authHeaders, {
        'Idempotency-Key': `idemp-scale-${bookingId}`,
      });

      const payRes = http.post(`${BASE_URL}/api/v1/payments/charge`, payPayload, {
        headers: payHeaders,
        timeout: '15s',
      });

      check(payRes, {
        'payment confirmed 200': (r) => r.status === 200,
      });
    }
  } else if (holdRes.status === 409) {
    // Row lock contention caught immediately
    holdSuccessRate.add(0);
    holdConflictRate.add(1);
    rateLimitDropRate.add(0);
    unexpected5xxRate.add(0);
  } else if (holdRes.status === 429 || holdRes.status === 503) {
    // Intentional load shedding: Redis rate limiter (429) or Layer 1 semaphore (503)
    holdSuccessRate.add(0);
    holdConflictRate.add(0);
    rateLimitDropRate.add(1);
    unexpected5xxRate.add(0);
  } else {
    // Unexpected error (e.g. 500 Internal, 502 Bad Gateway)
    holdSuccessRate.add(0);
    holdConflictRate.add(0);
    rateLimitDropRate.add(0);
    unexpected5xxRate.add(1);
  }

  sleep(0.05);
}
