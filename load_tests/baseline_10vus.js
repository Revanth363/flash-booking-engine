import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const holdSuccessRate = new Rate('hold_success_rate');
const seatHoldLatency = new Trend('seat_hold_latency_ms');

export const options = {
  scenarios: {
    baseline_sanity: {
      executor: 'constant-vus',
      vus: 10,
      duration: '15s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'],
    'seat_hold_latency_ms': ['p(95)<300'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const EVENT_ID = '018f9e61-7e32-7230-bc2d-56543b578c01';

export function setup() {
  console.log('Setup: registering and logging in 10 test users on ' + BASE_URL);
  const users = [];
  for (let i = 1; i <= 10; i++) {
    const email = `baseline_user_${i}_${Date.now()}@example.com`;
    const password = 'Password123!';
    
    // Register
    http.post(`${BASE_URL}/api/v1/auth/register`, JSON.stringify({
      name: `User ${i}`,
      email: email,
      password: password,
    }), { headers: { 'Content-Type': 'application/json' } });

    // Login to obtain JWT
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
  console.log(`Setup complete: ${users.length} users authenticated.`);
  return { users: users };
}

export default function (data) {
  if (!data.users || data.users.length === 0) return;

  const user = data.users[__VU - 1];
  const authHeaders = {
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${user.token}`,
  };

  // 1. Read Seat Map
  const seatMapRes = http.get(`${BASE_URL}/api/v1/events/${EVENT_ID}/seats`);
  check(seatMapRes, { 'seat map status 200': (r) => r.status === 200 });

  sleep(0.05);

  // 2. Each user books their corresponding VIP seat A1..A10
  const seatIndex = __VU; // 1 to 10
  const seatId = `018f9e61-7e32-7230-bc2d-56543b5701${seatIndex < 10 ? '0' + seatIndex : seatIndex}`;

  const holdPayload = JSON.stringify({
    event_id: EVENT_ID,
    seat_id: seatId,
    ticket_category_id: '018f9e61-7e32-7230-bc2d-56543b578c02',
    price_cents: 1500000,
  });

  const startTime = Date.now();
  const holdRes = http.post(`${BASE_URL}/api/v1/bookings/hold`, holdPayload, { headers: authHeaders });
  seatHoldLatency.add(Date.now() - startTime);

  if (holdRes.status === 201) {
    holdSuccessRate.add(1);
    const booking = JSON.parse(holdRes.body);

    // 3. Confirm Payment
    const payRes = http.post(`${BASE_URL}/api/v1/payments/charge`, JSON.stringify({
      booking_id: booking.booking_id,
      amount_cents: 1500000,
      currency: 'INR',
      payment_method: 'UPI',
    }), {
      headers: Object.assign({}, authHeaders, { 'Idempotency-Key': `idemp-${booking.booking_id}` }),
    });

    check(payRes, { 'payment confirmed 200': (r) => r.status === 200 });
  } else if (holdRes.status === 409 || holdRes.status === 429) {
    holdSuccessRate.add(0);
  }

  sleep(0.5);
}
