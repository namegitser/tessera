// Shared request for the k6 scenarios (P09 deep dive §13). Real feature rows (17 March export),
// not one repeated payload: caches and branch predictors would flatter a single row.
import http from 'k6/http';
import { check } from 'k6';

const prices = JSON.parse(open('./fixtures/prices.json'));
const BASE = __ENV.BASE_URL || 'http://localhost:8085';

export function predictPrice() {
  const entity = prices[Math.floor(Math.random() * prices.length)];
  const res = http.post(`${BASE}/v1/models/price-anomaly/predict`, JSON.stringify({ entity }),
    { headers: { 'Content-Type': 'application/json' }, tags: { endpoint: 'predict' } });
  check(res, { 'status 200': (r) => r.status === 200 });
}
