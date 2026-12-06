// Baseline (P09 step 19): constant arrival rate, open model (requests go out on schedule whether
// or not earlier ones finished: no coordinated omission). The doc's 10 min at 200 req/s; the
// laptop run uses DURATION=2m. Thresholds = the SLO: k6 exits non-zero if they fail.
import { predictPrice } from './common.js';

export const options = {
  scenarios: {
    baseline: {
      executor: 'constant-arrival-rate', rate: Number(__ENV.RATE || 200), timeUnit: '1s',
      duration: __ENV.DURATION || '10m', preAllocatedVUs: 50, maxVUs: 400,
    },
  },
  thresholds: {
    'http_req_duration{expected_response:true}': ['p(50)<10', 'p(99)<50'],
    http_req_failed: ['rate<0.001'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(90)', 'p(99)', 'max'],
};

export default predictPrice;
