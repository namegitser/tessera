// Ramp to saturation (P09 step 19): where does p99 cross 50 ms (the knee)? The autoscaling target
// is ~70% of the knee. Doc: 50 -> 1,000 req/s over 15 min; laptop: TARGET/DURATION overrides.
import { predictPrice } from './common.js';

export const options = {
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate', startRate: 50, timeUnit: '1s',
      preAllocatedVUs: 100, maxVUs: 1500,
      stages: [{ target: Number(__ENV.TARGET || 1000), duration: __ENV.DURATION || '15m' }],
    },
  },
  thresholds: { http_req_failed: ['rate<0.01'] },  // reported, not gated: the point is the knee
  summaryTrendStats: ['avg', 'p(50)', 'p(90)', 'p(99)', 'max'],
};

export default predictPrice;
