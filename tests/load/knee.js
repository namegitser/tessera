// Steps of fixed rate, one p99 per step (P09 step 19): the knee is the last rate whose p99 stays
// under 50 ms. Tags let the summary report each step separately.
import { predictPrice } from './common.js';

const RATES = (__ENV.RATES || '50,100,150,200,250,300').split(',').map(Number);
const STEP = __ENV.STEP || '30s';
export const options = { scenarios: {}, summaryTrendStats: ['p(50)', 'p(99)'], thresholds: {} };
RATES.forEach((rate, i) => {
  options.scenarios[`r${rate}`] = {
    executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: STEP,
    startTime: `${i * (parseInt(STEP, 10) + 5)}s`, preAllocatedVUs: 50, maxVUs: 600,
    tags: { step: `r${rate}` },
  };
  options.thresholds[`http_req_duration{step:r${rate}}`] = ['p(99)<50'];  // reported per step
});

export default predictPrice;
