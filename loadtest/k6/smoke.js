// Smoke tests from the original spec: 10, 50, 100 and 200 virtual users, one
// after another, each sending as fast as it gets answers. This is a closed
// workload, so it shows that the service works under concurrency, not how
// fast it is; use constant_rate.js for measurements.
//
//   docker compose --profile loadtest run --rm k6 run /scripts/smoke.js
import { send, counters, verifySaved } from './lib.js';

const STEP = __ENV.STEP_DURATION || '15s';
const seconds = parseInt(STEP, 10);

const scenarios = {};
[10, 50, 100, 200].forEach((vus, i) => {
  scenarios[`vus_${vus}`] = {
    executor: 'constant-vus', vus, duration: STEP,
    startTime: `${i * seconds}s`, exec: 'run',
  };
});

export const options = {
  scenarios,
  thresholds: {
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function setup() { return counters(); }
export function run() { send(); }
export function teardown(before) { verifySaved(before); }
