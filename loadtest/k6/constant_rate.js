// Open workload: a fixed number of requests per second, whether or not the
// server keeps up. Used for most experiments.
//
//   docker compose --profile loadtest run --rm k6 run /scripts/constant_rate.js
//   docker compose --profile loadtest run --rm -e RATE=50 -e BULK=100 k6 run /scripts/constant_rate.js
import { send, counters, verifySaved } from './lib.js';

const RATE = parseInt(__ENV.RATE || '200', 10); // requests per second
const DURATION = __ENV.DURATION || '60s';
const WARMUP = __ENV.WARMUP || '30s';

export const options = {
  scenarios: {
    warmup: {
      executor: 'constant-arrival-rate',
      rate: RATE, timeUnit: '1s', duration: WARMUP,
      preAllocatedVUs: 50, maxVUs: 2000,
      exec: 'run',
    },
    measure: {
      executor: 'constant-arrival-rate',
      rate: RATE, timeUnit: '1s', duration: DURATION, startTime: WARMUP,
      preAllocatedVUs: 50, maxVUs: 2000,
      exec: 'run',
    },
  },
  // Judged on the measured part only.
  thresholds: {
    'http_req_duration{scenario:measure}': ['p(95)<200', 'p(99)<500'],
    'http_req_failed{scenario:measure}': ['rate<0.01'],
    'dropped_iterations': ['count==0'], // k6 couldn't keep the rate: the client, not the server, is the limit
    checks: ['rate>0.99'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function setup() { return counters(); }
export function run() { send(); }
export function teardown(before) { verifySaved(before); }
