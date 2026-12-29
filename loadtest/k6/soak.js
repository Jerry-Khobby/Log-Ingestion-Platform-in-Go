// Holds a steady rate for a long time to catch memory growth or slow leaks.
// The plan runs it for 30 minutes at 70% of the maximum found by ramp.js.
// Watch the dashboard's memory and queue panels while it runs.
//
//   docker compose --profile loadtest run --rm -e RATE=700 -e DURATION=30m k6 run /scripts/soak.js
import { send, counters, verifySaved } from './lib.js';

export const options = {
  scenarios: {
    soak: {
      executor: 'constant-arrival-rate',
      rate: parseInt(__ENV.RATE || '200', 10), timeUnit: '1s',
      duration: __ENV.DURATION || '30m',
      preAllocatedVUs: 50, maxVUs: 2000,
      exec: 'run',
    },
  },
  thresholds: {
    http_req_duration: ['p(99)<500'],
    http_req_failed: ['rate<0.01'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function setup() { return counters(); }
export function run() { send(); }
export function teardown(before) { verifySaved(before); }
