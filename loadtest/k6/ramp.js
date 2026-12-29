// Steps the arrival rate up until the server can't keep up (experiment E6).
// The test stops early once more than 1% of requests fail or p99 latency
// passes 500 ms. The last step that passed is the maximum sustainable rate.
//
//   docker compose --profile loadtest run --rm -e START=200 -e STEP=200 -e STEPS=10 k6 run /scripts/ramp.js
import { send, counters, verifySaved } from './lib.js';

const START = parseInt(__ENV.START || '200', 10);
const STEP = parseInt(__ENV.STEP || '200', 10);
const STEPS = parseInt(__ENV.STEPS || '10', 10);
const HOLD = __ENV.HOLD || '30s';

const stages = [];
for (let i = 0; i < STEPS; i++) {
  const rate = START + i * STEP;
  stages.push({ target: rate, duration: '5s' }, { target: rate, duration: HOLD });
}

export const options = {
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: START, timeUnit: '1s', stages,
      preAllocatedVUs: 100, maxVUs: 3000,
      exec: 'run',
    },
  },
  thresholds: {
    http_req_failed: [{ threshold: 'rate<0.01', abortOnFail: true, delayAbortEval: '10s' }],
    http_req_duration: [{ threshold: 'p(99)<500', abortOnFail: true, delayAbortEval: '10s' }],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export function setup() { return counters(); }
export function run() { send(); }
export function teardown(before) { verifySaved(before); }
