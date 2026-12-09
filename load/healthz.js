// Scenario of `make load`: GET /healthz of wallet-service at a constant rate.
//
// The harness in load/soak runs this script and judges the result. It reads
// the profile (smoke or soak) from healthz.budgets.json and passes the numbers
// here, so each of them is written down once:
//
//   BASE_URL      address of the service, for example http://127.0.0.1:8081
//   RATE          requests per second
//   DURATION      length of the run, for example 300s
//   HANG_TIMEOUT  a request with no reply within this time is a hang
//   SUMMARY       file the result is written to

import http from 'k6/http';
import { Counter } from 'k6/metrics';

// A request that got anything but 200, a hang included.
const errors = new Counter('healthz_errors');
// A request that got no reply within HANG_TIMEOUT.
const hangs = new Counter('healthz_hangs');

// Error code k6 gives a request that ran into its timeout.
const REQUEST_TIMEOUT = 1050;

export const options = {
  scenarios: {
    healthz: {
      // Requests start at the given rate whether or not the earlier ones
      // have been answered: a slow service does not slow the load down, it
      // gets a queue.
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE),
      timeUnit: '1s',
      duration: __ENV.DURATION,
      // One virtual user is busy for as long as its request runs. A healthy
      // service keeps one or two busy; the rest is headroom for slow
      // replies. When all are busy, k6 drops requests, and the run then
      // misses its rate budget.
      preAllocatedVUs: 50,
      maxVUs: 50,
    },
  },
  discardResponseBodies: true,
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const response = http.get(`${__ENV.BASE_URL}/healthz`, { timeout: __ENV.HANG_TIMEOUT });
  if (response.status !== 200) {
    errors.add(1);
  }
  if (response.error_code === REQUEST_TIMEOUT) {
    hangs.add(1);
  }
}

// count reads a counter that has no value at all until it is first added to.
function count(data, name) {
  const metric = data.metrics[name];
  return metric ? metric.values.count : 0;
}

export function handleSummary(data) {
  const duration = data.metrics.http_req_duration.values;
  const summary = {
    requests: count(data, 'http_reqs'),
    errors: count(data, 'healthz_errors'),
    hangs: count(data, 'healthz_hangs'),
    dropped: count(data, 'dropped_iterations'),
    latency_ms: {
      p50: duration.med,
      p95: duration['p(95)'],
      p99: duration['p(99)'],
      worst: duration.max,
    },
  };
  return { [__ENV.SUMMARY]: JSON.stringify(summary, null, 2) };
}
