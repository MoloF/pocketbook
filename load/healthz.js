// Scenario of `make load`: requests at a constant rate. With the bets of a
// profile they go through BFF to the catalog, as users of the run; without,
// to GET /healthz of wallet-service.
//
// The harness in load/soak runs this script and judges the result. It reads
// the profile (smoke, soak, soak-ci, e2e or demo) from healthz.budgets.json
// and passes the numbers here, so each of them is written down once:
//
//   BASE_URL      BFF, or the service, for example http://127.0.0.1:8084
//   RATE          requests per second
//   DURATION      length of the run, for example 300s
//   HANG_TIMEOUT  a request with no reply within this time is a hang
//   SUMMARY       file the result is written to
//
// The users of the catalog come in the environment of k6, never on its
// command line: CATALOG_USERS, email:password pairs separated by commas, of
// players of the brand CATALOG_BRAND. They sign in through POST /signin of
// BFF by their email and renew their tokens through POST /token/refresh
// (PR-100308): the realm gives a player no token of its own. Each request
// goes as the next user in turn, so that none of them reaches the limit of
// requests of BFF.

import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

// A request that got anything but 200, a hang included; for an event of
// the catalog, 404 is no error: the event ended since its list was read.
const errors = new Counter('healthz_errors');
// A request that got no reply within HANG_TIMEOUT.
const hangs = new Counter('healthz_hangs');
// The requests of the scenario and their time: the sign-ins of the users
// are not among them.
const requests = new Counter('scenario_requests');
const duration = new Trend('scenario_duration', true);
const gone = new Counter('catalog_events_gone');

// Error code k6 gives a request that ran into its timeout.
const REQUEST_TIMEOUT = 1050;
// A token is renewed this long before it expires.
const RENEW_BEFORE_MS = 60000;

const users = (__ENV.CATALOG_USERS || '')
  .split(',')
  .filter((pair) => pair !== '')
  .map((pair) => {
    const at = pair.indexOf(':');
    return { email: pair.slice(0, at), password: pair.slice(at + 1) };
  });
const throughBFF = users.length > 0;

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

// signIn returns the tokens of a user from a route of BFF: POST /signin by
// its email and password, or POST /token/refresh by the refresh token of
// the ones before. A sign-in that fails is an error of the run and returns
// null; the request it was for is not sent.
function signIn(route, body) {
  const response = http.post(`${__ENV.BASE_URL}${route}`, JSON.stringify(body), {
    responseType: 'text',
    timeout: __ENV.HANG_TIMEOUT,
    headers: { 'Content-Type': 'application/json' },
    tags: { name: route },
  });
  if (response.status !== 200) {
    errors.add(1);
    return null;
  }
  const answer = response.json();
  return {
    access: answer.access_token,
    refresh: answer.refresh_token,
    expiresAt: Date.now() + answer.expires_in * 1000,
  };
}

function byPassword(user) {
  return signIn('/signin', { brand_id: __ENV.CATALOG_BRAND, email: user.email, password: user.password });
}

// setup signs every user in once; each virtual user renews its own copies
// of the tokens.
export function setup() {
  return { tokens: users.map(byPassword) };
}

let tokens = null;
let eventIds = [];
// requestsOfThisUser counts the requests of this virtual user: it reads the
// list every other one of its own, so that the ids it reads one event by
// are never older than its last two requests.
let requestsOfThisUser = 0;

export default function (data) {
  if (!throughBFF) {
    measure(http.get(`${__ENV.BASE_URL}/healthz`, { timeout: __ENV.HANG_TIMEOUT }), false);
    return;
  }
  if (tokens === null) {
    tokens = data.tokens.map((token) => (token === null ? null : Object.assign({}, token)));
  }
  const which = exec.scenario.iterationInTest % tokens.length;
  // A user without a token signs in by its password again; one whose
  // token is about to expire renews it.
  if (tokens[which] === null) {
    tokens[which] = byPassword(users[which]);
  } else if (Date.now() > tokens[which].expiresAt - RENEW_BEFORE_MS) {
    tokens[which] = signIn('/token/refresh', { refresh_token: tokens[which].refresh });
  }
  if (tokens[which] === null) {
    return;
  }
  const params = { timeout: __ENV.HANG_TIMEOUT, headers: { Authorization: `Bearer ${tokens[which].access}` } };

  // Every second request of this virtual user reads one event of the list
  // it read last; the others read the list.
  requestsOfThisUser++;
  if (requestsOfThisUser % 2 === 0 && eventIds.length > 0) {
    const id = eventIds[Math.floor(Math.random() * eventIds.length)];
    measure(http.get(`${__ENV.BASE_URL}/catalog/events/${id}`, Object.assign({ tags: { name: 'catalog-event' } }, params)), true);
    return;
  }
  const response = http.get(`${__ENV.BASE_URL}/catalog/events`, Object.assign({ responseType: 'text', tags: { name: 'catalog' } }, params));
  measure(response, false);
  if (response.status === 200) {
    eventIds = (response.json().events || []).map((event) => event.event_id);
  }
}

function measure(response, oneEvent) {
  requests.add(1);
  duration.add(response.timings.duration);
  if (response.error_code === REQUEST_TIMEOUT) {
    hangs.add(1);
  }
  if (oneEvent && response.status === 404) {
    gone.add(1);
    return;
  }
  if (response.status !== 200) {
    errors.add(1);
  }
}

// count reads a counter that has no value at all until it is first added to.
function count(data, name) {
  const metric = data.metrics[name];
  return metric ? metric.values.count : 0;
}

export function handleSummary(data) {
  const metric = data.metrics.scenario_duration;
  const latency = metric ? metric.values : {};
  const summary = {
    requests: count(data, 'scenario_requests'),
    errors: count(data, 'healthz_errors'),
    hangs: count(data, 'healthz_hangs'),
    dropped: count(data, 'dropped_iterations'),
    events_gone: count(data, 'catalog_events_gone'),
    latency_ms: {
      p50: latency.med,
      p95: latency['p(95)'],
      p99: latency['p(99)'],
      worst: latency.max,
    },
  };
  return { [__ENV.SUMMARY]: JSON.stringify(summary, null, 2) };
}
