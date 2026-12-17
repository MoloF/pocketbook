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
//   RETRY_TRIES, RETRY_FIRST_MS, RETRY_CEILING_MS
//                 how a sign-in or a renewal BFF answered 503 is repeated:
//                 the harness repeats its own the same way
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
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { firstRenewal, retryPause } from './tokens.js';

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
// Sign-in and renewal repeats after a 503, by route: no errors unless the
// last try fails too.
const repeats = {
  '/signin': new Counter('signin_retries'),
  '/token/refresh': new Counter('refresh_retries'),
};

// Error code k6 gives a request that ran into its timeout.
const REQUEST_TIMEOUT = 1050;
// A token is renewed this long before it expires at the latest.
const RENEW_BEFORE_MS = 60000;
const RETRY_TRIES = Number(__ENV.RETRY_TRIES);
const RETRY_FIRST_MS = Number(__ENV.RETRY_FIRST_MS);
const RETRY_CEILING_MS = Number(__ENV.RETRY_CEILING_MS);

const users = (__ENV.CATALOG_USERS || '')
  .split(',')
  .filter((pair) => pair !== '')
  .map((pair) => {
    const at = pair.indexOf(':');
    return { email: pair.slice(0, at), password: pair.slice(at + 1) };
  });
const throughBFF = users.length > 0;
// A missing number would make NaN, and NaN would stop every repeat without
// a word: the run would then count each 503 as an error.
if (throughBFF) {
  for (const [name, value] of Object.entries({ RETRY_TRIES, RETRY_FIRST_MS, RETRY_CEILING_MS })) {
    if (!Number.isInteger(value) || value <= 0) {
      throw new Error(`${name} is ${__ENV[name]}, want a positive integer`);
    }
  }
}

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

// signIn returns a user's tokens from a BFF route: POST /signin by email and
// password, or POST /token/refresh by the previous refresh token. BFF
// answers 503 when its Keycloak call does not fit BFF_KEYCLOAK_TIMEOUT, the
// wait for one of its two connections included, or when its limit on
// token-free routes is full; a client repeats the request then. A sign-in
// whose last try fails is a run error and returns null; the request it was
// for is not sent.
function signIn(route, body) {
  for (let tries = 1; ; tries++) {
    const response = http.post(`${__ENV.BASE_URL}${route}`, JSON.stringify(body), {
      responseType: 'text',
      timeout: __ENV.HANG_TIMEOUT,
      headers: { 'Content-Type': 'application/json' },
      tags: { name: route },
    });
    if (response.status === 503 && tries < RETRY_TRIES) {
      sleep(retryPause(tries, RETRY_FIRST_MS, RETRY_CEILING_MS) / 1000);
      repeats[route].add(1);
      continue;
    }
    if (response.status !== 200) {
      errors.add(1);
      return null;
    }
    const answer = response.json();
    const issuedAt = Date.now();
    return {
      access: answer.access_token,
      refresh: answer.refresh_token,
      issuedAt,
      expiresAt: issuedAt + answer.expires_in * 1000,
    };
  }
}

function byPassword(user) {
  return signIn('/signin', { brand_id: __ENV.CATALOG_BRAND, email: user.email, password: user.password });
}

// withFirstRenewal gives tokens signed in by a password the time of their
// first renewal, drawn for this virtual user (firstRenewal).
function withFirstRenewal(token) {
  if (token === null) {
    return null;
  }
  return Object.assign({}, token, {
    renewAt: firstRenewal(token.issuedAt, token.expiresAt, RENEW_BEFORE_MS, Math.random()),
  });
}

// renew renews the tokens by their refresh token; the renewed ones are
// renewed again a period later, which keeps the renewals as far apart as
// their first ones were.
function renew(token) {
  const renewed = signIn('/token/refresh', { refresh_token: token.refresh });
  if (renewed !== null) {
    renewed.renewAt = renewed.expiresAt - RENEW_BEFORE_MS;
  }
  return renewed;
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
    tokens = data.tokens.map(withFirstRenewal);
  }
  const which = exec.scenario.iterationInTest % tokens.length;
  // A user without a token signs in by its password again; one whose
  // time of renewal has come renews it.
  if (tokens[which] === null) {
    tokens[which] = withFirstRenewal(byPassword(users[which]));
  } else if (Date.now() >= tokens[which].renewAt) {
    tokens[which] = renew(tokens[which]);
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
    signin_retries: count(data, 'signin_retries'),
    refresh_retries: count(data, 'refresh_retries'),
    latency_ms: {
      p50: latency.med,
      p95: latency['p(95)'],
      p99: latency['p(99)'],
      worst: latency.max,
    },
  };
  return { [__ENV.SUMMARY]: JSON.stringify(summary, null, 2) };
}
