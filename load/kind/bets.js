// The load of the kind stand (load/kind): bets through web-proxy, as the
// site's players place them, in steps of a rate, and the pages of the site
// beside them. It runs as a Job in the namespace of the stand, where web-proxy
// is the one Service it may reach.
//
// setup signs the players of the run up in one brand, signs each in once and
// tops it up. Each VU then plays one of them: it signs in, renews its token
// before it runs out, reads the open selections of the catalog, those of the
// matches not yet started, and bets 1 in the currency of the brand at the
// lowest odds the line gives, so that the odds never refuse a bet. The pages, when SITE_RATE asks for them, warm the
// server of the site up for SITE_WARMUP_SECONDS first and go on beside the
// bets.
//
// The bets go in STEPS steps of STEP_SECONDS each, from START_RATE bets a
// second up by RATE_STEP. A bet is counted in the step it started in, by its
// answer: accepted, refused for its market (MARKET_SUSPENDED, the market
// closed since the catalog was read, and the VU drops the selection), or
// failed: a refusal of any other code, LINE_STALE of a copy of the line that
// falls behind among them, any other status, or no answer. The time of a bet
// is that of the accepted ones. With ABORT_ON_ERROR=true the first failure
// ends the run: the step it fell in is past the limit.
//
// The key of every bet starts with RUN-bet-, so the program finds the run's
// bets in the database. A bet that failed may still be placed, and its key is
// printed on a line of its own, KIND_LOAD_UNANSWERED and the key, for the
// program to tell such a bet from a lost one. handleSummary prints one line,
// KIND_LOAD_SUMMARY and the summary as JSON, which the program reads from the
// log of the Job.

import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

const number = (name) => {
  const value = parseInt(__ENV[name], 10);
  if (Number.isNaN(value)) {
    throw new Error(`${name} is not a number: ${__ENV[name]}`);
  }
  return value;
};

const proxy = __ENV.PROXY_URL;
const brandHost = __ENV.BRAND_HOST;
const brandID = __ENV.BRAND_ID;
const currency = __ENV.CURRENCY;
const run = __ENV.RUN;
const password = __ENV.PLAYER_PASSWORD;
const players = number('PLAYERS');
const startRate = number('START_RATE');
const rateStep = number('RATE_STEP');
const steps = number('STEPS');
const stepSeconds = number('STEP_SECONDS');
const maxVUs = number('MAX_VUS');
const siteRate = number('SITE_RATE');
const warmupSeconds = number('SITE_WARMUP_SECONDS');
const abortOnError = __ENV.ABORT_ON_ERROR === 'true';

// The lowest odds the line writes: a bet at them passes at any odds of an
// open market and is fixed at them.
const lowestOdds = '1.01';
// A token is renewed at this share of its life, well before it runs out.
const renewAt = 0.7;
// The selections a VU bets on are read again this often, and at once when it
// has dropped every one.
const selectionsMaxAgeMs = 60 * 1000;
// What setup tops every player up with: more than any run stakes.
const topUp = '1000000';

// The answers a bet is counted by: accepted, a refusal by its code, a class
// of status, or none at all. Each has its count of each step in the
// summary, which the program reads.
const answers = [
  'accepted', 'MARKET_SUSPENDED', 'ODDS_CHANGED', 'LINE_STALE', 'INSUFFICIENT_FUNDS', 'LIMIT_EXCEEDED', 'PLAYER_BLOCKED',
  'other_refusal', 'status_401', 'status_429', 'status_4xx', 'status_5xx', 'no_answer', 'no_selection',
];

const betDuration = new Trend('bet_duration', true);
const betsSent = new Counter('bets_sent');
const betAnswers = new Counter('bet_answers');
const betErrors = new Counter('bet_errors');
const pageDuration = new Trend('page_duration', true);
const pageErrors = new Counter('page_errors');

const loadSeconds = steps * stepSeconds;

function betStages() {
  const stages = [];
  for (let i = 0; i < steps; i++) {
    const rate = startRate + i * rateStep;
    if (i > 0) {
      stages.push({ target: rate, duration: '0s' });
    }
    stages.push({ target: rate, duration: `${stepSeconds}s` });
  }
  return stages;
}

// The thresholds of every step make k6 keep each step's numbers apart in
// the summary; they always hold. Only the one on the failures ends a run.
function thresholds() {
  const t = {
    bet_errors: abortOnError ? [{ threshold: 'count==0', abortOnFail: true }] : ['count>=0'],
  };
  for (let i = 0; i < steps; i++) {
    t[`bet_duration{step:${i}}`] = ['p(99)>=0'];
    t[`bets_sent{step:${i}}`] = ['count>=0'];
    for (const answer of answers) {
      t[`bet_answers{step:${i},answer:${answer}}`] = ['count>=0'];
    }
  }
  return t;
}

const scenarios = {
  bets: {
    executor: 'ramping-arrival-rate',
    exec: 'bet',
    startRate,
    timeUnit: '1s',
    startTime: `${warmupSeconds}s`,
    stages: betStages(),
    // A VU plays one player, so as many VUs as players from the start: with
    // fewer, a few players would place every bet and reach BFF's limit of
    // a player, 20 a second.
    preAllocatedVUs: Math.min(maxVUs, players),
    maxVUs,
  },
};
if (siteRate > 0) {
  scenarios.pages = {
    executor: 'constant-arrival-rate',
    exec: 'page',
    rate: siteRate,
    timeUnit: '1s',
    duration: `${warmupSeconds + loadSeconds}s`,
    preAllocatedVUs: 10,
    maxVUs: 50,
  };
}

export const options = {
  scenarios,
  thresholds: thresholds(),
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
  setupTimeout: '15m',
  discardResponseBodies: true,
};

const headers = (token) => {
  const h = { Host: brandHost, 'Content-Type': 'application/json' };
  if (token) {
    h.Authorization = `Bearer ${token}`;
  }
  return h;
};

const emailOf = (n) => `kind-${run}-${n}@example.test`;

function post(path, body, token, key, name, responseType = 'text') {
  const h = headers(token);
  if (key) {
    h['Idempotency-Key'] = key;
  }
  return http.post(`${proxy}/api${path}`, JSON.stringify(body), { headers: h, responseType, tags: { name } });
}

function mustOK(response, what) {
  if (response.status < 200 || response.status > 299) {
    throw new Error(`${what}: status ${response.status}, ${response.body}`);
  }
  return response.body ? JSON.parse(response.body) : {};
}

// setup signs every player up, signs it in and tops it up, a batch at a time.
export function setup() {
  const batch = 20;
  for (let first = 0; first < players; first += batch) {
    const ns = [];
    for (let n = first; n < Math.min(players, first + batch); n++) {
      ns.push(n);
    }
    const signUps = http.batch(ns.map((n) => ['POST', `${proxy}/api/signup`, JSON.stringify({
      brand_id: brandID, full_name: `Kind Player ${n}`, email: emailOf(n), currency, password,
    }), { headers: { ...headers(), 'Idempotency-Key': `${run}-signup-${n}` }, responseType: 'text', tags: { name: 'POST /signup' } }]));
    signUps.forEach((r, i) => mustOK(r, `POST /signup of player ${ns[i]}`));
    const signIns = http.batch(ns.map((n) => ['POST', `${proxy}/api/signin`, JSON.stringify({
      brand_id: brandID, email: emailOf(n), password,
    }), { headers: headers(), responseType: 'text', tags: { name: 'POST /signin' } }]));
    const tokens = signIns.map((r, i) => mustOK(r, `POST /signin of player ${ns[i]}`).access_token);
    const topUps = http.batch(ns.map((n, i) => ['POST', `${proxy}/api/deposits`, JSON.stringify({ amount: topUp, currency }),
      { headers: { ...headers(tokens[i]), 'Idempotency-Key': `${run}-deposit-${n}` }, responseType: 'text', tags: { name: 'POST /deposits' } }]));
    topUps.forEach((r, i) => mustOK(r, `POST /deposits of player ${ns[i]}`));
  }
  return { setupEnd: Date.now() };
}

// The player of this VU and the selections it bets on.
let me = null;
let selections = [];
let selectionsAt = 0;

function signedIn() {
  const now = Date.now();
  if (me !== null && now < me.renewAt) {
    return me.access;
  }
  let answer = null;
  if (me !== null) {
    const renewed = post('/token/refresh', { refresh_token: me.refresh }, null, null, 'POST /token/refresh');
    if (renewed.status === 200) {
      answer = JSON.parse(renewed.body);
    }
  }
  if (answer === null) {
    const n = (exec.vu.idInTest - 1) % players;
    answer = mustOK(post('/signin', { brand_id: brandID, email: emailOf(n), password }, null, null, 'POST /signin'), 'POST /signin');
  }
  me = { access: answer.access_token, refresh: answer.refresh_token, renewAt: now + answer.expires_in * 1000 * renewAt };
  return me.access;
}

function openSelections() {
  const now = Date.now();
  if (selections.length > 0 && now - selectionsAt < selectionsMaxAgeMs) {
    return selections;
  }
  const response = http.get(`${proxy}/api/catalog/events`, { headers: headers(), responseType: 'text', tags: { name: 'GET /catalog/events' } });
  const prematch = [];
  const live = [];
  if (response.status === 200) {
    for (const event of JSON.parse(response.body).events || []) {
      const found = event.state === undefined || event.state === 'EVENT_STATE_PREMATCH' ? prematch : live;
      for (const market of event.markets || []) {
        if (market.status === undefined || market.status === 'MARKET_STATUS_OPEN') {
          for (const selection of market.selections || []) {
            found.push(selection.selection_id);
          }
        }
      }
    }
  }
  // The markets of a match before its start stay open; those of a live
  // match the line suspends and opens again by the second, faster than the
  // catalog follows, and a bet on one of them is refused a time in five.
  selections = prematch.length > 0 ? prematch : live;
  selectionsAt = now;
  return selections;
}

// stepNow is the step of the bets a bet that starts now falls in.
function stepNow() {
  const elapsed = Date.now() - exec.scenario.startTime;
  return String(Math.min(steps - 1, Math.max(0, Math.floor(elapsed / (stepSeconds * 1000)))));
}

// answerOf names the answer to a bet, one of answers.
function answerOf(response) {
  switch (true) {
    case response.status === 201:
      return 'accepted';
    case response.status === 422: {
      const code = JSON.parse(response.body).code;
      return answers.includes(code) ? code : 'other_refusal';
    }
    case response.status === 0:
      return 'no_answer';
    case response.status === 401 || response.status === 429:
      return `status_${response.status}`;
    case response.status >= 500:
      return 'status_5xx';
  }
  return 'status_4xx';
}

export function bet() {
  const token = signedIn();
  const open = openSelections();
  const step = stepNow();
  betsSent.add(1, { step });
  if (open.length === 0) {
    betAnswers.add(1, { step, answer: 'no_selection' });
    betErrors.add(1);
    return;
  }
  const selection = open[Math.floor(Math.random() * open.length)];
  const key = `${run}-bet-${exec.vu.idInTest}-${exec.scenario.iterationInTest}`;
  const response = post('/bets', {
    selections: [{ selection_id: selection, odds: lowestOdds, odds_version: 1 }],
    stake: '1',
    currency,
  }, token, key, 'POST /bets');
  const answer = answerOf(response);
  betAnswers.add(1, { step, answer });
  switch (answer) {
    case 'accepted':
      betDuration.add(response.timings.duration, { step });
      break;
    case 'MARKET_SUSPENDED':
      selections = selections.filter((id) => id !== selection);
      break;
    default:
      betErrors.add(1);
      // A refusal placed nothing; a bet with no answer or another status
      // may have been placed all the same.
      if (response.status !== 422) {
        console.log(`KIND_LOAD_UNANSWERED ${key}`);
      }
  }
}

export function page() {
  const paths = ['/', '/live', '/rules'];
  const path = paths[exec.scenario.iterationInTest % paths.length];
  const response = http.get(`${proxy}${path}`, { headers: { Host: brandHost }, tags: { name: `GET ${path}` } });
  pageDuration.add(response.timings.duration);
  if (response.status !== 200) {
    pageErrors.add(1);
  }
}

// handleSummary prints the summary on one line the program finds in the log.
export function handleSummary(data) {
  return { stdout: `KIND_LOAD_SUMMARY ${JSON.stringify(data)}\n` };
}
