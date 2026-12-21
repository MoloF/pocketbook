// The load of the kind stand (load/kind): bets through web-proxy, as the
// site's players place them, in steps of a rate, and the pages of the site
// beside them. It runs as a Job in the namespace of the stand, where web-proxy
// is the one Service it may reach.
//
// setup signs the players of the run up in one brand, signs each in once and
// tops it up. Each VU then plays one of them: it signs in, renews its token
// before it runs out, reads the open selections of the catalog with it,
// those of the matches not yet started, and bets 1 in the currency of the
// brand at the lowest odds the line gives, so that the odds never refuse a
// bet. The pages, when SITE_RATE asks for them, warm the server of the site
// up for SITE_WARMUP_SECONDS first and go on beside the bets.
//
// The bets go in STEPS steps of STEP_SECONDS each, from START_RATE bets a
// second up by RATE_STEP. A bet is counted in the step it started in, by its
// answer: accepted, refused for its market (MARKET_SUSPENDED, the market
// closed since the catalog was read, and the VU drops the selection), or
// failed: a refusal of any other code, LINE_STALE of a copy of the line that
// falls behind among them, any other status, no answer, or a sign-in or a
// read of the catalog before the bet that failed. The time of a bet is that
// of the accepted ones. With ABORT_ON_ERROR=true the first failure ends the
// run: the step it fell in is past the limit.
//
// The key of every bet starts with RUN-bet-, so the program finds the run's
// bets in the database. A bet that failed may still be placed, and its key is
// printed on a line of its own, KIND_LOAD_UNANSWERED and the key, for the
// program to tell such a bet from a lost one. handleSummary prints one line,
// KIND_LOAD_SUMMARY and the summary as JSON, which the program reads from the
// log of the Job.
//
// With SCENARIO=true the run is the background of a failure scenario, and
// the bets go as a client goes: a bet with no answer, 502, 503, 504 or 409
// IN_PROGRESS is sent again with the same key, retryTries times at most, the
// first pause retryFirstMs and each after twice as long up to retryMaxMs.
// One line per logical bet, KIND_LOAD_BET and its attempts, each with its
// key, start, length and answer, one line per page, KIND_LOAD_PAGE, and one
// per event of the SOCKETS WebSocket clients of realtime-service,
// KIND_LOAD_WS, let the program split what the client saw by the phases of
// the fault.

import http from 'k6/http';
import ws from 'k6/ws';
import { sleep } from 'k6';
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
const signInSeconds = number('SIGNIN_SECONDS');
const abortOnError = __ENV.ABORT_ON_ERROR === 'true';
const scenarioMode = __ENV.SCENARIO === 'true';
const sockets = number('SOCKETS');

// The lowest odds the line writes: a bet at them passes at any odds of an
// open market and is fixed at them.
const lowestOdds = '1.01';
// A token is renewed at a share of its life drawn between these, well
// before it runs out: the players sign in together, and renewing together
// would be a burst of requests without a token every few minutes.
const renewFrom = 0.5;
const renewTo = 0.8;
// The selections a VU bets on are read again this often, and at once when it
// has dropped every one. A read that failed, or found nothing, is not tried
// again before catalogRetryMs: the VU must not hammer the catalog.
const selectionsMaxAgeMs = 60 * 1000;
const catalogRetryMs = 5 * 1000;
// BFF serves at most 32 requests without a token at once
// (BFF_OPEN_MAX_IN_FLIGHT) and refuses the next with 503. Every VU signs its
// player in before the bets, a burst of as many sign-ins as players no site
// sees, so such a refusal is waited out and the request sent again,
// openTries times at most, twice as late each time up to openBackoffMax.
const openTries = 8;
const openBackoffSeconds = 0.25;
const openBackoffMax = 4;
// What setup tops every player up with: more than any run stakes.
const topUp = '1000000';
// The client of a failure scenario repeats a bet that got no answer or a
// refusal for the moment: retryTries attempts, the pauses between them from
// retryFirstMs doubling up to retryMaxMs. An attempt waits betTimeout for its
// answer, past what web-proxy waits for BFF.
const retryTries = 5;
const retryFirstMs = 250;
const retryMaxMs = 4000;
const betTimeout = '20s';
// A WebSocket client that was refused or closed connects again after
// socketRetryMs, doubled on every refusal in a row up to socketRetryMaxMs.
const socketRetryMs = 1000;
const socketRetryMaxMs = 8000;

// The answers a bet is counted by: accepted, a refusal by its code, or, for
// the bet, the sign-in of its player and the read of the catalog before it,
// a class of status or no answer at all; no_selection is a catalog read
// that found nothing open to bet on. Each has its count of each step in the
// summary, which the program reads.
const statusClasses = ['401', '429', '4xx', '5xx', 'no_answer'];
const answers = [
  'accepted', 'MARKET_SUSPENDED', 'ODDS_CHANGED', 'LINE_STALE', 'INSUFFICIENT_FUNDS', 'LIMIT_EXCEEDED', 'PLAYER_BLOCKED',
  'other_refusal', 'no_selection',
  ...['bet', 'signin', 'catalog'].flatMap((what) => statusClasses.map((status) => `${what}_${status}`)),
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

// Before the bets every VU signs its player in and reads the catalog once,
// for SIGNIN_SECONDS after the warm-up of the site: done in the first step
// of the bets, the burst of sign-ins would take its VUs and its share of
// the rate. The VUs of the bets are the same, and keep what they read.
const scenarios = {
  players: {
    executor: 'per-vu-iterations',
    exec: 'signIn',
    vus: Math.min(maxVUs, players),
    iterations: 1,
    startTime: `${warmupSeconds}s`,
    maxDuration: `${signInSeconds}s`,
    gracefulStop: '0s',
  },
  bets: {
    executor: 'ramping-arrival-rate',
    exec: 'bet',
    startRate,
    timeUnit: '1s',
    startTime: `${warmupSeconds + signInSeconds}s`,
    stages: betStages(),
    // A VU plays one player, so as many VUs as players from the start: with
    // fewer, a few players would place every bet and reach BFF's limit of
    // a player, 20 a second.
    preAllocatedVUs: Math.min(maxVUs, players),
    maxVUs,
  },
};
if (scenarioMode && sockets > 0) {
  scenarios.sockets = {
    executor: 'constant-vus',
    exec: 'socket',
    vus: sockets,
    startTime: `${warmupSeconds + signInSeconds}s`,
    duration: `${loadSeconds}s`,
    gracefulStop: '5s',
  };
}
if (siteRate > 0) {
  scenarios.pages = {
    executor: 'constant-arrival-rate',
    exec: 'page',
    rate: siteRate,
    timeUnit: '1s',
    duration: `${warmupSeconds + signInSeconds + loadSeconds}s`,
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

function post(path, body, token, key, name, responseType = 'text', timeout = '60s') {
  const h = headers(token);
  if (key) {
    h['Idempotency-Key'] = key;
  }
  return http.post(`${proxy}/api${path}`, JSON.stringify(body), { headers: h, responseType, timeout, tags: { name } });
}

function mustOK(response, what) {
  if (response.status < 200 || response.status > 299) {
    throw new Error(`${what}: status ${response.status}, ${response.body}`);
  }
  return response.body ? JSON.parse(response.body) : {};
}

// batchOpen sends requests of routes without a token at once, and each
// BFF refused for its load again on its own.
function batchOpen(requests) {
  return http.batch(requests).map((response, i) => {
    if (response.status !== 503 && response.status !== 429) {
      return response;
    }
    const [method, url, body, params] = requests[i];
    return openRetried(() => http.request(method, url, body, params));
  });
}

// setup signs every player up, signs it in and tops it up, a batch at a
// time: fewer than BFF serves without a token at once.
export function setup() {
  const batch = 20;
  for (let first = 0; first < players; first += batch) {
    const ns = [];
    for (let n = first; n < Math.min(players, first + batch); n++) {
      ns.push(n);
    }
    const signUps = batchOpen(ns.map((n) => ['POST', `${proxy}/api/signup`, JSON.stringify({
      brand_id: brandID, full_name: `Kind Player ${n}`, email: emailOf(n), currency, password,
    }), { headers: { ...headers(), 'Idempotency-Key': `${run}-signup-${n}` }, responseType: 'text', tags: { name: 'POST /signup' } }]));
    signUps.forEach((r, i) => mustOK(r, `POST /signup of player ${ns[i]}`));
    const signIns = batchOpen(ns.map((n) => ['POST', `${proxy}/api/signin`, JSON.stringify({
      brand_id: brandID, email: emailOf(n), password,
    }), { headers: headers(), responseType: 'text', tags: { name: 'POST /signin' } }]));
    const tokens = signIns.map((r, i) => mustOK(r, `POST /signin of player ${ns[i]}`).access_token);
    const topUps = http.batch(ns.map((n, i) => ['POST', `${proxy}/api/deposits`, JSON.stringify({ amount: topUp, currency }),
      { headers: { ...headers(tokens[i]), 'Idempotency-Key': `${run}-deposit-${n}` }, responseType: 'text', tags: { name: 'POST /deposits' } }]));
    topUps.forEach((r, i) => mustOK(r, `POST /deposits of player ${ns[i]}`));
  }
  return { setupEnd: Date.now() };
}

// The player of this VU, the selections it bets on, and why the last read
// of the catalog gave none.
let me = null;
let selections = [];
let selectionsAt = 0;
let catalogFailure = null;

// statusOf names the class of a status that is not the one wanted.
function statusOf(response) {
  switch (true) {
    case response.status === 0:
      return 'no_answer';
    case response.status === 401 || response.status === 429:
      return String(response.status);
    case response.status >= 500:
      return '5xx';
  }
  return '4xx';
}

// openRetried sends a request of a route without a token, and again while
// BFF refuses it for its load.
function openRetried(send) {
  let response = send();
  for (let attempt = 1; attempt < openTries && (response.status === 503 || response.status === 429); attempt++) {
    sleep(Math.min(openBackoffMax, openBackoffSeconds * 2 ** (attempt - 1)) * (0.5 + Math.random()));
    response = send();
  }
  return response;
}

// signedIn returns the token of this VU's player, signing it in or renewing
// its token when it is due, or the answer that kept it from one.
function signedIn() {
  const now = Date.now();
  if (me !== null && now < me.renewAt) {
    return { token: me.access };
  }
  let response = null;
  if (me !== null) {
    response = openRetried(() => post('/token/refresh', { refresh_token: me.refresh }, null, null, 'POST /token/refresh'));
  }
  if (response === null || response.status !== 200) {
    const n = (exec.vu.idInTest - 1) % players;
    response = openRetried(() => post('/signin', { brand_id: brandID, email: emailOf(n), password }, null, null, 'POST /signin'));
  }
  if (response.status !== 200) {
    me = null;
    return { failed: `signin_${statusOf(response)}` };
  }
  const tokens = JSON.parse(response.body);
  const renewAt = renewFrom + Math.random() * (renewTo - renewFrom);
  me = { access: tokens.access_token, refresh: tokens.refresh_token, renewAt: now + tokens.expires_in * 1000 * renewAt };
  return { token: me.access };
}

// signIn readies this VU before the bets: its player signed in, and the
// selections it bets on read. What fails here is tried again by its first
// bet, and counted there.
export function signIn() {
  const player = signedIn();
  if (player.token) {
    openSelections(player.token);
  }
}

// openSelections returns the selections this VU bets on, read again from
// the catalog with the player's token when the list is old or used up, or
// the answer that kept it from any. A list that cannot be read again is
// kept while it lasts.
function openSelections(token) {
  const now = Date.now();
  if (selections.length > 0 && now - selectionsAt < selectionsMaxAgeMs) {
    return { list: selections };
  }
  if (selections.length === 0 && catalogFailure !== null && now - selectionsAt < catalogRetryMs) {
    return { failed: catalogFailure };
  }
  selectionsAt = now;
  const response = http.get(`${proxy}/api/catalog/events`, { headers: headers(token), responseType: 'text', tags: { name: 'GET /catalog/events' } });
  if (response.status !== 200) {
    catalogFailure = `catalog_${statusOf(response)}`;
    return selections.length > 0 ? { list: selections } : { failed: catalogFailure };
  }
  const prematch = [];
  const live = [];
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
  // The markets of a match before its start stay open; those of a live
  // match the line suspends and opens again by the second, faster than the
  // catalog follows, and a bet on one of them is refused a time in five.
  selections = prematch.length > 0 ? prematch : live;
  catalogFailure = selections.length > 0 ? null : 'no_selection';
  return selections.length > 0 ? { list: selections } : { failed: catalogFailure };
}

// stepNow is the step of the bets a bet that starts now falls in.
function stepNow() {
  const elapsed = Date.now() - exec.scenario.startTime;
  return String(Math.min(steps - 1, Math.max(0, Math.floor(elapsed / (stepSeconds * 1000)))));
}

// answerOf names the answer to a bet, one of answers.
function answerOf(response) {
  switch (response.status) {
    case 201:
      return 'accepted';
    case 422: {
      const code = JSON.parse(response.body).code;
      return answers.includes(code) ? code : 'other_refusal';
    }
  }
  return `bet_${statusOf(response)}`;
}

// attemptAnswer names the answer to one attempt of a bet in the line of a
// logical bet: its outcome, a refusal by its code, or its status.
function attemptAnswer(response) {
  if (response.status === 201) {
    return 'accepted';
  }
  if (response.status === 422 || response.status === 409) {
    try {
      return JSON.parse(response.body).code || `status_${response.status}`;
    } catch (e) {
      return `status_${response.status}`;
    }
  }
  return response.status === 0 ? 'no_answer' : `status_${response.status}`;
}

// retried tells whether a client sends the bet again with its key: no answer,
// a gateway or BFF that could not answer now, or the first request with the
// same key still in progress.
function retried(response, answer) {
  return response.status === 0 || response.status === 502 || response.status === 503 || response.status === 504 || answer === 'IN_PROGRESS';
}

// placeLogical places one logical bet as the client of a scenario does, and
// prints its line; it returns the last answer.
function placeLogical(body, token, key) {
  const attempts = [];
  let response = null;
  for (let attempt = 0; attempt < retryTries; attempt++) {
    if (attempt > 0) {
      sleep(Math.min(retryMaxMs, retryFirstMs * 2 ** (attempt - 1)) / 1000);
    }
    const startedAt = Date.now();
    response = post('/bets', body, token, key, 'POST /bets', 'text', betTimeout);
    const answer = attemptAnswer(response);
    attempts.push(`${key}:${startedAt}:${Date.now() - startedAt}:${answer}`);
    if (!retried(response, answer)) {
      break;
    }
  }
  console.log(`KIND_LOAD_BET ${attempts.join(',')}`);
  return response;
}

export function bet() {
  const step = stepNow();
  betsSent.add(1, { step });
  const player = signedIn();
  const open = player.token ? openSelections(player.token) : {};
  const failed = player.failed || open.failed;
  if (failed) {
    betAnswers.add(1, { step, answer: failed });
    betErrors.add(1);
    if (scenarioMode) {
      console.log(`KIND_LOAD_BET -:${Date.now()}:0:${failed}`);
    }
    return;
  }
  const selection = open.list[Math.floor(Math.random() * open.list.length)];
  const key = `${run}-bet-${exec.vu.idInTest}-${exec.scenario.iterationInTest}`;
  const body = {
    selections: [{ selection_id: selection, odds: lowestOdds, odds_version: 1 }],
    stake: '1',
    currency,
  };
  const response = scenarioMode ? placeLogical(body, player.token, key) : post('/bets', body, player.token, key, 'POST /bets');
  const answer = answerOf(response);
  betAnswers.add(1, { step, answer });
  switch (answer) {
    case 'accepted':
      betDuration.add(response.timings.duration, { step });
      break;
    case 'MARKET_SUSPENDED':
      selections = selections.filter((id) => id !== selection);
      if (selections.length === 0) {
        selectionsAt = 0;
      }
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
  const startedAt = Date.now();
  const response = http.get(`${proxy}${path}`, { headers: { Host: brandHost }, tags: { name: `GET ${path}` } });
  pageDuration.add(response.timings.duration);
  if (response.status !== 200) {
    pageErrors.add(1);
  }
  if (scenarioMode) {
    console.log(`KIND_LOAD_PAGE ${startedAt} ${response.status}`);
  }
}

// socket holds a WebSocket of realtime-service as the site's player holds
// one: a ticket from BFF, the connection, and a new ticket and connection
// once it closes. Every open, close with its code and refused handshake
// with its status is a line of its own; the client is closed at the end of
// the load.
export function socket() {
  const end = exec.scenario.startTime + loadSeconds * 1000;
  let pause = socketRetryMs;
  while (Date.now() < end - pause) {
    // A refusal is stamped when the attempt began: the sign-in, the ticket,
    // the proxy's connect timeout and a probe all come before it is known.
    const attemptAt = Date.now();
    const player = signedIn();
    let refusal = player.failed || null;
    if (player.token) {
      const answer = post('/realtime/ticket', {}, player.token, null, 'POST /realtime/ticket');
      if (answer.status === 200) {
        const path = `/ws?ticket=${encodeURIComponent(JSON.parse(answer.body).ticket)}`;
        const response = ws.connect(`${proxy.replace(/^http/, 'ws')}${path}`, { headers: { Host: brandHost }, tags: { name: 'GET /ws' } }, (s) => {
          s.on('open', () => console.log(`KIND_LOAD_WS ${Date.now()} open`));
          s.on('close', (code) => console.log(`KIND_LOAD_WS ${Date.now()} close ${code}`));
          s.setTimeout(() => s.close(), Math.max(1, end - Date.now()));
        });
        refusal = response && response.status === 101 ? null : `handshake_${response ? response.status : 0}`;
        // k6 gives some refused handshakes no status. A plain request with the
        // same ticket shows who refused it: the proxy with no realtime-service
        // behind it 502, or 504 once its 2 s connect times out, a
        // realtime-service not ready 503, a ready one 400.
        if (refusal === 'handshake_0') {
          const probe = http.get(`${proxy}${path}`, { headers: { Host: brandHost }, timeout: '10s', tags: { name: 'GET /ws probe' } });
          refusal = `handshake_probe_${probe.status}`;
        }
      } else {
        refusal = `ticket_${answer.status}`;
      }
    }
    if (refusal === null) {
      pause = socketRetryMs;
    } else {
      console.log(`KIND_LOAD_WS ${attemptAt} refused ${refusal}`);
      pause = Math.min(socketRetryMaxMs, pause * 2);
    }
    sleep(pause / 1000);
  }
}

// handleSummary prints the summary on one line the program finds in the log.
export function handleSummary(data) {
  return { stdout: `KIND_LOAD_SUMMARY ${JSON.stringify(data)}\n` };
}
