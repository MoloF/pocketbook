// The pages of the site under load (MEC-WEB, «Выдержка»): k6 asks them
// through web-proxy, as a browser of each brand would, at a constant rate —
// the line, live, the page of an event and the rules, the brands in turn.
// The soak program (load/soak) starts it beside the load of the core and
// judges what it writes: the time to the first byte of a page and how many
// pages got a 5xx.
//
// Environment:
//   PROXY_URL  web-proxy of the stand, http://127.0.0.1:8000
//   HOSTS      the hosts of the brands, separated by commas
//   RATE       pages per second
//   DURATION   how long, such as 5m
//   SUMMARY    file the result is written to

import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';

const proxy = __ENV.PROXY_URL;
const hosts = __ENV.HOSTS.split(',');

const ttfb = new Trend('site_ttfb', true);
const pages = new Counter('site_pages');
const serverErrors = new Counter('site_server_errors');

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    pages: {
      executor: 'constant-arrival-rate',
      rate: parseInt(__ENV.RATE, 10),
      timeUnit: '1s',
      duration: __ENV.DURATION,
      preAllocatedVUs: 20,
      maxVUs: 200,
    },
  },
};

// setup reads the events of the catalog once, through the proxy as the
// site's own script would: their pages are among those asked.
export function setup() {
  const response = http.get(`${proxy}/api/catalog/events`, { headers: { Host: hosts[0] }, responseType: 'text' });
  const events = response.status === 200 ? JSON.parse(response.body).events : [];
  return { events: events.slice(0, 50).map((event) => event.event_id) };
}

export default function (data) {
  const host = hosts[__ITER % hosts.length];
  const paths = ['/', '/live', '/rules'];
  if (data.events.length > 0) {
    paths.push(`/event/${data.events[__ITER % data.events.length]}`);
  }
  const path = paths[Math.floor(__ITER / hosts.length) % paths.length];
  const response = http.get(`${proxy}${path}`, { headers: { Host: host }, tags: { page: path.startsWith('/event/') ? '/event' : path } });
  pages.add(1);
  ttfb.add(response.timings.waiting);
  if (response.status >= 500 || response.status === 0) {
    serverErrors.add(1);
  }
}

export function handleSummary(data) {
  const values = (name) => (data.metrics[name] === undefined ? {} : data.metrics[name].values);
  const latency = values('site_ttfb');
  const summary = {
    pages: values('site_pages').count || 0,
    server_errors: values('site_server_errors').count || 0,
    ttfb_ms: { p50: latency['p(50)'] || 0, p95: latency['p(95)'] || 0, p99: latency['p(99)'] || 0, worst: latency.max || 0 },
  };
  return { [__ENV.SUMMARY]: JSON.stringify(summary, null, 2) };
}
