// k6 through web-proxy of the kind stand, as a browser comes: the pages of
// both brands and the back-office, for DURATION (60 s by default), with no
// failed request allowed. PROXY_PORT is the port of web-proxy on the host.
// make infra-smoke runs it; the job kind of CI does, between its infra-up
// and its infra-down.
import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  vus: 5,
  duration: __ENV.DURATION || '60s',
  thresholds: {
    http_req_failed: ['rate==0'],
    checks: ['rate==1'],
  },
};

const port = __ENV.PROXY_PORT || '8000';
const hosts = ['brand-a.localhost', 'brand-b.localhost', 'bo.localhost'];

export default function () {
  for (const host of hosts) {
    const headers = { Host: `${host}:${port}` };
    const response = http.get(`http://127.0.0.1:${port}/`, { headers });
    check(response, { [`${host} answers 200`]: (r) => r.status === 200 });
  }
  sleep(0.2);
}
