// The configuration of the server of the site, from its environment
// (MEC-WEB, «Значения по умолчанию»). Every value is greater than zero, and
// an empty address is refused at the start: a server that cannot reach BFF
// or has nowhere to listen would only fail later and less clearly.

export type Config = {
  // Where the pages are served, and where /healthz and /metrics are.
  httpAddr: string;
  adminAddr: string;
  // The address of BFF and the longest a call to it may take, in ms.
  bffURL: string;
  bffTimeout: number;
  // The catalog is read again at most once per catalogTTL and served while
  // it is not older than catalogMaxStale; the settings of a brand live
  // brandTTL. All in ms.
  catalogTTL: number;
  catalogMaxStale: number;
  brandTTL: number;
  // Renders at once, above which a page is 503 at once; the longest a
  // render may take; how long the requests begun go on after SIGTERM.
  maxInFlight: number;
  renderTimeout: number;
  shutdownTimeout: number;
  // Whether the page of a top-up is shown: only where BFF runs in its dev
  // profile and so has POST /deposits.
  demoDeposits: boolean;
  // The watchdog of the event loop: how long without a tick of the loop is
  // a stall, and how often at most a stack is written to a file.
  watchdogStall: number;
  watchdogReportEvery: number;
};

// durations reads "1s", "500ms", "2m".
function duration(name: string, text: string): number {
  const match = /^(\d+)(ms|s|m)$/.exec(text);
  if (match === null) {
    throw new Error(`${name}=${text} is not a duration such as 500ms, 1s or 2m`);
  }
  const amount = parseInt(match[1], 10);
  return amount * { ms: 1, s: 1000, m: 60_000 }[match[2] as 'ms' | 's' | 'm'];
}

export function readConfig(env: Record<string, string | undefined>): Config {
  const text = (name: string, fallback: string) => {
    const value = env[name] ?? fallback;
    if (value.trim() === '') {
      throw new Error(`${name} is empty`);
    }
    return value;
  };
  const positive = (name: string, value: number) => {
    if (!(value > 0)) {
      throw new Error(`${name} must be greater than zero`);
    }
    return value;
  };
  const time = (name: string, fallback: string) => positive(name, duration(name, text(name, fallback)));
  const count = (name: string, fallback: string) => {
    const value = text(name, fallback);
    if (!/^\d+$/.test(value)) {
      throw new Error(`${name}=${value} is not a whole number`);
    }
    return positive(name, parseInt(value, 10));
  };
  const flag = (name: string, fallback: string) => {
    const value = text(name, fallback);
    if (value !== 'true' && value !== 'false') {
      throw new Error(`${name}=${value} is neither true nor false`);
    }
    return value === 'true';
  };

  const bffURL = text('SITE_BFF_URL', 'http://127.0.0.1:8084').replace(/\/+$/, '');
  if (!/^https?:\/\/[^/]+$/.test(bffURL)) {
    throw new Error(`SITE_BFF_URL=${bffURL} is not the address of BFF, such as http://127.0.0.1:8084`);
  }
  return {
    httpAddr: text('SITE_HTTP_ADDR', '127.0.0.1:8090'),
    adminAddr: text('SITE_ADMIN_ADDR', '127.0.0.1:8091'),
    bffURL,
    bffTimeout: time('SITE_BFF_TIMEOUT', '1s'),
    catalogTTL: time('SITE_CATALOG_TTL', '1s'),
    catalogMaxStale: time('SITE_CATALOG_MAX_STALE', '30s'),
    brandTTL: time('SITE_BRAND_TTL', '60s'),
    maxInFlight: count('SITE_MAX_IN_FLIGHT', '128'),
    renderTimeout: time('SITE_RENDER_TIMEOUT', '5s'),
    shutdownTimeout: time('SITE_SHUTDOWN_TIMEOUT', '10s'),
    demoDeposits: flag('SITE_DEMO_DEPOSITS', 'false'),
    watchdogStall: time('SITE_WATCHDOG_STALL', '5s'),
    watchdogReportEvery: time('SITE_WATCHDOG_REPORT_EVERY', '1m'),
  };
}

// hostPort splits "127.0.0.1:8090" for net.Server.listen.
export function hostPort(addr: string): { host: string; port: number } {
  const colon = addr.lastIndexOf(':');
  const port = parseInt(addr.slice(colon + 1), 10);
  if (colon < 0 || !(port > 0)) {
    throw new Error(`${addr} is not an address such as 127.0.0.1:8090`);
  }
  return { host: addr.slice(0, colon), port };
}
