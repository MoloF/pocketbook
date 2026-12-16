import { describe, expect, test } from 'vitest';
import { hostPort, readConfig } from './config.ts';

describe('the configuration of the site', () => {
  test('the defaults are those of MEC-WEB', () => {
    expect(readConfig({})).toEqual({
      httpAddr: '127.0.0.1:8090',
      adminAddr: '127.0.0.1:8091',
      bffURL: 'http://127.0.0.1:8084',
      bffTimeout: 1000,
      catalogTTL: 1000,
      catalogMaxStale: 30_000,
      brandTTL: 60_000,
      maxInFlight: 128,
      renderTimeout: 5000,
      shutdownTimeout: 10_000,
      demoDeposits: false,
      watchdogStall: 5000,
      watchdogReportEvery: 60_000,
    });
  });

  test.each([
    { env: { SITE_BFF_URL: '' }, error: 'SITE_BFF_URL is empty' },
    { env: { SITE_BFF_URL: 'bff:8084' }, error: 'is not the address of BFF' },
    { env: { SITE_HTTP_ADDR: ' ' }, error: 'SITE_HTTP_ADDR is empty' },
    { env: { SITE_MAX_IN_FLIGHT: '0' }, error: 'greater than zero' },
    { env: { SITE_MAX_IN_FLIGHT: '1.5' }, error: 'not a whole number' },
    { env: { SITE_CATALOG_TTL: '0s' }, error: 'greater than zero' },
    { env: { SITE_BRAND_TTL: '60' }, error: 'not a duration' },
    { env: { SITE_DEMO_DEPOSITS: 'yes' }, error: 'neither true nor false' },
  ])('$env is refused at the start', ({ env, error }) => {
    expect(() => readConfig(env)).toThrow(error);
  });

  test('an address splits into its host and port', () => {
    expect(hostPort('0.0.0.0:8090')).toEqual({ host: '0.0.0.0', port: 8090 });
    expect(() => hostPort('localhost')).toThrow();
  });
});
