import { defineConfig, devices } from '@playwright/test';

// The end-to-end tests of the web layer run in a browser through web-proxy
// of the stand (`make up`), as a player and a member of the staff would:
// http://brand-a.localhost:8000 and http://bo.localhost:8000. `make e2e`
// builds the services first and hands them the values and the secrets of
// .env; Playwright starts wallet-service, player-service and BFF on the host
// and stops them at the end. BFF listens on every interface, so that the
// proxy reaches it from its container (DEC-100171).

const repoRoot = new URL('../../', import.meta.url).pathname;
const logs = new URL('logs/', import.meta.url).pathname;

// A service of the stand: its binary, its log and the /healthz Playwright
// waits for.
function service(name: string, healthz: string, env: Record<string, string> = {}) {
  return {
    command: `mkdir -p '${logs}' && exec bin/${name} >> '${logs}${name}.log' 2>&1`,
    cwd: repoRoot,
    url: healthz,
    env,
    reuseExistingServer: false,
    timeout: 60_000,
    gracefulShutdown: { signal: 'SIGTERM' as const, timeout: 15_000 },
  };
}

export default defineConfig({
  testDir: './tests',
  fullyParallel: false,
  workers: 2,
  retries: 0,
  forbidOnly: !!process.env.CI,
  reporter: [['list']],
  timeout: 60_000,
  use: {
    trace: 'retain-on-failure',
  },
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'] } }],
  webServer: [
    service('wallet', 'http://127.0.0.1:8081/healthz'),
    service('player', 'http://127.0.0.1:8089/healthz'),
    service('bff', 'http://127.0.0.1:8085/healthz', {
      BFF_HTTP_ADDR: '0.0.0.0:8084',
      BFF_PROFILE: 'dev',
      // Every browser of the tests comes through the proxy from one
      // address, which the limit of an address would count as one client.
      BFF_IP_RATE_LIMIT_PER_SECOND: '1000',
    }),
  ],
});
