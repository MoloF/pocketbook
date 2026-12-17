import { defineConfig, devices } from '@playwright/test';

// The end-to-end tests of the web layer run in a browser through web-proxy
// of the stand (`make up`), as a player and a member of the staff would:
// http://brand-a.localhost:8000, http://brand-b.localhost:8000 and
// http://bo.localhost:8000. They run as the profile e2e of the soak program
// (`make e2e`), which starts the services, BFF and the server of the site
// for them on the host, runs a light load beside them and checks the money
// and the canary after them (MEC-WEB, «e2e»).
export default defineConfig({
  testDir: './tests',
  fullyParallel: false,
  workers: 2,
  retries: 0,
  forbidOnly: !!process.env.CI,
  reporter: [['list']],
  timeout: 60_000,
  // The whole run: a match of the feed lasts a minute in the profile e2e,
  // and the path of a player waits for its result. The soak program stops
  // Playwright two minutes after this (load/soak/site.go, e2eTimeout).
  globalTimeout: 15 * 60_000,
  use: {
    trace: 'retain-on-failure',
  },
  globalSetup: './tests/global-setup.ts',
  // The route check reads what all the other tests asked of the proxy, so
  // it runs after them.
  projects: [
    { name: 'chromium', use: { ...devices['Desktop Chrome'] } },
    { name: 'routes', testMatch: /routes\.check\.ts/, dependencies: ['chromium'] },
  ],
});
