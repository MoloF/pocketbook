// The route check reads the proxy log from this moment, so an earlier
// run's requests do not count.
export default function globalSetup(): void {
  process.env.E2E_STARTED_AT = new Date().toISOString();
}
