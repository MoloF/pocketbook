// @vitest-environment node
import { expect, test } from 'vitest';
import { Metrics } from './metrics.ts';

// Nothing on /metrics is reset by a scrape: a second reader sees the same
// counters, and the delay of the loop is a histogram that only grows.
test('a scrape resets nothing, and a stall of the loop shows in the histogram of its delay and as the greatest delay', async () => {
  const metrics = new Metrics(() => 1.5, () => 0);
  const late = (text: string) => +(/^site_event_loop_delay_seconds_bucket\{le="\+Inf"\} (\d+)$/m.exec(text)?.[1] ?? 'NaN') - +(/^site_event_loop_delay_seconds_bucket\{le="0.1"\} (\d+)$/m.exec(text)?.[1] ?? 'NaN');
  await new Promise((resume) => setTimeout(resume, 100));
  const end = Date.now() + 300;
  while (Date.now() < end) {
    // The loop is kept busy for 300 ms.
  }
  await new Promise((resume) => setTimeout(resume, 50));
  const first = metrics.text();
  const second = metrics.text();
  expect(late(first)).toBe(1);
  expect(late(second)).toBe(1);
  // The greatest delay is the stall itself, not the bound of its bucket.
  const greatest = +(/^site_event_loop_delay_max_seconds (\S+)$/m.exec(first)?.[1] ?? 'NaN');
  expect(greatest).toBeGreaterThanOrEqual(0.27);
  expect(greatest).toBeLessThan(0.5);
  for (const name of ['site_external_memory_bytes', 'site_array_buffers_bytes', 'site_malloced_memory_bytes', 'site_catalog_age_seconds 1.5']) {
    expect(first).toContain(name);
  }
});
