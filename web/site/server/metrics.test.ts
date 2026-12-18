// @vitest-environment node
import { runInNewContext } from 'node:vm';
import { setFlagsFromString } from 'node:v8';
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

// The soak tells a heap V8 grew from pages the allocator kept by the heap V8
// allocated, the part of it the process touched and its spaces.
test('the heap V8 allocated holds the heap in use, and each of its spaces has a series', () => {
  const text = new Metrics(() => 0, () => 0).text();
  const read = (name: string) => +(new RegExp(`^${name} (\\d+)$`, 'm').exec(text)?.[1] ?? 'NaN');
  expect(read('site_heap_total_bytes')).toBeGreaterThanOrEqual(read('site_heap_used_bytes'));
  expect(read('site_heap_physical_bytes')).toBeGreaterThan(0);
  for (const space of ['new_space', 'old_space']) {
    expect(text).toMatch(new RegExp(`^site_heap_space_size_bytes\\{space="${space}"\\} \\d+$`, 'm'));
  }
});

// The live heap is read after a major GC: what is held shows in it, and
// what is let go leaves it, whatever the young generation does meanwhile.
test('the heap after a major GC holds what is kept and loses what is let go', async () => {
  setFlagsFromString('--expose-gc');
  const gc = runInNewContext('gc') as () => void;
  const metrics = new Metrics(() => 0, () => 0);
  const read = () => +(/^site_heap_used_after_major_gc_bytes (\d+)$/m.exec(metrics.text())?.[1] ?? 'NaN');
  // The entry of a GC comes some ms after it: the gauge is read until it
  // changes.
  const live = async () => {
    const before = read();
    gc();
    for (let waited = 0; read() === before && waited < 2000; waited += 10) {
      await new Promise((resume) => setTimeout(resume, 10));
    }
    return read() / 2 ** 20;
  };
  // 8 Ki arrays of 128 numbers each: some 8 MiB on the heap.
  let kept: number[][] = Array.from({ length: 8 * 1024 }, (_, i) => new Array<number>(128).fill(i));
  const holding = await live();
  // Its length, not the array: an assertion would keep the array alive.
  expect(kept.length).toBe(8 * 1024);
  kept = [];
  const released = await live();
  expect(holding - released).toBeGreaterThan(6);
  expect(holding - released).toBeLessThan(12);
});
