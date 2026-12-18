// The metrics of the server of the site on /metrics, in the text format of
// Prometheus (MEC-WEB, «Наблюдаемость»): the length of a request by route
// and status, the delay of the event loop, the heap of V8, its live part and
// what it allocated by space, the memory of the process outside it, its open
// handles, the age of the catalog and the stalls the watchdog saw. Few and
// fixed, so they are written here by hand.
// Nothing is reset by a scrape: Prometheus and the soak program read the
// same counters, each its own window.

import { constants, PerformanceObserver } from 'node:perf_hooks';
import { getHeapSpaceStatistics, getHeapStatistics } from 'node:v8';

// The upper bounds of the buckets of the length of a request, in seconds.
const buckets = [0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.3, 0.5, 1, 2.5, 5];

// The delay of the event loop: a timer of the loop is due every delayTick
// ms, and how late it runs is the delay, into buckets up to 30 s. A bucket
// only bounds a delay, within up to three times, so the greatest
// delay is kept apart, exact.
const delayTick = 20;
const delayBuckets = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30];

type Histogram = { counts: number[]; sum: number; count: number };

function observe(histogram: Histogram, bounds: number[], value: number): void {
  bounds.forEach((bound, i) => {
    if (value <= bound) {
      histogram.counts[i]++;
    }
  });
  histogram.sum += value;
  histogram.count++;
}

function histogramLines(name: string, labels: string, histogram: Histogram, bounds: number[]): string[] {
  const at = labels === '' ? '' : `${labels},`;
  return [
    ...bounds.map((bound, i) => `${name}_bucket{${at}le="${bound}"} ${histogram.counts[i]}`),
    `${name}_bucket{${at}le="+Inf"} ${histogram.count}`,
    `${name}_sum${labels === '' ? '' : `{${labels}}`} ${histogram.sum}`,
    `${name}_count${labels === '' ? '' : `{${labels}}`} ${histogram.count}`,
  ];
}

export class Metrics {
  // site_request_duration_seconds by "route status".
  private readonly requests = new Map<string, Histogram>();
  private readonly delay: Histogram = { counts: delayBuckets.map(() => 0), sum: 0, count: 0 };
  // The greatest delay since the start of the process, in seconds.
  private delayMax = 0;
  // The heap in use right after the last major GC, in bytes; 0 before the
  // first. The heap in use at any other moment is a sawtooth of the young
  // generation, 25 MiB deep under load, which hides a slow growth.
  private heapAfterMajorGC = 0;
  // Answers 503 because SITE_MAX_IN_FLIGHT renders were under way.
  overloaded = 0;
  // Renders under way now.
  inFlight = 0;

  // The age of the catalog the pages are rendered from, in seconds, and
  // the stalls the watchdog saw, counted by its own thread.
  private readonly catalogAge: () => number;
  private readonly stalls: () => number;

  constructor(catalogAge: () => number, stalls: () => number) {
    this.catalogAge = catalogAge;
    this.stalls = stalls;
    let last = performance.now();
    setInterval(() => {
      const now = performance.now();
      const late = Math.max(0, now - last - delayTick) / 1000;
      observe(this.delay, delayBuckets, late);
      this.delayMax = Math.max(this.delayMax, late);
      last = now;
    }, delayTick).unref();
    // GC entries arrive a moment late, so the reading includes a fraction of
    // a MiB allocated since. Skip entries without detail: a throw here would
    // crash the server.
    new PerformanceObserver((list) => {
      const major = list.getEntries().some((entry) => (entry as PerformanceEntry & { detail?: { kind?: number } }).detail?.kind === constants.NODE_PERFORMANCE_GC_MAJOR);
      if (major) {
        this.heapAfterMajorGC = getHeapStatistics().used_heap_size;
      }
    }).observe({ entryTypes: ['gc'] });
  }

  observe(route: string, status: number, seconds: number): void {
    const key = `${route} ${status}`;
    let histogram = this.requests.get(key);
    if (histogram === undefined) {
      histogram = { counts: buckets.map(() => 0), sum: 0, count: 0 };
      this.requests.set(key, histogram);
    }
    observe(histogram, buckets, seconds);
  }

  text(): string {
    const lines: string[] = [];
    const metric = (name: string, type: string, help: string) => lines.push(`# HELP ${name} ${help}`, `# TYPE ${name} ${type}`);

    metric('site_request_duration_seconds', 'histogram', 'The length of a request to the site, by route and status.');
    for (const [key, histogram] of this.requests) {
      const [route, status] = key.split(' ');
      lines.push(...histogramLines('site_request_duration_seconds', `route="${route}",status="${status}"`, histogram, buckets));
    }

    metric('site_event_loop_delay_seconds', 'histogram', `How late a timer of the event loop due every ${delayTick} ms runs.`);
    lines.push(...histogramLines('site_event_loop_delay_seconds', '', this.delay, delayBuckets));
    metric('site_event_loop_delay_max_seconds', 'gauge', 'The greatest delay of the event loop since the start of the process.');
    lines.push(`site_event_loop_delay_max_seconds ${this.delayMax}`);

    const memory = process.memoryUsage();
    const heap = getHeapStatistics();
    metric('site_heap_used_bytes', 'gauge', 'The heap of V8 in use.');
    lines.push(`site_heap_used_bytes ${memory.heapUsed}`);
    metric('site_heap_used_after_major_gc_bytes', 'gauge', 'The heap of V8 in use right after the last major GC, the live heap; 0 before the first.');
    lines.push(`site_heap_used_after_major_gc_bytes ${this.heapAfterMajorGC}`);
    // The heap V8 allocated tells its growth from what the allocator keeps:
    // the memory of the process less the pages of the heap it touched is
    // what lives outside V8, and a step there with a flat heap is the
    // allocator's. V8 names the spaces, so a scrape adds no series.
    metric('site_heap_total_bytes', 'gauge', 'The heap of V8 allocated, in use or not.');
    lines.push(`site_heap_total_bytes ${memory.heapTotal}`);
    metric('site_heap_physical_bytes', 'gauge', 'The pages of the heap of V8 the process touched.');
    lines.push(`site_heap_physical_bytes ${heap.total_physical_size}`);
    metric('site_heap_space_size_bytes', 'gauge', 'The heap of V8 allocated, by its space.');
    for (const space of getHeapSpaceStatistics()) {
      lines.push(`site_heap_space_size_bytes{space="${space.space_name}"} ${space.space_size}`);
    }
    metric('site_heap_limit_bytes', 'gauge', 'The limit of the heap of V8, --max-old-space-size and the young space.');
    lines.push(`site_heap_limit_bytes ${heap.heap_size_limit}`);
    metric('site_resident_memory_bytes', 'gauge', 'The resident memory of the process.');
    lines.push(`site_resident_memory_bytes ${memory.rss}`);
    // Memory outside the heap of V8: of the objects of C++ bound to
    // JavaScript, of the buffers among them, and what V8 itself took with
    // malloc. A process that grows with a flat heap grows here.
    metric('site_external_memory_bytes', 'gauge', 'The memory of the objects of C++ bound to JavaScript.');
    lines.push(`site_external_memory_bytes ${memory.external}`);
    metric('site_array_buffers_bytes', 'gauge', 'The memory of the ArrayBuffers and Buffers, part of the external memory.');
    lines.push(`site_array_buffers_bytes ${memory.arrayBuffers}`);
    metric('site_malloced_memory_bytes', 'gauge', 'The memory V8 took with malloc.');
    lines.push(`site_malloced_memory_bytes ${heap.malloced_memory}`);
    metric('site_active_handles', 'gauge', 'The handles that keep the event loop alive: sockets, timers, servers.');
    lines.push(`site_active_handles ${process.getActiveResourcesInfo().length}`);
    metric('site_requests_in_flight', 'gauge', 'The renders under way.');
    lines.push(`site_requests_in_flight ${this.inFlight}`);
    metric('site_overloaded_total', 'counter', 'Requests answered 503 above SITE_MAX_IN_FLIGHT.');
    lines.push(`site_overloaded_total ${this.overloaded}`);
    metric('site_catalog_age_seconds', 'gauge', 'The age of the catalog the pages are rendered from.');
    lines.push(`site_catalog_age_seconds ${this.catalogAge()}`);
    metric('web_watchdog_stalls_total', 'counter', 'Stalls of the event loop the watchdog saw.');
    lines.push(`web_watchdog_stalls_total ${this.stalls()}`);
    return `${lines.join('\n')}\n`;
  }
}
