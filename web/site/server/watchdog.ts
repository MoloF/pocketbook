// The watchdog of the event loop of the server of the site (MEC-WEB,
// PRA-STAB-WATCHDOG, DEC-100176). A page is rendered on the one thread of
// the process: code that never yields hangs every request at once, and no
// timer of that thread can notice it. So the loop ticks a counter in
// memory it shares with a thread of its own, and that thread watches it
// (watchdog-worker.ts): no tick for SITE_WATCHDOG_STALL is a stall.

import { tmpdir } from 'node:os';
import { Worker } from 'node:worker_threads';

// How often the loop ticks: well within the time of a stall.
const tickEvery = 250;

export type Watchdog = { stalls(): number; stop(): void };

export function startWatchdog(stallMs: number, reportEveryMs: number): Watchdog {
  // [0] the ticks of the loop, [1] the stalls the watchdog saw.
  const shared = new SharedArrayBuffer(8);
  const counters = new Int32Array(shared);
  const ticker = setInterval(() => Atomics.add(counters, 0, 1), tickEvery);
  ticker.unref();
  const worker = new Worker(new URL('./watchdog-worker.ts', import.meta.url), {
    workerData: { shared, stallMs, reportEveryMs, dir: tmpdir() },
  });
  worker.unref();
  return {
    stalls: () => Atomics.load(counters, 1),
    stop: () => {
      clearInterval(ticker);
      void worker.terminate();
    },
  };
}
