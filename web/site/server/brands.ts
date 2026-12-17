// The settings of the brands in the memory of the server of the site
// (MEC-WEB, «Бренд — по хосту»). A domain is looked up in BFF once per
// SITE_BRAND_TTL, so a change in the back-office reaches the site within
// it. The brands found and the domains of no brand are kept apart: a
// stranger host must never push a brand out of memory. The domains of no
// brand are remembered as long, at most maxMisses of them — the oldest goes
// first —, and at most missesPerSecond new ones a second are asked of BFF;
// past that a stranger host is 503 at once, without a call. A domain so
// refused is asked on its next request from a budget of its own, as many a
// second: a host that comes back is no random one, so a real brand seen for
// the first time in a flood of junk waits a request or so, and its answer
// is remembered; junk sent twice still costs BFF no more than both budgets.

import type { Brand } from '@pocketbook/ui/brand';
import { getFromBff } from './bff.ts';
import { log } from './log.ts';
import type { Trace } from './trace.ts';

const maxBrands = 1000;
const maxMisses = 1000;
const missesPerSecond = 10;

type Entry = { brand: Brand; until: number };

export type Lookup = { kind: 'brand'; brand: Brand } | { kind: 'none' } | { kind: 'unavailable' };

export class BrandCache {
  private readonly brands = new Map<string, Entry>();
  // The domains of no brand, in the order they were found: a Map keeps it.
  private readonly misses = new Map<string, number>();
  // The calls of this second: for strangers, and for strangers refused
  // before.
  private readonly strangers = { second: 0, calls: 0 };
  private readonly returning = { second: 0, calls: 0 };
  // The domains refused for the budget, in the order they were.
  private readonly deferred = new Set<string>();
  // One call to BFF per domain at a time: the requests that come while it
  // runs wait for it.
  private readonly pending = new Map<string, Promise<Lookup>>();
  private readonly bffURL: string;
  private readonly bffTimeout: number;
  private readonly ttl: number;
  private readonly now: () => number;

  constructor(bffURL: string, bffTimeout: number, ttl: number, now: () => number = Date.now) {
    this.bffURL = bffURL;
    this.bffTimeout = bffTimeout;
    this.ttl = ttl;
    this.now = now;
  }

  lookup(domain: string, trace: Trace): Promise<Lookup> {
    const known = this.brands.get(domain);
    if (known !== undefined && known.until > this.now()) {
      return Promise.resolve({ kind: 'brand', brand: known.brand });
    }
    const missedUntil = this.misses.get(domain);
    if (known === undefined && missedUntil !== undefined && missedUntil > this.now()) {
      return Promise.resolve({ kind: 'none' });
    }
    let call = this.pending.get(domain);
    if (call === undefined) {
      if (known === undefined) {
        const refusedBefore = this.deferred.has(domain);
        if (!this.mayAsk(refusedBefore ? this.returning : this.strangers)) {
          this.deferred.add(domain);
          if (this.deferred.size > maxMisses) {
            this.deferred.delete(this.deferred.values().next().value as string);
          }
          return Promise.resolve({ kind: 'unavailable' });
        }
        this.deferred.delete(domain);
      }
      call = this.fetch(domain, known, trace).finally(() => this.pending.delete(domain));
      this.pending.set(domain, call);
    }
    return call;
  }

  // mayAsk counts a call of this second in a budget, missesPerSecond at
  // most.
  private mayAsk(budget: { second: number; calls: number }): boolean {
    const second = Math.floor(this.now() / 1000);
    if (second !== budget.second) {
      budget.second = second;
      budget.calls = 0;
    }
    budget.calls++;
    return budget.calls <= missesPerSecond;
  }


  private async fetch(domain: string, stale: Entry | undefined, trace: Trace): Promise<Lookup> {
    try {
      const answer = await getFromBff(this.bffURL, `/brands/by-domain/${encodeURIComponent(domain)}`, this.bffTimeout, trace);
      if (answer.status === 404) {
        this.brands.delete(domain);
        this.misses.delete(domain);
        this.misses.set(domain, this.now() + this.ttl);
        if (this.misses.size > maxMisses) {
          this.misses.delete(this.misses.keys().next().value as string);
        }
        return { kind: 'none' };
      }
      const brand = answer.body as Brand | null;
      if (answer.status !== 200 || typeof brand?.brand_id !== 'string') {
        throw new Error(`BFF answered ${answer.status}`);
      }
      this.misses.delete(domain);
      if (!this.brands.has(domain) && this.brands.size >= maxBrands) {
        this.brands.delete(this.brands.keys().next().value as string);
      }
      this.brands.set(domain, { brand, until: this.now() + this.ttl });
      return { kind: 'brand', brand };
    } catch (error) {
      log('warn', 'the settings of a brand are not read', { trace_id: trace.traceId, domain, error: String(error) });
      // Settings read before serve on while BFF does not answer.
      return stale !== undefined ? { kind: 'brand', brand: stale.brand } : { kind: 'unavailable' };
    }
  }
}
