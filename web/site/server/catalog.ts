// The catalog in the memory of the server of the site (MEC-WEB, «Каталог в
// памяти»). One loop reads the whole catalog from BFF, waits
// SITE_CATALOG_TTL and reads it again: the calls to BFF do not grow with
// the traffic, and the pages are rendered from memory. When BFF does not
// answer, the last catalog serves until it is older than
// SITE_CATALOG_MAX_STALE; after that the pages are 503.

import type { CatalogEvent } from '@pocketbook/ui/catalog';
import { indexCatalog, type Catalog } from '../app/catalog.ts';
import { getFromBff } from './bff.ts';
import { log } from './log.ts';
import { newTrace } from './trace.ts';

export class CatalogCache {
  private catalog: Catalog | null = null;
  // When the catalog in memory was read, in ms; 0 before the first read.
  private readAt = 0;
  private failing = false;
  private timer: NodeJS.Timeout | undefined;
  private stopped = false;

  private readonly bffURL: string;
  private readonly bffTimeout: number;
  private readonly ttl: number;
  private readonly maxStale: number;
  private readonly now: () => number;

  constructor(bffURL: string, bffTimeout: number, ttl: number, maxStale: number, now: () => number = Date.now) {
    this.bffURL = bffURL;
    this.bffTimeout = bffTimeout;
    this.ttl = ttl;
    this.maxStale = maxStale;
    this.now = now;
  }

  start(): void {
    void this.loop();
  }

  stop(): void {
    this.stopped = true;
    clearTimeout(this.timer);
  }

  // current is the catalog to render from, or null when there is none
  // younger than SITE_CATALOG_MAX_STALE.
  current(): Catalog | null {
    return this.catalog !== null && this.now() - this.readAt <= this.maxStale ? this.catalog : null;
  }

  // ageSeconds is the age of the catalog in memory; -1 before the first.
  ageSeconds(): number {
    return this.readAt === 0 ? -1 : (this.now() - this.readAt) / 1000;
  }

  async read(): Promise<void> {
    const trace = newTrace();
    try {
      const answer = await getFromBff(this.bffURL, '/catalog/events', this.bffTimeout, trace);
      const events = (answer.body as { events?: CatalogEvent[] } | null)?.events;
      if (answer.status !== 200 || !Array.isArray(events)) {
        throw new Error(`BFF answered ${answer.status}`);
      }
      this.catalog = indexCatalog(events);
      this.readAt = this.now();
      if (this.failing) {
        log('info', 'the catalog is read again', { trace_id: trace.traceId, events: this.catalog.events.length });
        this.failing = false;
      }
    } catch (error) {
      // One line when the reads start to fail, not one a second.
      if (!this.failing) {
        log('warn', 'the catalog is not read', { trace_id: trace.traceId, error: String(error) });
        this.failing = true;
      }
    }
  }

  private async loop(): Promise<void> {
    await this.read();
    if (!this.stopped) {
      this.timer = setTimeout(() => void this.loop(), this.ttl);
    }
  }
}
