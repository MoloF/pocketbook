// The catalog in the memory of the server of the site, and the markets a
// row of the line shows. The catalog's shape and names are shared with the
// back-office (@pocketbook/ui/catalog).

import type { CatalogEvent, CatalogMarket } from '@pocketbook/ui/catalog';

// A catalog in the memory of the server: its events with a description, by
// their start, and by id.
export type Catalog = { events: CatalogEvent[]; byId: Map<string, CatalogEvent> };

export function indexCatalog(events: CatalogEvent[]): Catalog {
  // An event the feed has not described yet has no teams to show.
  const described = events
    .filter((event) => event.home_team !== undefined && event.away_team !== undefined)
    .sort((a, b) => (a.starts_at ?? '').localeCompare(b.starts_at ?? '') || a.event_id.localeCompare(b.event_id));
  return { events: described, byId: new Map(described.map((event) => [event.event_id, event])) };
}

// The main markets of a row of the line: the result of the match and the
// first total.
export function mainMarkets(event: CatalogEvent): { result?: CatalogMarket; total?: CatalogMarket } {
  const markets = event.markets ?? [];
  return {
    result: markets.find((market) => market.kind === 'match_result'),
    total: markets.find((market) => market.kind === 'total'),
  };
}
