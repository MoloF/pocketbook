// The catalog of events as BFF gives it (GET /catalog/events, the JSON of
// line.v1.CatalogEvent with the names of the contract), and what the pages
// make of it. Odds are not in it (ADR-100014): they come from
// realtime-service after hydration.

import { ru } from './i18n/ru.ts';

export type CatalogSelection = { selection_id: string; kind?: string; parameter?: string };

export type CatalogMarket = {
  market_id: string;
  status?: string;
  kind?: string;
  parameter?: string;
  selections?: CatalogSelection[];
};

// Fields of value zero are left out of the JSON: a score of 0, a minute
// of 0, a first period.
export type CatalogEvent = {
  event_id: string;
  markets?: CatalogMarket[];
  sport?: string;
  league?: string;
  home_team?: string;
  away_team?: string;
  starts_at?: string;
  state?: string;
  period?: number;
  minute?: number;
  home_score?: number;
  away_score?: number;
};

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

export const isLive = (event: CatalogEvent) => event.state === 'EVENT_STATE_LIVE';
export const isPrematch = (event: CatalogEvent) => event.state === undefined || event.state === 'EVENT_STATE_PREMATCH';
export const isOpen = (market: CatalogMarket) => market.status === undefined || market.status === 'MARKET_STATUS_OPEN';

export function sportName(sport: string | undefined): string {
  return sport === undefined ? '' : (ru.sports.names[sport] ?? sport);
}

export function marketName(market: CatalogMarket): string {
  const name = ru.markets[market.kind ?? ''] ?? ru.markets.other;
  return market.kind === 'handicap' && market.parameter !== undefined ? `${name} ${minus(market.parameter)}` : name;
}

// minus writes the sign of a line with a typographic minus: −0.5.
export function minus(line: string): string {
  return line.replace('-', '−');
}

// selectionLabel is the label of a selection: short in the row of the line
// (1, X, 2, Б 2.5), full on the page of the event (the team, Больше 2.5).
export function selectionLabel(event: CatalogEvent, market: CatalogMarket, selection: CatalogSelection, full: boolean): string {
  const line = minus(selection.parameter ?? market.parameter ?? '');
  switch (selection.kind) {
    case 'home':
    case 'away': {
      const team = (selection.kind === 'home' ? event.home_team : event.away_team) ?? '';
      if (!full) {
        return selection.kind === 'home' ? ru.selections.home : ru.selections.away;
      }
      return market.kind === 'handicap' && line !== '' ? `${team} (${line})` : team;
    }
    case 'draw':
      return full ? ru.selections.drawFull : ru.selections.draw;
    case 'over':
      return full ? ru.selections.overFull(line) : ru.selections.over(line);
    case 'under':
      return full ? ru.selections.underFull(line) : ru.selections.under(line);
    case 'goals':
      return ru.selections.goals(selection.parameter ?? '');
    default:
      return selection.kind ?? '';
  }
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
