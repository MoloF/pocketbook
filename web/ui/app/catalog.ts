// The catalog as BFF gives it (GET /catalog/events, line.v1.CatalogEvent in
// contract JSON) and how screens name its matches, markets and selections.
// The catalog has no odds (ADR-100014).

import { ru } from './i18n/ru.ts';

export type CatalogSelection = { selection_id: string; kind?: string; parameter?: string };

export type CatalogMarket = {
  market_id: string;
  status?: string;
  kind?: string;
  parameter?: string;
  selections?: CatalogSelection[];
};

// Zero fields are left out of the JSON: a score of 0, minute 0, the first
// period.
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

export const isLive = (event: CatalogEvent) => event.state === 'EVENT_STATE_LIVE';
export const isPrematch = (event: CatalogEvent) => event.state === undefined || event.state === 'EVENT_STATE_PREMATCH';
export const isOpen = (market: CatalogMarket) => market.status === undefined || market.status === 'MARKET_STATUS_OPEN';

export function matchName(event: Pick<CatalogEvent, 'home_team' | 'away_team'>): string {
  return ru.catalog.match(event.home_team ?? '', event.away_team ?? '');
}

export function sportName(sport: string | undefined): string {
  return sport === undefined ? '' : (ru.catalog.sports[sport] ?? sport);
}

export function marketName(market: Pick<CatalogMarket, 'kind' | 'parameter'>): string {
  const name = ru.catalog.markets[market.kind ?? ''] ?? ru.catalog.markets.other;
  return market.kind === 'handicap' && market.parameter !== undefined ? `${name} ${minus(market.parameter)}` : name;
}

// minus writes the sign of a line with a typographic minus: −0.5.
export function minus(line: string): string {
  return line.replace('-', '−');
}

// selectionLabel is short in a line row (1, X, 2, Б 2.5) and full on an
// event page (the team, Больше 2.5).
export function selectionLabel(
  event: Pick<CatalogEvent, 'home_team' | 'away_team'>,
  market: Pick<CatalogMarket, 'kind' | 'parameter'>,
  selection: Omit<CatalogSelection, 'selection_id'>,
  full: boolean,
): string {
  const words = ru.catalog.selections;
  const line = minus(selection.parameter ?? market.parameter ?? '');
  switch (selection.kind) {
    case 'home':
    case 'away': {
      const team = (selection.kind === 'home' ? event.home_team : event.away_team) ?? '';
      if (!full) {
        return selection.kind === 'home' ? words.home : words.away;
      }
      return market.kind === 'handicap' && line !== '' ? `${team} (${line})` : team;
    }
    case 'draw':
      return full ? words.drawFull : words.draw;
    case 'over':
      return full ? words.overFull(line) : words.over(line);
    case 'under':
      return full ? words.underFull(line) : words.under(line);
    case 'goals':
      return words.goals(selection.parameter ?? '');
    default:
      return selection.kind ?? '';
  }
}

// SelectionNames is what GET /catalog/selections answers: the names of bet
// selections, kept after their match has left the catalog.
export type SelectionNames = {
  selections?: Record<string, { event_id?: string; market_kind?: string; market_parameter?: string; selection_kind?: string; selection_parameter?: string }>;
  events?: Record<string, { home_team?: string; away_team?: string; league?: string; sport?: string; starts_at?: string }>;
};

// nameSelection names a selection of a bet by its match and its market:
// «Арктика — Гранит» and «Тотал: Больше 2.5». Undefined once the names are
// gone (LINE_NAMES_TTL).
export function nameSelection(names: SelectionNames, selectionId: string): { match: string; selection: string } | undefined {
  const selection = names.selections?.[selectionId];
  const event = names.events?.[selection?.event_id ?? ''];
  if (selection === undefined || event === undefined) {
    return undefined;
  }
  const market = { kind: selection.market_kind, parameter: selection.market_parameter };
  const label = selectionLabel(event, market, { kind: selection.selection_kind, parameter: selection.selection_parameter }, true);
  return { match: matchName(event), selection: `${marketName(market)}: ${label}` };
}
