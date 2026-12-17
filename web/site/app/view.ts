// What the loaders give the pages of the line from the catalog in memory:
// only the events a page shows, with the text of their buttons, so the HTML
// and its data for hydration stay small. Times are written on the server,
// so the browser shows the same text it hydrates.

import { isOpen, marketName, selectionLabel, sportName, type CatalogEvent, type CatalogMarket } from '@pocketbook/ui/catalog';
import { mainMarkets } from './catalog.ts';
import { ru } from './i18n/ru.ts';
import type { ShownSelection } from './odds.ts';

export type ShownMarket = { id: string; title: string; kind: string; suspended: boolean; selections: ShownSelection[] };

export type ShownEvent = {
  id: string;
  sport: string;
  league: string;
  home: string;
  away: string;
  day: string;
  time: string;
  // The start as the catalog has it, which the browser writes in its zone.
  startsAt?: string;
  live: boolean;
  minute: string;
  homeScore: string;
  awayScore: string;
  marketCount: number;
};

// The start of an event is shown in UTC, the time of the feed, and says so
// (PR-100425): the server cannot know the zone of the visitor before the
// page is rendered.
const day = new Intl.DateTimeFormat('ru-RU', { day: '2-digit', month: '2-digit', timeZone: 'UTC' });
const time = new Intl.DateTimeFormat('ru-RU', { hour: '2-digit', minute: '2-digit', timeZone: 'UTC' });

export function showEvent(event: CatalogEvent): ShownEvent {
  const startsAt = event.starts_at === undefined ? undefined : new Date(event.starts_at);
  return {
    id: event.event_id,
    sport: sportName(event.sport),
    league: event.league ?? '',
    home: event.home_team ?? '',
    away: event.away_team ?? '',
    day: startsAt === undefined ? '' : day.format(startsAt),
    time: startsAt === undefined ? '' : ru.line.utc(time.format(startsAt)),
    startsAt: event.starts_at,
    live: event.state === 'EVENT_STATE_LIVE',
    minute: `${event.minute ?? 0}′`,
    homeScore: `${event.home_score ?? 0}`,
    awayScore: `${event.away_score ?? 0}`,
    marketCount: event.markets?.length ?? 0,
  };
}

export function showMarket(event: CatalogEvent, market: CatalogMarket, full: boolean): ShownMarket {
  const title = ru.titles.event(event.home_team ?? '', event.away_team ?? '');
  return {
    id: market.market_id,
    title: marketName(market),
    kind: market.kind ?? '',
    suspended: !isOpen(market),
    selections: (market.selections ?? []).map((selection) => ({
      id: selection.selection_id,
      label: selectionLabel(event, market, selection, full),
      name: `${marketName(market)}: ${selectionLabel(event, market, selection, true)}`,
      event: title,
      suspended: !isOpen(market),
    })),
  };
}

// A row of the line: the event and its two main markets.
export type ShownRow = { event: ShownEvent; result?: ShownMarket; total?: ShownMarket };

export function showRow(event: CatalogEvent): ShownRow {
  const { result, total } = mainMarkets(event);
  return {
    event: showEvent(event),
    result: result === undefined ? undefined : showMarket(event, result, false),
    total: total === undefined ? undefined : showMarket(event, total, false),
  };
}

// The most events a page of the line shows at once.
export const eventsPerPage = 40;
