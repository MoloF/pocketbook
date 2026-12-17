// @vitest-environment jsdom
// A live card shows the odds a row of the line shows first: the result of
// the match, or its main total when the match has none. Its buttons take
// their odds from the topic of the card and go into the bet slip. BFF and
// realtime-service are fakes.

import type { CatalogEvent } from '@pocketbook/ui/catalog';
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { ru } from './i18n/ru.ts';
import { LiveRow } from './line.tsx';
import { PlayerProvider } from './player.tsx';
import { SlipProvider } from './slip.tsx';
import { showRow } from './view.ts';

class FakeSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  static all: FakeSocket[] = [];
  readyState = 0;
  sent: { op: string; topics?: string[] }[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((message: { data: string }) => void) | null = null;
  onclose: ((event: { code: number }) => void) | null = null;
  constructor() {
    FakeSocket.all.push(this);
  }
  send(text: string) {
    this.sent.push(JSON.parse(text));
  }
  close() {}
  open() {
    this.readyState = 1;
    this.onopen?.();
  }
  receive(message: unknown) {
    this.onmessage?.({ data: JSON.stringify(message) });
  }
}

const guest: Record<string, { status: number; body: unknown }> = {
  'GET /api/balance': { status: 401, body: { code: 'UNAUTHENTICATED' } },
  'POST /api/session/refresh': { status: 401, body: { code: 'UNAUTHENTICATED' } },
  'POST /api/realtime/guest-ticket': { status: 200, body: { ticket: 'guest-ticket' } },
};

beforeEach(() => {
  FakeSocket.all = [];
  vi.stubGlobal('WebSocket', FakeSocket);
  vi.stubGlobal('fetch', async (input: string, init: RequestInit = {}) => {
    const reply = guest[`${init.method ?? 'GET'} ${String(input).split('?')[0]}`] ?? { status: 404, body: { code: 'NOT_FOUND' } };
    return new Response(JSON.stringify(reply.body), { status: reply.status });
  });
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  delete document.documentElement.dataset.visitor;
  sessionStorage.clear();
});

const match = {
  sport: 'football',
  league: 'League A',
  home_team: 'Home A',
  away_team: 'Away A',
  state: 'EVENT_STATE_LIVE',
  minute: 12,
} satisfies Partial<CatalogEvent>;

const total = {
  market_id: 'm-total',
  kind: 'total',
  parameter: '2.5',
  selections: [
    { selection_id: 's-over', kind: 'over', parameter: '2.5' },
    { selection_id: 's-under', kind: 'under', parameter: '2.5' },
  ],
};

// The feed with markets of two selections makes totals and handicaps only.
const withoutResult: CatalogEvent = {
  ...match,
  event_id: 'e-totals',
  markets: [
    total,
    {
      market_id: 'm-handicap',
      kind: 'handicap',
      parameter: '-1.5',
      selections: [
        { selection_id: 's-handicap-home', kind: 'home', parameter: '-1.5' },
        { selection_id: 's-handicap-away', kind: 'away', parameter: '+1.5' },
      ],
    },
  ],
};

const withResult: CatalogEvent = {
  ...match,
  event_id: 'e-result',
  markets: [
    total,
    {
      market_id: 'm-result',
      kind: 'match_result',
      selections: [
        { selection_id: 's-home', kind: 'home' },
        { selection_id: 's-draw', kind: 'draw' },
        { selection_id: 's-away', kind: 'away' },
      ],
    },
  ],
};

async function showLive(event: CatalogEvent): Promise<FakeSocket> {
  render(
    <MemoryRouter>
      <PlayerProvider brandId="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" defaultCurrency="EUR">
        <SlipProvider>
          <LiveRow row={showRow(event)} />
        </SlipProvider>
      </PlayerProvider>
    </MemoryRouter>,
  );
  await waitFor(() => expect(FakeSocket.all).toHaveLength(1));
  const socket = FakeSocket.all[0];
  act(() => socket.open());
  await waitFor(() => expect(socket.sent).toContainEqual(expect.objectContaining({ op: 'subscribe', topics: [`event:${event.event_id}`] })));
  return socket;
}

const selectionsOf = (group: HTMLElement) => within(group).getAllByRole('button').map((button) => button.dataset.selection);

describe('a live card', () => {
  test('a match without a result shows its total', async () => {
    await showLive(withoutResult);
    expect(selectionsOf(screen.getByRole('group', { name: ru.markets.total }))).toEqual(['s-over', 's-under']);
    expect(screen.queryByRole('group', { name: ru.markets.match_result })).toBeNull();
  });

  test('a match with a result shows 1, X and 2', async () => {
    await showLive(withResult);
    expect(selectionsOf(screen.getByRole('group', { name: ru.markets.match_result }))).toEqual(['s-home', 's-draw', 's-away']);
    expect(screen.queryByRole('group', { name: ru.markets.total })).toBeNull();
  });

  test('the total takes its odds from the topic and goes into the slip', async () => {
    const socket = await showLive(withoutResult);
    act(() =>
      socket.receive({
        type: 'snapshot',
        topic: 'event:e-totals',
        seq: 1,
        data: { event_id: 'e-totals', markets: [{ market_id: 'm-total', selections: [{ selection_id: 's-over', odds: '1.85', status: 'open', version: 1 }] }] },
      }),
    );
    const over = within(screen.getByRole('group', { name: ru.markets.total })).getAllByRole('button')[0];
    await waitFor(() => expect(over.textContent).toContain('1.85'));
    fireEvent.click(over);
    expect(over.getAttribute('aria-pressed')).toBe('true');
  });
});
