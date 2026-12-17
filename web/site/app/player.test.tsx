// @vitest-environment jsdom
// What a page does once hydrated (MEC-WEB-UI, «Связь с realtime-service», «Купон»): it learns its visitor from BFF,
// opens realtime-service with the ticket of that visitor — a guest never
// asks for the ticket of a player, and a player who signs out goes on with
// a guest's —, says so when the connection is lost, and the bet slip moves
// the balance only by the answer of BFF, says what became of the money and
// repeats a bet with its own key. BFF and realtime-service are fakes.

import type { Brand } from '@pocketbook/ui/brand';
import type { LinkComponent } from '@pocketbook/ui/components';
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { useEffect } from 'react';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { ru } from './i18n/ru.ts';
import { ConnectionNotice } from './line.tsx';
import { PlayerProvider, usePlayer, type Player } from './player.tsx';
import { Slip, SlipProvider, useSlip } from './slip.tsx';

const brandId = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';

type Call = { method: string; path: string; key?: string; body: unknown };
type Reply = { status: number; body?: unknown };
type Routes = Record<string, (call: Call) => Reply | Promise<Reply>>;

// backend stubs fetch with routes by "METHOD /api/path", the query left
// out, and keeps every call.
function backend(routes: Routes): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal('fetch', async (input: string, init: RequestInit = {}) => {
    const headers = (init.headers ?? {}) as Record<string, string>;
    const call: Call = {
      method: init.method ?? 'GET',
      path: String(input).split('?')[0],
      key: headers['Idempotency-Key'],
      body: typeof init.body === 'string' ? JSON.parse(init.body) : undefined,
    };
    calls.push(call);
    const route = routes[`${call.method} ${call.path}`];
    const reply = route === undefined ? { status: 404, body: { code: 'NOT_FOUND' } } : await route(call);
    return new Response(reply.body === undefined ? null : JSON.stringify(reply.body), { status: reply.status });
  });
  return calls;
}

// FakeSocket stands for the WebSocket of the browser and keeps every one.
class FakeSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  static all: FakeSocket[] = [];
  readyState = 0;
  closed = false;
  url: string;
  onopen: (() => void) | null = null;
  onmessage: ((message: { data: string }) => void) | null = null;
  onclose: ((event: { code: number }) => void) | null = null;
  constructor(url: string) {
    this.url = url;
    FakeSocket.all.push(this);
  }
  send() {}
  close() {
    this.closed = true;
  }
  open() {
    this.readyState = 1;
    this.onopen?.();
  }
  drop(code: number) {
    this.readyState = 3;
    this.onclose?.({ code });
  }
}

let player: Player | undefined;
function Probe() {
  player = usePlayer();
  return <ConnectionNotice />;
}

beforeEach(() => {
  FakeSocket.all = [];
  player = undefined;
  vi.stubGlobal('WebSocket', FakeSocket);
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  delete document.documentElement.dataset.visitor;
  // The slip keeps its requests in the tab (SessionPending).
  sessionStorage.clear();
});

const guestRoutes: Routes = {
  'GET /api/balance': () => ({ status: 401, body: { code: 'UNAUTHENTICATED' } }),
  'POST /api/session/refresh': () => ({ status: 401, body: { code: 'UNAUTHENTICATED' } }),
  'POST /api/realtime/guest-ticket': () => ({ status: 200, body: { ticket: 'guest-ticket' } }),
  'POST /api/realtime/ticket': () => ({ status: 200, body: { ticket: 'player-ticket' } }),
};

const playerRoutes: Routes = {
  ...guestRoutes,
  // The profile names the player: the slip takes no bet before it does.
  'GET /api/me': () => ({ status: 200, body: { profile: { player_id: 'player-1', currency: 'EUR' } } }),
  'GET /api/balance': () => ({ status: 200, body: { balances: [{ currency: 'EUR', available: '100', held: '0' }] } }),
};

const wsURL = (ticket: string) => `ws://${location.host}/ws?ticket=${ticket}`;

describe('the visitor and its connection', () => {
  // AC-100005: a guest connects by the ticket of a guest of its brand and
  // never asks for the ticket of a player.
  test('a guest connects with a ticket of a guest only', async () => {
    const calls = backend(guestRoutes);
    render(
      <PlayerProvider brandId={brandId} defaultCurrency="EUR">
        <Probe />
      </PlayerProvider>,
    );
    await waitFor(() => expect(FakeSocket.all).toHaveLength(1));
    expect(document.documentElement.dataset.visitor).toBe('guest');
    expect(FakeSocket.all[0].url).toBe(wsURL('guest-ticket'));
    expect(calls.filter((call) => call.path === '/api/realtime/ticket')).toEqual([]);
    expect(calls.find((call) => call.path === '/api/realtime/guest-ticket')?.body).toEqual({ brand_id: brandId });
  });

  // A player who signs out leaves the connection of the player: personal
  // events no longer reach the page.
  test('a player connects with a ticket of the player, and after sign-out with a guest one', async () => {
    backend(playerRoutes);
    render(
      <PlayerProvider brandId={brandId} defaultCurrency="EUR">
        <Probe />
      </PlayerProvider>,
    );
    await waitFor(() => expect(FakeSocket.all).toHaveLength(1));
    expect(FakeSocket.all[0].url).toBe(wsURL('player-ticket'));
    act(() => player?.signedOut());
    await waitFor(() => expect(FakeSocket.all).toHaveLength(2));
    expect(FakeSocket.all[0].closed).toBe(true);
    expect(FakeSocket.all[1].url).toBe(wsURL('guest-ticket'));
  });

  // MEC-WEB-UI, «Нет связи — так и сказано»: a lost connection shows the
  // Notice over the line, and a new one that opens takes it away.
  test('a lost connection shows the Notice, and a new connection takes it away', async () => {
    vi.spyOn(Math, 'random').mockReturnValue(0);
    backend(guestRoutes);
    render(
      <PlayerProvider brandId={brandId} defaultCurrency="EUR">
        <Probe />
      </PlayerProvider>,
    );
    await waitFor(() => expect(FakeSocket.all).toHaveLength(1));
    act(() => FakeSocket.all[0].open());
    expect(screen.queryByText(ru.line.disconnected)).toBeNull();
    act(() => FakeSocket.all[0].drop(1006));
    expect(screen.getByRole('status').textContent).toContain(ru.line.disconnected);
    await waitFor(() => expect(FakeSocket.all).toHaveLength(2), { timeout: 5000 });
    act(() => FakeSocket.all[1].open());
    expect(screen.queryByText(ru.line.disconnected)).toBeNull();
  });

  // The connection is still lost while the page asks for a new ticket and
  // opens a new socket — which takes as long as BFF and realtime-service
  // take to answer, or fail: the Notice stays until the new one opens.
  test('the Notice stays while a new connection is being made, until it opens', async () => {
    vi.spyOn(Math, 'random').mockReturnValue(0);
    let ticket: (reply: Reply) => void = () => {};
    let tickets = 0;
    backend({
      ...guestRoutes,
      'POST /api/realtime/guest-ticket': () =>
        ++tickets === 1 ? { status: 200, body: { ticket: 'guest-ticket' } } : new Promise<Reply>((resolve) => (ticket = resolve)),
    });
    render(
      <PlayerProvider brandId={brandId} defaultCurrency="EUR">
        <Probe />
      </PlayerProvider>,
    );
    await waitFor(() => expect(FakeSocket.all).toHaveLength(1));
    act(() => FakeSocket.all[0].open());
    act(() => FakeSocket.all[0].drop(1006));
    await waitFor(() => expect(tickets).toBe(2), { timeout: 5000 });
    expect(screen.queryByText(ru.line.disconnected)).not.toBeNull();
    await act(async () => ticket({ status: 200, body: { ticket: 'guest-ticket-2' } }));
    await waitFor(() => expect(FakeSocket.all).toHaveLength(2));
    expect(screen.queryByText(ru.line.disconnected)).not.toBeNull();
    act(() => FakeSocket.all[1].open());
    expect(screen.queryByText(ru.line.disconnected)).toBeNull();
  });
});

// The bet slip with one selection at 1.95, in EUR.
const brand: Brand = {
  brand_id: brandId,
  name: 'Brand A',
  theme: 'nord',
  locale: 'en-IE',
  accept_higher_odds: true,
  currencies: [{ currency: 'EUR', decimals: 2, stake_min: '1', stake_max: '1000', enabled: true, is_default: true }],
};

const PlainLink: LinkComponent = ({ href, className, children }) => (
  <a href={href} className={className}>
    {children}
  </a>
);

function Picked() {
  const { store } = usePlayer();
  const { toggle } = useSlip();
  useEffect(() => {
    store.apply([{ selection_id: 's1', odds: '1.95', status: 'open', version: 3 }]);
    toggle({ selectionId: 's1', event: 'Home — Away', name: 'Исход матча: Home' });
  }, []);
  return null;
}

async function slipWith(bets: (call: Call) => Reply | Promise<Reply>): Promise<Call[]> {
  const calls = backend({ ...playerRoutes, 'POST /api/bets': bets });
  render(
    <PlayerProvider brandId={brandId} defaultCurrency="EUR">
      <SlipProvider>
        <Probe />
        <Picked />
        <Slip brand={brand} Link={PlainLink} />
      </SlipProvider>
    </PlayerProvider>,
  );
  await waitFor(() => expect(document.documentElement.dataset.visitor).toBe('player'));
  await waitFor(() => expect(screen.getByRole('button', { name: 'Сделать ставку' })).toBeDefined());
  fireEvent.change(screen.getByLabelText('Сумма ставки, EUR'), { target: { value: '10' } });
  return calls;
}

const available = () => player?.balances.find((balance) => balance.currency === 'EUR')?.available;
const bets = (calls: Call[]) => calls.filter((call) => call.method === 'POST' && call.path === '/api/bets');

describe('the bet slip and the money', () => {
  // AC-100006: until BFF answers, the balance on the screen stays.
  test('the balance changes by the answer of BFF only', async () => {
    let answer: (reply: Reply) => void = () => {};
    const calls = await slipWith(() => new Promise<Reply>((resolve) => (answer = resolve)));
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await waitFor(() => expect(bets(calls)).toHaveLength(1));
    expect(available()).toBe('100');
    act(() => answer({ status: 201, body: { bet: { bet_id: 'b1' }, balance: { currency: 'EUR', available: '90', held: '10' } } }));
    await waitFor(() => expect(available()).toBe('90'));
    expect(bets(calls)[0].body).toEqual({
      selections: [{ selection_id: 's1', odds: '1.95', odds_version: 3 }],
      stake: '10',
      currency: 'EUR',
      refuse_higher_odds: false,
    });
  });

  // MEC-WEB-UI, «Купон»: a refusal says what became of the money; ODDS_CHANGED shows
  // the new odds and a button to bet at them, and the balance stays.
  test('ODDS_CHANGED says the money was not taken and offers the new odds', async () => {
    const calls = await slipWith(() => ({ status: 422, body: { code: 'ODDS_CHANGED', current_odds: '2.1' } }));
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await waitFor(() => expect(screen.getByRole('alert').textContent).toBe('Коэффициент изменился, ставка не принята. Деньги не списаны.'));
    expect(available()).toBe('100');
    fireEvent.click(screen.getByRole('button', { name: 'Поставить по 2.10' }));
    await waitFor(() => expect(bets(calls)).toHaveLength(2));
    expect((bets(calls)[1].body as { selections: { odds: string }[] }).selections[0].odds).toBe('2.1');
  });

  // MEC-IDEMPOTENCY, MEC-BFF-REST «Коды ответа»: after 409 IN_PROGRESS,
  // 503, 504 or no answer the bet may have been placed. The slip repeats it
  // with its own key, four tries; when they run out, the outcome is not
  // known, and the slip does not say that the bet was refused and the money
  // not taken.
  const unknown = (status: number) => () => {
    if (status === 0) {
      throw new TypeError('failed to fetch');
    }
    return { status, body: { code: { 409: 'IN_PROGRESS', 503: 'UNAVAILABLE', 504: 'DEADLINE_EXCEEDED' }[status] } };
  };

  test.each([409, 503, 504, 0])('after %i to every try the slip does not call the bet refused nor the money untouched', async (status) => {
    const calls = await slipWith(unknown(status));
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await waitFor(() => expect(screen.getByRole('alert')).toBeDefined(), { timeout: 5000 });
    expect(bets(calls)).toHaveLength(4);
    expect(new Set(bets(calls).map((call) => call.key)).size).toBe(1);
    expect(available()).toBe('100');
    expect(screen.getByRole('alert').textContent).not.toMatch(/Деньги не списаны|ставка не принята/);
  }, 15_000);

  // A press of the button after such an outcome repeats the same bet, with
  // the same key: if the first try was placed, the repeat gets its answer,
  // never a second bet.
  test('a press again after an unknown outcome repeats the bet with the same key', async () => {
    const calls = await slipWith(unknown(504));
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await waitFor(() => expect(bets(calls)).toHaveLength(4), { timeout: 5000 });
    // The slip offers the repeat of that request in place of a new bet.
    await waitFor(() => expect(screen.getByRole('button', { name: 'Повторить ставку' })).toHaveProperty('disabled', false));
    fireEvent.click(screen.getByRole('button', { name: 'Повторить ставку' }));
    await waitFor(() => expect(bets(calls)).toHaveLength(8), { timeout: 5000 });
    expect(new Set(bets(calls).map((call) => call.key)).size).toBe(1);
  }, 15_000);
});

describe('the requests of bets of one tab', () => {
  // Two players, one after the other, in the same tab: the request of the
  // first whose answer did not come is his alone. The second one's press
  // places his own bet with a key of its own, never the first one's.
  test("a player's press never repeats the request another player left in the tab", async () => {
    const meOf = (id: string) => () => ({ status: 200, body: { profile: { player_id: id, currency: 'EUR' } } });
    const first = backend({ ...playerRoutes, 'GET /api/me': meOf('player-a'), 'POST /api/bets': unknownAnswer });
    renderSlip();
    await waitFor(() => expect(screen.getByRole('button', { name: 'Сделать ставку' })).toBeDefined());
    fireEvent.change(screen.getByLabelText('Сумма ставки, EUR'), { target: { value: '100' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await waitFor(() => expect(bets(first)).toHaveLength(4), { timeout: 5000 });
    await waitFor(() => expect(screen.getByRole('button', { name: 'Повторить ставку' })).toHaveProperty('disabled', false));
    const keyOfA = bets(first)[0].key;
    cleanup();
    vi.unstubAllGlobals();
    vi.stubGlobal('WebSocket', FakeSocket);

    const second = backend({
      ...playerRoutes,
      'GET /api/me': meOf('player-b'),
      'POST /api/bets': () => ({ status: 201, body: { bet: { bet_id: 'b2' }, balance: { currency: 'EUR', available: '90', held: '10' } } }),
    });
    renderSlip();
    await waitFor(() => expect(screen.getByRole('button', { name: 'Сделать ставку' })).toBeDefined());
    fireEvent.change(screen.getByLabelText('Сумма ставки, EUR'), { target: { value: '10' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await waitFor(() => expect(screen.getByRole('status').textContent).toContain('Ставка принята'));
    expect(bets(second).map((call) => [(call.body as { stake: string }).stake, call.key === keyOfA])).toEqual([['10', false]]);
  }, 20_000);

  // A storage the browser refuses, or a full one: the slip goes on, with
  // its requests in the memory of the tab.
  test('a storage that throws leaves the slip working', async () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new DOMException('full', 'QuotaExceededError');
    });
    const calls = backend({
      ...playerRoutes,
      'GET /api/me': () => ({ status: 200, body: { profile: { player_id: 'player-a', currency: 'EUR' } } }),
      'POST /api/bets': () => ({ status: 201, body: { bet: { bet_id: 'b1' }, balance: { currency: 'EUR', available: '90', held: '10' } } }),
    });
    renderSlip();
    await waitFor(() => expect(player?.id).toBe('player-a'));
    fireEvent.change(screen.getByLabelText('Сумма ставки, EUR'), { target: { value: '10' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await waitFor(() => expect(screen.getByRole('status').textContent).toContain('Ставка принята'));
    expect(bets(calls)).toHaveLength(1);
    expect(Storage.prototype.setItem).toHaveBeenCalled();
  });
});

const unknownAnswer = () => ({ status: 504, body: { code: 'DEADLINE_EXCEEDED' } });

function renderSlip() {
  render(
    <PlayerProvider brandId={brandId} defaultCurrency="EUR">
      <SlipProvider>
        <Probe />
        <Picked />
        <Slip brand={brand} Link={PlainLink} />
      </SlipProvider>
    </PlayerProvider>,
  );
}

describe('a request whose answer did not come', () => {
  const pendingOf = () => JSON.parse(sessionStorage.getItem('pocketbook.pending-bets') ?? '{}') as Record<string, { key: string }>;

  // Only the server knows what became of a key, and it says so to a repeat
  // with that key. «Мои ставки» may show a bet of the same selection and
  // stake — another one, made before — and settle nothing.
  test('is settled only by a repeat with its key, whatever «Мои ставки» show', async () => {
    let answers = 0;
    const calls = backend({
      ...playerRoutes,
      'POST /api/bets': () =>
        ++answers <= 4
          ? { status: 504, body: { code: 'DEADLINE_EXCEEDED' } }
          : { status: 201, body: { bet: { bet_id: 'b1' }, balance: { currency: 'EUR', available: '90', held: '10' } } },
      'GET /api/bets': () => ({
        status: 200,
        body: { bets: [{ bet_id: 'b0', selections: [{ selection_id: 's1', odds: '1.95' }], stake: '10', currency: 'EUR', accepted_at: new Date().toISOString() }] },
      }),
    });
    renderSlip();
    await waitFor(() => expect(player?.id).toBe('player-1'));
    fireEvent.change(screen.getByLabelText('Сумма ставки, EUR'), { target: { value: '10' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    const repeat = await screen.findByRole('button', { name: 'Повторить ставку' }, { timeout: 5000 });
    expect(screen.getByRole('alert').textContent).toBe('Ответа нет — ставка могла быть принята. Проверьте «Мои ставки» или повторите: повтор не создаст вторую ставку.');
    const key = bets(calls)[0].key;
    expect(Object.values(pendingOf()).map((request) => request.key)).toEqual([key]);

    // The page reads «Мои ставки» again: the request stays as it was.
    act(() => player?.resync());
    await waitFor(() => expect(calls.some((call) => call.path === '/api/balance' && calls.indexOf(call) > 4)).toBe(true));
    expect(screen.getByRole('button', { name: 'Повторить ставку' })).toBeDefined();
    expect(Object.values(pendingOf()).map((request) => request.key)).toEqual([key]);

    fireEvent.click(repeat);
    await waitFor(() => expect(screen.getByRole('status').textContent).toContain('Ставка принята'));
    expect(bets(calls).map((call) => call.key)).toEqual([key, key, key, key, key]);
    expect(bets(calls)[4].body).toEqual(bets(calls)[0].body);
    expect(pendingOf()).toEqual({});
  }, 20_000);

  // Before the profile answers, the slip does not know whose bet it would
  // place: it waits, and says so.
  test('the slip takes no bet before the id of the player is known', async () => {
    let profile: (reply: Reply) => void = () => {};
    backend({
      ...playerRoutes,
      'GET /api/me': () => new Promise<Reply>((resolve) => (profile = resolve)),
    });
    renderSlip();
    await waitFor(() => expect(screen.getByRole('button', { name: 'Сделать ставку' })).toHaveProperty('disabled', true));
    expect(screen.getByText('Загружаем ваш счёт…')).toBeDefined();
    await act(async () => profile({ status: 200, body: { profile: { player_id: 'player-1', currency: 'EUR' } } }));
    await waitFor(() => expect(screen.getByRole('button', { name: 'Сделать ставку' })).toHaveProperty('disabled', false));
  });
});


describe('another tab of the same browser', () => {
  const profileOf = (who: () => string) => () => ({ status: 200, body: { profile: { player_id: who(), currency: 'EUR' } } });

  // Another tab signed in another player: the cookies are his now. A repeat
  // of the request of the first would place the first one's bet for him.
  test('a repeat under the cookies of another player sends nothing and reads the visitor again', async () => {
    let me = 'player-1';
    const calls = backend({ ...playerRoutes, 'GET /api/me': profileOf(() => me), 'POST /api/bets': unknownAnswer });
    renderSlip();
    await waitFor(() => expect(player?.id).toBe('player-1'));
    fireEvent.change(screen.getByLabelText('Сумма ставки, EUR'), { target: { value: '10' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    const repeat = await screen.findByRole('button', { name: 'Повторить ставку' }, { timeout: 5000 });
    me = 'player-2';
    fireEvent.click(repeat);
    await waitFor(() => expect(screen.getByRole('alert').textContent).toContain('Вход сменился в другой вкладке'));
    expect(bets(calls)).toHaveLength(4);
    await waitFor(() => expect(player?.id).toBe('player-2'));
    expect(screen.queryByRole('button', { name: 'Повторить ставку' })).toBeNull();
  }, 15_000);

  // A sign-in or a sign-out in another tab changes the mark of the session:
  // this tab reads its visitor again, and the repeat of the request of the
  // player before leaves the slip.
  test('a sign-in in another tab makes this tab read its visitor again', async () => {
    let me = 'player-1';
    backend({ ...playerRoutes, 'GET /api/me': profileOf(() => me), 'POST /api/bets': unknownAnswer });
    renderSlip();
    await waitFor(() => expect(player?.id).toBe('player-1'));
    fireEvent.change(screen.getByLabelText('Сумма ставки, EUR'), { target: { value: '10' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сделать ставку' }));
    await screen.findByRole('button', { name: 'Повторить ставку' }, { timeout: 5000 });
    me = 'player-2';
    act(() => {
      window.dispatchEvent(new StorageEvent('storage', { key: 'pocketbook.session', newValue: '1' }));
    });
    await waitFor(() => expect(player?.id).toBe('player-2'));
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Повторить ставку' })).toBeNull());
  }, 15_000);

  // One read of the profile refused for load does not leave the slip
  // waiting for the account until the next reload.
  test('the profile is read again after a refusal for load', async () => {
    let reads = 0;
    backend({
      ...playerRoutes,
      'GET /api/me': () => (++reads === 1 ? { status: 503, body: { code: 'UNAVAILABLE' } } : { status: 200, body: { profile: { player_id: 'player-1', currency: 'EUR' } } }),
    });
    renderSlip();
    await waitFor(() => expect(player?.id).toBe('player-1'), { timeout: 5000 });
    expect(reads).toBe(2);
  });
});
