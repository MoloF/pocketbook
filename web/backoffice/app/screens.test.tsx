import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import type { ReactNode } from 'react';
import { createRoutesStub } from 'react-router';
import { afterEach, describe, expect, test, vi } from 'vitest';
import { sinceOf } from './period.ts';
import App from './root.tsx';
import BetCard from './routes/bet.tsx';
import Bets from './routes/bets.tsx';
import BrandSettings from './routes/brand.tsx';
import Entries from './routes/entries.tsx';
import Players from './routes/players.tsx';
import { StaffProvider, type Role } from './session.tsx';

// A fake BFF: each path answers its status and body; anything else is 404.
function fakeBff(answers: Record<string, { status: number; body?: unknown }>) {
  const asked: string[] = [];
  vi.stubGlobal('fetch', async (input: string, init?: RequestInit) => {
    const path = input.replace(/^\/api/, '').split('?')[0];
    asked.push(`${init?.method ?? 'GET'} ${path}`);
    const answer = answers[path] ?? { status: 404 };
    return new Response(answer.body === undefined ? '' : JSON.stringify(answer.body), { status: answer.status });
  });
  return asked;
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

// jsdom has <dialog> without its modal methods.
HTMLDialogElement.prototype.showModal ??= function (this: HTMLDialogElement) {
  this.open = true;
};
HTMLDialogElement.prototype.close ??= function (this: HTMLDialogElement) {
  this.open = false;
};

describe('the back-office gate', () => {
  const Stub = createRoutesStub([{ path: '/', Component: App }]);

  test("a visitor without a session is sent to BFF's sign-in", async () => {
    fakeBff({ '/session': { status: 401 }, '/session/refresh': { status: 401 } });
    render(<Stub />);
    expect((await screen.findByRole('link', { name: 'Войти' })).getAttribute('href')).toBe('/api/staff/login');
  });

  test('a player gets no staff screen', async () => {
    const asked = fakeBff({ '/session': { status: 200, body: { brand_id: 'b', roles: ['player'] } } });
    render(<Stub />);
    expect(await screen.findByText(/нет роли сотрудника/)).toBeDefined();
    expect(asked).not.toContain('GET /admin/brand');
  });
});

describe('the bet card', () => {
  const bet = {
    bet_id: '019b2400-0000-7000-8000-0000009c21e4',
    player_id: '019b2400-0000-7000-8000-00000048a1f0',
    selections: [{ selection_id: 's1', odds: '2.5' }],
    stake: '10',
    currency: 'EUR',
    status: 'BET_STATUS_SETTLED',
    outcome: 'OUTCOME_WIN',
    payout: '25',
    result_version: '1',
    accepted_at: '2026-12-16T14:00:00Z',
    settled_at: '2026-12-16T14:05:00Z',
  };
  const operations = [
    { operation_id: 'o2', kind: 'win', created_at: '2026-12-16T14:05:00Z', result_version: '1', currency: 'EUR', entries: [{ account: 'hold', amount: '-10' }, { account: 'cash', amount: '25' }] },
    { operation_id: 'o1', kind: 'hold', created_at: '2026-12-16T14:00:00Z', currency: 'EUR', entries: [{ account: 'cash', amount: '-10' }, { account: 'hold', amount: '10' }] },
  ];

  function showCard(role: Role) {
    fakeBff({ [`/bets/${bet.bet_id}`]: { status: 200, body: { bet } }, '/entries': { status: 200, body: { operations } }, '/catalog/selections': { status: 200, body: {} } });
    const Stub = createRoutesStub([{ path: '/bets/:id', Component: BetCard }]);
    const staff = { role, brand: { brand_id: 'b', locale: 'en-IE', currencies: [{ currency: 'EUR', decimals: 2 }] }, brandChanged: () => {}, signOut: async () => true };
    render(
      <StaffProvider value={staff}>
        <Stub initialEntries={[`/bets/${bet.bet_id}`]} />
      </StaffProvider>,
    );
  }

  test('shows the player masked and the entries that sum to the total', async () => {
    showCard('finance');
    const total = await screen.findByText((_, element) => element?.getAttribute('data-entries-total') === '15');
    expect(total).toBeDefined();
    expect(document.querySelector('[data-bet-total]')?.getAttribute('data-bet-total')).toBe('15');
    expect(screen.getByRole('link', { name: 'pl_48a1f0' })).toBeDefined();
    expect(document.body.textContent).not.toContain(bet.player_id);
    expect(screen.queryByRole('alert')).toBeNull();
  });

  test.each([
    { role: 'support', buttons: 0 },
    { role: 'finance', buttons: 2 },
    { role: 'admin', buttons: 2 },
  ] as const)('$role sees $buttons buttons that move money', async ({ role, buttons }) => {
    showCard(role);
    await screen.findByText('Защёлки');
    expect(screen.queryAllByRole('button', { name: /Рассчитать вручную|Аннулировать/ })).toHaveLength(buttons);
  });

  // The dialog names what the player gets before finance confirms: the
  // stake times the odds, nothing, or the stake back.
  test.each([
    { outcome: 'Выигрыш', payout: '25' },
    { outcome: 'Проигрыш', payout: '0' },
    { outcome: 'Возврат', payout: '10' },
  ])('a settlement by hand as «$outcome» pays $payout', async ({ outcome, payout }) => {
    showCard('finance');
    fireEvent.click(await screen.findByRole('button', { name: 'Рассчитать вручную' }));
    fireEvent.click(screen.getByRole('radio', { name: outcome }));
    expect(document.querySelector('[data-payout]')?.getAttribute('data-payout')).toBe(payout);
  });
});

// A fake BFF that answers by the whole address, query and all, and keeps
// every address it was asked.
function fakeLists(answer: (path: string, query: URLSearchParams) => unknown) {
  const asked: URL[] = [];
  vi.stubGlobal('fetch', async (input: string) => {
    const url = new URL(input.replace(/^\/api/, ''), 'http://bo.test');
    asked.push(url);
    const body = answer(url.pathname, url.searchParams);
    return new Response(JSON.stringify(body ?? { code: 'NOT_FOUND' }), { status: body === undefined ? 404 : 200 });
  });
  return asked;
}

function showScreen(path: string, Component: () => ReactNode) {
  const Stub = createRoutesStub([{ path: path.split('?')[0], Component }]);
  const brand = { brand_id: 'b', locale: 'en-IE', currencies: [{ currency: 'EUR', decimals: 2 }] };
  render(
    <StaffProvider value={{ role: 'support', brand, brandChanged: () => {}, signOut: async () => true }}>
      <Stub initialEntries={[path]} />
    </StaffProvider>,
  );
}

const playerId = (n: number) => `019b2400-0000-7000-8000-000004${String(n).padStart(5, '0')}a`;

describe("the brand's bets", () => {
  const betOf = (n: number) => ({
    bet_id: `019b2400-0000-7000-8000-000009${String(n).padStart(5, '0')}b`,
    player_id: playerId(n),
    selections: [{ selection_id: 's1', odds: '2.5' }],
    stake: '10',
    currency: 'EUR',
    status: 'BET_STATUS_VOIDED',
    accepted_at: '2026-12-16T14:00:00Z',
  });

  test('the filters reach BFF, and «Показать ещё» adds the next page', async () => {
    const asked = fakeLists((path, query) => {
      if (path !== '/bets') {
        return path === '/catalog/selections' ? {} : undefined;
      }
      return query.get('page_token') === 'p2' ? { bets: [betOf(3)] } : { bets: [betOf(1), betOf(2)], next_page_token: 'p2' };
    });
    showScreen('/bets?status=voided&period=today', Bets);

    fireEvent.click(await screen.findByRole('button', { name: 'Показать ещё' }));
    await screen.findByRole('link', { name: 'bet_00003b' });
    expect(screen.getAllByRole('link', { name: /^bet_/ }).map((link) => link.textContent)).toEqual(['bet_00001b', 'bet_00002b', 'bet_00003b']);
    expect(screen.queryByRole('button', { name: 'Показать ещё' })).toBeNull();

    const lists = asked.filter((url) => url.pathname === '/bets').map((url) => url.searchParams);
    expect(lists).toHaveLength(2);
    for (const query of lists) {
      expect(query.get('status')).toBe('voided');
      expect(query.get('from')).toBe(sinceOf('today', new Date()));
    }
    expect(lists.map((query) => query.get('page_token'))).toEqual([null, 'p2']);
  });

  test('a player is a mask, its id only in the link', async () => {
    fakeLists((path) => (path === '/bets' ? { bets: [betOf(1)] } : path === '/catalog/selections' ? {} : undefined));
    showScreen('/bets', Bets);
    const player = await screen.findByRole('link', { name: 'pl_00001a' });
    expect(player.getAttribute('href')).toBe(`/entries?player=${playerId(1)}`);
    expect(document.body.textContent).not.toContain(playerId(1));
  });
});

describe("the brand's players", () => {
  test('a player is a mask, its id only in the link', async () => {
    fakeLists((path) => (path === '/admin/players' ? { players: [{ player_id: playerId(7), masked_id: 'pl_00007a', status: 'PLAYER_STATUS_ACTIVE', currency: 'EUR' }] } : undefined));
    showScreen('/players', Players);
    const player = await screen.findByRole('link', { name: 'pl_00007a' });
    expect(player.getAttribute('href')).toBe(`/entries?player=${playerId(7)}`);
    expect(document.body.textContent).not.toContain(playerId(7));
  });

  test('the entries screen names a player by its mask', async () => {
    fakeLists((path) => (path === '/entries' ? { operations: [] } : undefined));
    showScreen(`/entries?player=${playerId(7)}`, Entries);
    expect(await screen.findByRole('heading', { name: 'Проводки игрока pl_00007a' })).toBeDefined();
    await screen.findByText('У игрока нет проводок в этом бренде.');
    expect(document.body.textContent).not.toContain(playerId(7));
  });
});

describe('the brand settings', () => {
  const brand = {
    brand_id: 'b',
    name: 'Brand A',
    domain: 'brand-a.localhost',
    region: 'EU',
    locale: 'en-IE',
    theme: 'nord',
    operator: 'Operator',
    license: 'Licence',
    accept_higher_odds: true,
    currencies: [{ currency: 'EUR', decimals: 2, stake_min: '1', stake_max: '1000', enabled: true, is_default: true }, { currency: 'USD', decimals: 2, stake_min: '1', stake_max: '1000' }],
    version: '3',
  };

  function showBrand(role: Role, put: { status: number; body?: unknown }) {
    const sent: unknown[] = [];
    vi.stubGlobal('fetch', async (input: string, init?: RequestInit) => {
      if (init?.method === 'PUT') {
        sent.push(JSON.parse(String(init.body)));
        return new Response(JSON.stringify(put.body ?? {}), { status: put.status });
      }
      if (input.startsWith('/api/admin/brand')) {
        return new Response(JSON.stringify({ ...brand, name: 'Brand A, newer', version: '4' }), { status: 200 });
      }
      return new Response('{"code":"NOT_FOUND"}', { status: 404 });
    });
    const Stub = createRoutesStub([{ path: '/brand', Component: BrandSettings }]);
    render(
      <StaffProvider value={{ role, brand, brandChanged: () => {}, signOut: async () => true }}>
        <Stub initialEntries={['/brand']} />
      </StaffProvider>,
    );
    return sent;
  }

  test.each(['support', 'finance'] as const)('%s reads the settings and cannot save them', (role) => {
    showBrand(role, { status: 403 });
    expect(screen.getByRole('textbox', { name: 'Название бренда' })).toHaveProperty('disabled', true);
    expect(screen.getByRole('radio', { name: 'USD по умолчанию' })).toHaveProperty('disabled', true);
    expect(screen.queryByRole('button', { name: 'Сохранить' })).toBeNull();
  });

  test('admin sends the settings with the version read, as a number', async () => {
    const sent = showBrand('admin', { status: 200, body: { ...brand, version: '4' } });
    fireEvent.click(screen.getByRole('radio', { name: 'USD по умолчанию' }));
    fireEvent.click(screen.getByRole('button', { name: 'Сохранить' }));
    expect(await screen.findByText(/Настройки сохранены, версия 4/)).toBeDefined();
    expect(sent[0]).toMatchObject({ version: 3, accept_higher_odds: true, currencies: [{ currency: 'EUR', is_default: false, enabled: true }, { currency: 'USD', is_default: true, enabled: false, decimals: 2 }] });
    expect(sent[0]).not.toHaveProperty('brand_id');
  });

  test('a stale version shows the newer settings', async () => {
    showBrand('admin', { status: 409, body: { code: 'STALE_VERSION' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сохранить' }));
    expect(await screen.findByText(/Настройки успели изменить/)).toBeDefined();
    expect(await screen.findByDisplayValue('Brand A, newer')).toBeDefined();
  });

  test('a domain of another brand keeps what the admin typed', async () => {
    showBrand('admin', { status: 409, body: { code: 'DOMAIN_TAKEN' } });
    fireEvent.change(screen.getByRole('textbox', { name: 'Домен' }), { target: { value: 'brand-b.localhost' } });
    fireEvent.click(screen.getByRole('button', { name: 'Сохранить' }));
    expect(await screen.findByText(/Этот домен уже у другого бренда/)).toBeDefined();
    expect(screen.getByRole('textbox', { name: 'Домен' })).toHaveProperty('value', 'brand-b.localhost');
  });
});

describe('a staff session after its access cookie expired', () => {
  const Stub = createRoutesStub([{ path: '/', Component: App }]);

  test('is refreshed once and opens the screens', async () => {
    const asked: string[] = [];
    const sessions = [401, 200];
    vi.stubGlobal('fetch', async (input: string, init?: RequestInit) => {
      const path = input.replace(/^\/api/, '').split('?')[0];
      asked.push(`${init?.method ?? 'GET'} ${path}`);
      if (path === '/session') {
        const status = sessions.shift() ?? 200;
        return new Response(status === 200 ? JSON.stringify({ brand_id: 'b', roles: ['finance'] }) : '{"code":"UNAUTHENTICATED"}', { status });
      }
      if (path === '/session/refresh') {
        return new Response('{}', { status: 200 });
      }
      if (path === '/admin/brand') {
        return new Response(JSON.stringify({ brand_id: 'b', name: 'Brand A' }), { status: 200 });
      }
      return new Response('{"code":"NOT_FOUND"}', { status: 404 });
    });
    const WithScreen = createRoutesStub([{ path: '/', Component: App, children: [{ index: true, Component: () => <p>screen</p> }] }]);
    render(<WithScreen />);
    expect(await screen.findByText('screen')).toBeDefined();
    expect(screen.getByRole('complementary').textContent).toContain('Brand A');
    expect(asked.slice(0, 3)).toEqual(['GET /session', 'POST /session/refresh', 'GET /session']);
  });

  test('without a refresh cookie shows the sign-in', async () => {
    const asked = fakeBff({ '/session': { status: 401 }, '/session/refresh': { status: 401 } });
    render(<Stub />);
    expect(await screen.findByRole('link', { name: 'Войти' })).toBeDefined();
    expect(asked).toEqual(['GET /session', 'POST /session/refresh']);
  });

  // A realm or BFF that does not answer would refuse a sign-in too.
  test.each([
    { name: 'a refresh BFF cannot serve', refresh: async () => new Response('{"code":"UNAVAILABLE"}', { status: 503 }) },
    {
      name: 'a refresh with no answer',
      refresh: async (): Promise<Response> => {
        throw new TypeError('Failed to fetch');
      },
    },
  ])('$name asks to try again, not to sign in', async ({ refresh }) => {
    vi.stubGlobal('fetch', async (input: string) => (input.startsWith('/api/session/refresh') ? refresh() : new Response('{"code":"UNAUTHENTICATED"}', { status: 401 })));
    render(<Stub />);
    expect(await screen.findByText(/Сервер не ответил/)).toBeDefined();
    expect(screen.getByRole('button', { name: 'Повторить' })).toBeDefined();
    expect(screen.queryByRole('link', { name: 'Войти' })).toBeNull();
  });
});

describe('«Показать ещё»', () => {
  test('a double click asks for the next page once', async () => {
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => (release = resolve));
    const asked: string[] = [];
    vi.stubGlobal('fetch', async (input: string) => {
      const url = new URL(input.replace(/^\/api/, ''), 'http://bo.test');
      if (url.pathname === '/admin/players') {
        asked.push(url.searchParams.get('page_token') ?? '');
        if (url.searchParams.get('page_token') === 'p2') {
          await held;
          return new Response(JSON.stringify({ players: [{ player_id: playerId(2), masked_id: 'pl_00002a' }] }), { status: 200 });
        }
        return new Response(JSON.stringify({ players: [{ player_id: playerId(1), masked_id: 'pl_00001a' }], next_page_token: 'p2' }), { status: 200 });
      }
      return new Response('{"code":"NOT_FOUND"}', { status: 404 });
    });
    showScreen('/players', Players);
    const more = await screen.findByRole('button', { name: 'Показать ещё' });
    fireEvent.click(more);
    fireEvent.click(more);
    expect(more).toHaveProperty('disabled', true);
    release();
    await screen.findByRole('link', { name: 'pl_00002a' });
    expect(screen.getAllByRole('link', { name: /^pl_/ }).map((link) => link.textContent)).toEqual(['pl_00001a', 'pl_00002a']);
    expect(asked).toEqual(['', 'p2']);
  });
});

describe('the card after an action', () => {
  const id = '019b2400-0000-7000-8000-0000009c21e4';
  const accepted = { bet_id: id, selections: [{ selection_id: 's1', odds: '2.5' }], stake: '10', currency: 'EUR', status: 'BET_STATUS_ACCEPTED', accepted_at: '2026-12-16T14:00:00Z' };
  const hold = { operation_id: 'o1', kind: 'hold', created_at: '2026-12-16T14:00:00Z', currency: 'EUR', entries: [{ account: 'cash', amount: '-10' }, { account: 'hold', amount: '10' }] };
  const win = { operation_id: 'o2', kind: 'win', manual: true, created_at: '2026-12-16T14:05:00Z', currency: 'EUR', entries: [{ account: 'hold', amount: '-10' }, { account: 'cash', amount: '25' }] };

  test('shows the bet and its entries of one moment, never a false mismatch', async () => {
    let settled = false;
    vi.stubGlobal('fetch', async (input: string, init?: RequestInit) => {
      const path = input.replace(/^\/api/, '').split('?')[0];
      if (init?.method === 'POST') {
        settled = true;
        return new Response(JSON.stringify({ bet: {} }), { status: 200 });
      }
      if (path === `/bets/${id}`) {
        const bet = settled ? { ...accepted, status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '25', settled_at: '2026-12-16T14:05:00Z', manual_settlement_at: '2026-12-16T14:05:00Z' } : accepted;
        return new Response(JSON.stringify({ bet }), { status: 200 });
      }
      if (path === '/entries') {
        return new Response(JSON.stringify({ operations: settled ? [win, hold] : [hold] }), { status: 200 });
      }
      return new Response('{}', { status: 200 });
    });
    const seen: string[] = [];
    const observer = new MutationObserver(() => seen.push(document.body.textContent ?? ''));
    observer.observe(document.body, { childList: true, subtree: true, characterData: true });
    const Stub = createRoutesStub([{ path: '/bets/:id', Component: BetCard }]);
    const staff = { role: 'finance' as const, brand: { brand_id: 'b', locale: 'en-IE', currencies: [{ currency: 'EUR', decimals: 2 }] }, brandChanged: () => {}, signOut: async () => true };
    render(
      <StaffProvider value={staff}>
        <Stub initialEntries={[`/bets/${id}`]} />
      </StaffProvider>,
    );
    fireEvent.click(await screen.findByRole('button', { name: 'Рассчитать вручную' }));
    fireEvent.click(screen.getByRole('button', { name: 'Рассчитать' }));
    await screen.findByText('Ставка рассчитана вручную: выигрыш.');
    await screen.findByText((_, element) => element?.getAttribute('data-entries-total') === '15');
    observer.disconnect();
    expect(document.querySelector('[data-bet-total]')?.getAttribute('data-bet-total')).toBe('15');
    expect(seen.some((text) => text.includes('не сходятся'))).toBe(false);
  });

  test('a bet voided after its win pays the stake back', async () => {
    const voided = { ...accepted, status: 'BET_STATUS_VOIDED', outcome: 'OUTCOME_WIN', payout: '25', settled_at: '2026-12-16T14:05:00Z', voided_at: '2026-12-16T14:09:00Z' };
    const back = { operation_id: 'o3', kind: 'void', created_at: '2026-12-16T14:09:00Z', currency: 'EUR', entries: [{ account: 'cash', amount: '-15' }] };
    fakeBff({ [`/bets/${id}`]: { status: 200, body: { bet: voided } }, '/entries': { status: 200, body: { operations: [back, { ...win, manual: false, result_version: '1' }, hold] } }, '/catalog/selections': { status: 200, body: {} } });
    const Stub = createRoutesStub([{ path: '/bets/:id', Component: BetCard }]);
    const staff = { role: 'support' as const, brand: { brand_id: 'b', locale: 'en-IE', currencies: [{ currency: 'EUR', decimals: 2 }] }, brandChanged: () => {}, signOut: async () => true };
    render(
      <StaffProvider value={staff}>
        <Stub initialEntries={[`/bets/${id}`]} />
      </StaffProvider>,
    );
    await screen.findByText('Защёлки');
    expect(document.querySelector('[data-bet-payout]')?.getAttribute('data-bet-payout')).toBe('10');
    expect(document.querySelector('[data-entries-total]')?.getAttribute('data-entries-total')).toBe('0');
    expect(screen.queryByText(/не сходятся/)).toBeNull();
  });
});

describe('a card read while its bet is settled', () => {
  const id = '019b2400-0000-7000-8000-0000009c21e4';
  const bet = { bet_id: id, selections: [{ selection_id: 's1', odds: '2.5' }], stake: '10', currency: 'EUR', status: 'BET_STATUS_SETTLED', outcome: 'OUTCOME_WIN', payout: '25', result_version: '1', accepted_at: '2026-12-16T14:00:00Z', settled_at: '2026-12-16T14:05:00Z' };
  const hold = { operation_id: 'o1', kind: 'hold', created_at: '2026-12-16T14:00:00Z', currency: 'EUR', entries: [{ account: 'cash', amount: '-10' }, { account: 'hold', amount: '10' }] };
  const win = { operation_id: 'o2', kind: 'win', result_version: '1', created_at: '2026-12-16T14:05:00Z', currency: 'EUR', entries: [{ account: 'hold', amount: '-10' }, { account: 'cash', amount: '25' }] };

  test('is read again when its entries lag behind the bet', async () => {
    const entries = [[hold], [win, hold]];
    let reads = 0;
    vi.stubGlobal('fetch', async (input: string) => {
      const path = input.replace(/^\/api/, '').split('?')[0];
      if (path === `/bets/${id}`) {
        reads++;
        return new Response(JSON.stringify({ bet }), { status: 200 });
      }
      if (path === '/entries') {
        return new Response(JSON.stringify({ operations: entries.shift() ?? [win, hold] }), { status: 200 });
      }
      return new Response('{}', { status: 200 });
    });
    const Stub = createRoutesStub([{ path: '/bets/:id', Component: BetCard }]);
    const staff = { role: 'support' as const, brand: { brand_id: 'b', locale: 'en-IE', currencies: [{ currency: 'EUR', decimals: 2 }] }, brandChanged: () => {}, signOut: async () => true };
    render(
      <StaffProvider value={staff}>
        <Stub initialEntries={[`/bets/${id}`]} />
      </StaffProvider>,
    );
    await screen.findByText((_, element) => element?.getAttribute('data-entries-total') === '15');
    expect(reads).toBe(2);
    expect(screen.queryByText(/не сходятся/)).toBeNull();
  });
});
