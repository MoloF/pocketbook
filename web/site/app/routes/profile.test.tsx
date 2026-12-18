// @vitest-environment jsdom
// The profile page (MEC-WEB-UI, «Экраны и данные», «Клиент BFF»): its tiles
// and forms come with the answer of GET /api/me, the field of the limit
// holding the saved limit, so the answer never replaces what the player
// typed, and a player changed in another tab sees nothing of the one
// before. The read is repeated while BFF refuses it for load, a read that
// failed says so, and a page that is left aborts it. BFF and
// realtime-service are fakes.

import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { ru } from '../i18n/ru.ts';
import { PlayerProvider } from '../player.tsx';
import ProfilePage from './profile.tsx';

type Reply = { status: number; body?: unknown };
type Call = { method: string; path: string; body: unknown; signal?: AbortSignal };

const saved = { player_id: 'player-1', full_name: 'Ivan Petrov', email: 'ivan@example.com', currency: 'USD', limits: { daily_stake: '100' }, kyc_status: 'none' };
const answered: Reply = { status: 200, body: { profile: saved } };

const routes: Record<string, Reply> = {
  'GET /api/balance': { status: 200, body: { balances: [{ currency: 'USD', available: '100', held: '0' }] } },
  'POST /api/realtime/ticket': { status: 200, body: { ticket: 'player-ticket' } },
  'PUT /api/me/limits': { status: 200, body: {} },
};

// backend stubs fetch for a signed-in player and keeps every call. GET
// /api/me takes its replies in turn: PlayerProvider reads it first, to name
// the player, and the page after it.
function backend(...profiles: (Reply | Promise<Reply>)[]): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal('fetch', async (path: string, init: RequestInit = {}) => {
    const call: Call = { method: init.method ?? 'GET', path, body: typeof init.body === 'string' ? JSON.parse(init.body) : undefined, signal: init.signal ?? undefined };
    calls.push(call);
    const route = `${call.method} ${call.path}`;
    const reply = (route === 'GET /api/me' ? await profiles.shift() : routes[route]) ?? { status: 404, body: { code: 'NOT_FOUND' } };
    return new Response(reply.body === undefined ? null : JSON.stringify(reply.body), { status: reply.status });
  });
  return calls;
}

const profileReads = (calls: Call[]) => calls.filter((call) => call.method === 'GET' && call.path === '/api/me');

// realtime-service is never reached: the socket stays connecting.
class FakeSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  readyState = 0;
  send() {}
  close() {}
}

beforeEach(() => {
  vi.stubGlobal('WebSocket', FakeSocket);
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  delete document.documentElement.dataset.visitor;
});

function showProfile() {
  return render(
    <PlayerProvider brandId="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" defaultCurrency="USD">
      <MemoryRouter>
        <ProfilePage />
      </MemoryRouter>
    </PlayerProvider>,
  );
}

const limitLabel = ru.profile.limitLabel('USD');

test('the limit field comes with the profile and saves what was typed', async () => {
  let answer: (reply: Reply) => void = () => {};
  const calls = backend(answered, new Promise<Reply>((resolve) => (answer = resolve)));
  showProfile();
  await waitFor(() => expect(profileReads(calls)).toHaveLength(2));
  expect(screen.getByText(ru.profile.loading)).toBeDefined();
  expect(screen.queryByLabelText(limitLabel)).toBeNull();

  answer(answered);
  const field = await screen.findByLabelText<HTMLInputElement>(limitLabel);
  expect(field.value).toBe('100');
  expect(screen.queryByText(ru.profile.loading)).toBeNull();
  expect(screen.getByText(saved.full_name)).toBeDefined();

  const save = screen.getByRole('button', { name: ru.profile.saveLimit });
  fireEvent.change(field, { target: { value: '' } });
  fireEvent.click(save);
  expect(screen.getByRole('alert').textContent).toContain(ru.profile.enterLimit);
  expect(calls.filter((call) => call.method === 'PUT')).toEqual([]);

  fireEvent.change(field, { target: { value: '50' } });
  fireEvent.click(save);
  await screen.findByText(ru.profile.limitSaved);
  expect(calls.filter((call) => call.method === 'PUT').map((call) => call.body)).toEqual([{ daily_stake: '50' }]);
});

test('a player changed in another tab sees nothing of the one before', async () => {
  let answer: (reply: Reply) => void = () => {};
  const other: Reply = { status: 200, body: { profile: { ...saved, player_id: 'player-2', full_name: 'Anna Ivanova', limits: { daily_stake: '20' } } } };
  const calls = backend(answered, answered, other, new Promise<Reply>((resolve) => (answer = resolve)));
  showProfile();
  expect((await screen.findByLabelText<HTMLInputElement>(limitLabel)).value).toBe('100');

  act(() => {
    window.dispatchEvent(new StorageEvent('storage', { key: 'pocketbook.session', newValue: '1' }));
  });
  await waitFor(() => expect(profileReads(calls)).toHaveLength(4));
  expect(screen.getByText(ru.profile.loading)).toBeDefined();
  expect(screen.queryByText(saved.full_name)).toBeNull();
  expect(screen.queryByLabelText(limitLabel)).toBeNull();

  answer(other);
  expect((await screen.findByLabelText<HTMLInputElement>(limitLabel)).value).toBe('20');
});

test('a profile refused for load is read again', async () => {
  const calls = backend(answered, { status: 503, body: { code: 'UNAVAILABLE' } }, answered);
  showProfile();
  expect((await screen.findByLabelText<HTMLInputElement>(limitLabel, undefined, { timeout: 2000 })).value).toBe('100');
  expect(profileReads(calls)).toHaveLength(3);
});

test('a profile that did not come says so', async () => {
  backend(answered, { status: 500, body: { code: 'INTERNAL' } });
  showProfile();
  expect((await screen.findByRole('alert')).textContent).toContain(ru.profile.loadFailed);
  expect(screen.queryByText(ru.profile.loading)).toBeNull();
  expect(screen.queryByLabelText(limitLabel)).toBeNull();
});

test('a page that is left aborts its read', async () => {
  const calls = backend(answered, new Promise<Reply>(() => {}));
  const { unmount } = showProfile();
  await waitFor(() => expect(profileReads(calls)).toHaveLength(2));
  const read = profileReads(calls)[1];
  expect(read.signal?.aborted).toBe(false);
  unmount();
  expect(read.signal?.aborted).toBe(true);
});
