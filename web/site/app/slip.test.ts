// @vitest-environment node
import { afterEach, describe, expect, test, vi } from 'vitest';
import { placeBet, placeOnce, verdictOf, type BetBody, SessionPending } from './slip.tsx';

afterEach(() => {
  vi.unstubAllGlobals();
});

// answers stubs fetch with the statuses of the tries, in order, and keeps the
// keys of idempotency they were sent with.
function answers(statuses: (number | 'network')[]) {
  const keys: string[] = [];
  vi.stubGlobal('fetch', async (_url: string, init: RequestInit) => {
    keys.push((init.headers as Record<string, string>)['Idempotency-Key']);
    const status = statuses.shift();
    if (status === 'network') {
      throw new TypeError('failed to fetch');
    }
    return new Response(JSON.stringify(status === 201 ? { bet: {}, balance: { currency: 'EUR', available: '90' } } : { code: 'X' }), { status });
  });
  return keys;
}

describe('placing a bet', () => {
  test('409, 503, 504 and a broken connection repeat the request with the same key', async () => {
    const keys = answers([409, 'network', 503, 201]);
    const answer = await placeBet({}, 'key-1', async () => {});
    expect(answer.status).toBe(201);
    expect(keys).toEqual(['key-1', 'key-1', 'key-1', 'key-1']);
  });

  // Each answer that leaves the outcome open is repeated on its own, after
  // 250, 500 and 1000 ms (MEC-BFF-REST, «Коды ответа»).
  test.each([409, 503, 504, 'network'] as const)('%s is repeated with the same key after a pause', async (status) => {
    const keys = answers([status, status, status, 201]);
    const pauses: number[] = [];
    const answer = await placeBet({}, 'key-4', async (ms) => {
      pauses.push(ms);
    });
    expect(answer.status).toBe(201);
    expect(keys).toEqual(['key-4', 'key-4', 'key-4', 'key-4']);
    expect(pauses).toEqual([250, 500, 1000]);
  });

  // An answer that settles the bet — accepted, or refused by a rule — is
  // never repeated.
  test.each([201, 400, 403, 422, 429, 500, 502])('%i is the answer at once', async (status) => {
    const keys = answers([status, 201]);
    expect((await placeBet({}, 'key-5', async () => {})).status).toBe(status);
    expect(keys).toHaveLength(1);
  });

  test('a refusal is the answer at once', async () => {
    const keys = answers([422]);
    expect((await placeBet({}, 'key-2', async () => {})).status).toBe(422);
    expect(keys).toHaveLength(1);
  });

  test('the repeats stop after four tries', async () => {
    const keys = answers([503, 503, 503, 503, 201]);
    expect((await placeBet({}, 'key-3', async () => {})).status).toBe(503);
    expect(keys).toHaveLength(4);
  });
});

describe('the verdict of an answer and the key of a request', () => {
  test.each([
    { status: 201, body: { balance: { currency: 'EUR', available: '90' } }, kind: 'accepted' },
    { status: 422, body: { code: 'ODDS_CHANGED', current_odds: '2.1' }, kind: 'refused', text: 'Деньги не списаны' },
    { status: 422, body: { code: 'LIMIT_EXCEEDED' }, kind: 'refused', text: 'Деньги не списаны' },
    { status: 422, body: { code: 'IDEMPOTENCY_KEY_REUSED' }, kind: 'reused', text: 'Мои ставки' },
    { status: 400, body: { code: 'BAD_REQUEST' }, kind: 'refused', text: 'отклонил' },
    { status: 403, body: { code: 'CSRF' }, kind: 'refused', text: 'Обновите страницу' },
    { status: 429, body: { code: 'RATE_LIMITED' }, kind: 'refused', text: 'Подождите' },
    { status: 500, body: { code: 'INTERNAL' }, kind: 'unknown', text: 'могла быть принята' },
    { status: 504, body: { code: 'DEADLINE_EXCEEDED' }, kind: 'unknown', text: 'могла быть принята' },
    { status: 0, body: null, kind: 'unknown', text: 'могла быть принята' },
  ])('$status $body.code is $kind', ({ status, body, kind, text }) => {
    const verdict = verdictOf({ status, body });
    expect(verdict.kind).toBe(kind);
    if (verdict.kind !== 'accepted') {
      expect(verdict.text).toContain(text);
      // A refusal — by a rule of placement, or before wallet-service — says
      // the money was not taken; an answer that does not tell, never.
      expect(verdict.text.includes('Деньги не списаны')).toBe(kind === 'refused');
    }
  });

  const body = (stake: string): BetBody => ({ selections: [{ selection_id: 's1', odds: '1.95', odds_version: 3 }], stake, currency: 'EUR', refuse_higher_odds: false });

  test('a changed bet after an unknown outcome learns that outcome first, with the earlier key and body', async () => {
    const sent: { key: string; stake: string }[] = [];
    const statuses = [504, 504, 504, 504, 422, 201];
    vi.stubGlobal('fetch', async (_url: string, init: RequestInit) => {
      sent.push({ key: (init.headers as Record<string, string>)['Idempotency-Key'], stake: JSON.parse(String(init.body)).stake });
      const status = statuses.shift() ?? 500;
      return new Response(JSON.stringify(status === 422 ? { code: 'ODDS_CHANGED', current_odds: '1.9' } : { balance: { currency: 'EUR', available: '80' } }), { status });
    });
    const pending = new Map<string, { key: string; body: BetBody }>();
    expect((await placeOnce(pending, 's1', body('10'))).kind).toBe('unknown');
    expect(pending.get('s1')?.body.stake).toBe('10');
    // The stake changed: the earlier request is asked once more, refused for
    // sure, and only then the new one goes with a key of its own.
    expect((await placeOnce(pending, 's1', body('20'))).kind).toBe('accepted');
    expect(sent.map((s) => s.stake)).toEqual(['10', '10', '10', '10', '10', '20']);
    expect(new Set(sent.slice(0, 5).map((s) => s.key)).size).toBe(1);
    expect(sent[5].key).not.toBe(sent[0].key);
    expect(pending.size).toBe(0);
  });

  test('an earlier request found accepted stands, and the changed one is not placed', async () => {
    const sent: string[] = [];
    const statuses = [503, 503, 503, 503, 201];
    vi.stubGlobal('fetch', async (_url: string, init: RequestInit) => {
      sent.push(JSON.parse(String(init.body)).stake);
      return new Response(JSON.stringify({ balance: { currency: 'EUR', available: '90' } }), { status: statuses.shift() ?? 500 });
    });
    const pending = new Map<string, { key: string; body: BetBody }>();
    await placeOnce(pending, 's1', body('10'));
    // The stake of the bet that stands is the earlier one.
    expect(await placeOnce(pending, 's1', body('20'))).toEqual({ kind: 'accepted', balance: { currency: 'EUR', available: '90' }, stake: '10' });
    expect(sent).toEqual(['10', '10', '10', '10', '10']);
  });

  test('a key used for another bet ends its request: the next press makes a new one', async () => {
    const keys: string[] = [];
    const statuses = [504, 504, 504, 504, 422, 201];
    vi.stubGlobal('fetch', async (_url: string, init: RequestInit) => {
      keys.push((init.headers as Record<string, string>)['Idempotency-Key']);
      const status = statuses.shift() ?? 500;
      return new Response(JSON.stringify(status === 422 ? { code: 'IDEMPOTENCY_KEY_REUSED' } : { balance: { currency: 'EUR', available: '90' } }), { status });
    });
    const pending = new Map<string, { key: string; body: BetBody }>();
    expect((await placeOnce(pending, 's1', body('10'))).kind).toBe('unknown');
    expect((await placeOnce(pending, 's1', body('10'))).kind).toBe('reused');
    expect(pending.size).toBe(0);
    expect((await placeOnce(pending, 's1', body('10'))).kind).toBe('accepted');
    expect(keys[5]).not.toBe(keys[0]);
  });

  // A reload of the page keeps the request whose answer did not come: the
  // tab gives it back with its key, to its player only, for the lifetime of
  // the key.
  const tab = () => {
    const items = new Map<string, string>();
    return { getItem: (key: string) => items.get(key) ?? null, setItem: (key: string, value: string) => void items.set(key, value) };
  };

  test('the requests of bets outlive a reload of the page, for their player only', () => {
    const storage = tab();
    const before = new SessionPending(storage, 'player-a');
    before.set('s1', { key: 'k-1', body: body('10') });
    before.set('s2', { key: 'k-2', body: body('20') });
    before.delete('s2');
    const after = new SessionPending(storage, 'player-a');
    expect(after.get('s1')).toEqual({ key: 'k-1', body: body('10') });
    expect(after.get('s2')).toBeUndefined();
    // Another player in the same tab sees none of them; they wait for theirs.
    const other = new SessionPending(storage, 'player-b');
    expect(other.get('s1')).toBeUndefined();
    other.set('s1', { key: 'k-3', body: body('5') });
    expect(new SessionPending(storage, 'player-a').get('s1')).toEqual({ key: 'k-1', body: body('10') });
    expect(new SessionPending({ getItem: () => 'not json', setItem: () => {} }, 'player-a').get('s1')).toBeUndefined();
  });

  test('a request lives the lifetime of its key, 24 hours', () => {
    const storage = tab();
    let now = 0;
    new SessionPending(storage, 'player-a', () => now).set('s1', { key: 'k-1', body: body('10') });
    now = 24 * 60 * 60 * 1000 - 1;
    expect(new SessionPending(storage, 'player-a', () => now).get('s1')).toBeDefined();
    now += 1;
    expect(new SessionPending(storage, 'player-a', () => now).get('s1')).toBeUndefined();
  });

  test('a storage that fails leaves the requests in the memory of the tab', () => {
    const full = {
      getItem: () => {
        throw new DOMException('denied', 'SecurityError');
      },
      setItem: () => {
        throw new DOMException('full', 'QuotaExceededError');
      },
    };
    const store = new SessionPending(full, 'player-a');
    store.set('s1', { key: 'k-1', body: body('10') });
    expect(store.get('s1')).toEqual({ key: 'k-1', body: body('10') });
    store.delete('s1');
    expect(store.get('s1')).toBeUndefined();
  });

});
