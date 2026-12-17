// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { createClient, readAgain, type Answer } from './bff.ts';

type Sent = { url: string; method: string; headers: Record<string, string>; body?: string };

// fakeFetch answers the requests of a test in order and keeps what was sent.
function fakeFetch(answers: { status: number; body?: unknown }[]) {
  const sent: Sent[] = [];
  const send = async (input: string | URL | Request, init?: RequestInit) => {
    sent.push({ url: String(input), method: init?.method ?? 'GET', headers: init?.headers as Record<string, string>, body: init?.body as string | undefined });
    const answer = answers.shift();
    if (answer === undefined) {
      throw new Error(`no answer for ${String(input)}`);
    }
    return new Response(answer.body === undefined ? null : JSON.stringify(answer.body), { status: answer.status });
  };
  return { send: send as typeof fetch, sent };
}

describe('the client of BFF', () => {
  test('every request goes to /api of the page with the header of the pages', async () => {
    const { send, sent } = fakeFetch([{ status: 201, body: { bet: {} } }]);
    const answer = await createClient(send).request('/bets', { method: 'POST', body: { stake: '10' }, idempotencyKey: 'k-1' });
    expect(answer.status).toBe(201);
    expect(sent).toEqual([
      {
        url: '/api/bets',
        method: 'POST',
        headers: { 'X-Pocketbook-Request': '1', 'Content-Type': 'application/json', 'Idempotency-Key': 'k-1' },
        body: '{"stake":"10"}',
      },
    ]);
  });

  test('a 401 refreshes the session once and repeats the request', async () => {
    const { send, sent } = fakeFetch([{ status: 401, body: { code: 'UNAUTHENTICATED' } }, { status: 200, body: {} }, { status: 200, body: { balances: [] } }]);
    const answer = await createClient(send).request('/balance');
    expect(answer).toEqual({ status: 200, body: { balances: [] } });
    expect(sent.map((s) => `${s.method} ${s.url}`)).toEqual(['GET /api/balance', 'POST /api/session/refresh', 'GET /api/balance']);
  });

  test('a refused refresh gives the 401 and repeats nothing', async () => {
    const { send, sent } = fakeFetch([{ status: 401, body: { code: 'UNAUTHENTICATED' } }, { status: 401, body: { code: 'UNAUTHENTICATED' } }]);
    const answer = await createClient(send).request('/balance');
    expect(answer.status).toBe(401);
    expect(sent).toHaveLength(2);
  });

  test('requests that fail at once share one refresh', async () => {
    const { send, sent } = fakeFetch([
      { status: 401 },
      { status: 401 },
      { status: 200 },
      { status: 200, body: { a: 1 } },
      { status: 200, body: { b: 2 } },
    ]);
    const client = createClient(send);
    await Promise.all([client.request('/balance'), client.request('/me')]);
    expect(sent.filter((s) => s.url === '/api/session/refresh')).toHaveLength(1);
  });

  test('no answer at all is status 0, never an exception', async () => {
    const send = (async () => {
      throw new TypeError('failed to fetch');
    }) as typeof fetch;
    expect(await createClient(send).request('/balance')).toEqual({ status: 0, body: null });
  });

  test('a page that opened no session takes a 401 as it is, without a refresh', async () => {
    const { send, sent } = fakeFetch([{ status: 401, body: { code: 'UNAUTHENTICATED' } }]);
    const answer = await createClient(send, { mayRefresh: () => false, refused: () => {} }).request('/balance');
    expect(answer.status).toBe(401);
    expect(sent.map((s) => s.url)).toEqual(['/api/balance']);
  });

  test('a refused refresh tells the page its session is over', async () => {
    const { send } = fakeFetch([{ status: 401 }, { status: 401 }]);
    let refused = 0;
    await createClient(send, { mayRefresh: () => true, refused: () => refused++ }).request('/balance');
    expect(refused).toBe(1);
  });

  test('a 401 of the session itself is the answer: the form of sign-in shows it', async () => {
    const { send, sent } = fakeFetch([{ status: 401, body: { code: 'UNAUTHENTICATED' } }]);
    const answer = await createClient(send).request('/session', { method: 'POST', body: {} });
    expect(answer.body).toEqual({ code: 'UNAUTHENTICATED' });
    expect(sent).toHaveLength(1);
  });
});

describe('an aborted request', () => {
  test('answers 0 and reaches fetch with its signal', async () => {
    const controller = new AbortController();
    let signal: AbortSignal | undefined;
    const send = (async (_input: string | URL | Request, init?: RequestInit) => {
      signal = init?.signal ?? undefined;
      controller.abort();
      throw new DOMException('aborted', 'AbortError');
    }) as typeof fetch;
    const answer = await createClient(send).request('/bets', { signal: controller.signal });
    expect(answer).toEqual({ status: 0, body: null });
    expect(signal).toBe(controller.signal);
  });
});

describe('readAgain', () => {
  const reads = (statuses: number[]) => {
    const left = [...statuses];
    return () => Promise.resolve<Answer>({ status: left.shift() ?? 200, body: null });
  };

  test.each([
    { name: 'an answer is kept', statuses: [200], status: 200, pauses: [] },
    { name: 'a bad request is kept', statuses: [400], status: 400, pauses: [] },
    { name: 'a refusal of the request itself is kept', statuses: [403], status: 403, pauses: [] },
    { name: 'a missing thing is kept', statuses: [404], status: 404, pauses: [] },
    { name: 'a failure of BFF itself is kept', statuses: [500], status: 500, pauses: [] },
    { name: 'a limit and an overload are read again', statuses: [429, 503, 200], status: 200, pauses: [500, 1000] },
    { name: 'four tries at most', statuses: [0, 504, 429, 503, 200], status: 503, pauses: [500, 1000, 2000] },
  ])('$name', async ({ statuses, status, pauses }) => {
    const waited: number[] = [];
    const answer = await readAgain(reads(statuses), {
      pause: async (ms) => {
        waited.push(ms);
      },
    });
    expect(answer.status).toBe(status);
    expect(waited).toEqual(pauses);
  });

  test('a read the screen gave up on is not tried again', async () => {
    const controller = new AbortController();
    let tries = 0;
    const answer = await readAgain(
      () => {
        tries++;
        controller.abort();
        return Promise.resolve<Answer>({ status: 503, body: null });
      },
      { signal: controller.signal, pause: async () => {} },
    );
    expect(answer.status).toBe(503);
    expect(tries).toBe(1);
  });
});
