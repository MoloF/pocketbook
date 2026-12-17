// @vitest-environment node
import { afterEach, describe, expect, test, vi } from 'vitest';
import { readAll, readNames } from './read.ts';

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('selection names', () => {
  test('are read a hundred at a time', async () => {
    const asked: string[][] = [];
    vi.stubGlobal('fetch', async (input: string) => {
      const ids = (new URL(input, 'http://bo.test').searchParams.get('ids') ?? '').split(',');
      asked.push(ids);
      const selections = Object.fromEntries(ids.map((id) => [id, { event_id: 'e1' }]));
      return new Response(JSON.stringify({ selections, events: { e1: { home_team: 'A', away_team: 'B' } } }), { status: 200 });
    });
    const ids = Array.from({ length: 150 }, (_, n) => `s${n}`);
    const names = await readNames([...ids, 's0'], new AbortController().signal);
    expect(asked.map((chunk) => chunk.length)).toEqual([100, 50]);
    expect(Object.keys(names?.selections ?? {})).toHaveLength(150);
  });

  test('are none when BFF does not give them', async () => {
    vi.stubGlobal('fetch', async () => new Response('{"code":"NOT_FOUND"}', { status: 404 }));
    expect(await readNames(['s1'], new AbortController().signal)).toBeNull();
  });
});

describe("a list's pages", () => {
  test('is read to its end', async () => {
    vi.stubGlobal('fetch', async (input: string) => {
      const token = new URL(input, 'http://bo.test').searchParams.get('page_token');
      const body = token === null ? { operations: [1, 2], next_page_token: 'p2' } : { operations: [3] };
      return new Response(JSON.stringify(body), { status: 200 });
    });
    const all = await readAll('/entries?bet_id=b', (body: { operations?: number[]; next_page_token?: string }) => body.operations, new AbortController().signal);
    expect(all).toEqual([1, 2, 3]);
  });

  test.each([
    { name: 'a token BFF hands out again', next: (n: number) => `p${n % 2}` },
    { name: 'tokens without end', next: (n: number) => `p${n}` },
  ])('is no read at all after $name', async ({ next }) => {
    let pages = 0;
    vi.stubGlobal('fetch', async () => {
      pages++;
      return new Response(JSON.stringify({ operations: [pages], next_page_token: next(pages) }), { status: 200 });
    });
    expect(await readAll('/entries?bet_id=b', (body: { operations?: number[]; next_page_token?: string }) => body.operations, new AbortController().signal)).toBeNull();
    expect(pages).toBeLessThanOrEqual(101);
  });
});
