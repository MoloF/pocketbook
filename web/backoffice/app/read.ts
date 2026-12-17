// How the screens read BFF. A read runs when its key — a path with its
// filters — changes, and again on reload(). A new key or a screen that is
// left aborts it, retries included, so a late answer never replaces a newer
// one.

import { readAgain, type Answer } from '@pocketbook/ui/bff';
import type { SelectionNames } from '@pocketbook/ui/catalog';
import { useCallback, useEffect, useEffectEvent, useRef, useState } from 'react';
import { bff } from './session.tsx';

// get reads a path of BFF, again while BFF refuses it for load.
export function get<T>(path: string, signal: AbortSignal): Promise<Answer<T>> {
  return readAgain(() => bff.request<T>(path, { signal }), { signal });
}

export type Loaded<T> = {
  // undefined until the first read of the key ends; a reload keeps the
  // data on screen until the new data comes.
  data: T | undefined;
  reload: () => void;
};

export function useLoad<T>(key: string | null, load: (signal: AbortSignal) => Promise<T>): Loaded<T> {
  const [state, setState] = useState<{ key: string; data: T } | null>(null);
  const [round, setRound] = useState(0);
  const read = useEffectEvent(load);
  useEffect(() => {
    if (key === null) {
      return;
    }
    const controller = new AbortController();
    void read(controller.signal).then((data) => {
      if (!controller.signal.aborted) {
        setState({ key, data });
      }
    });
    return () => controller.abort();
  }, [key, round]);
  const reload = useCallback(() => setRound((n) => n + 1), []);
  return { data: state !== null && state.key === key ? state.data : undefined, reload };
}

export type Page<T> = { items: T[]; next: string };

export type Pages<T> = {
  // null until the first page comes, or when it failed.
  items: T[] | null;
  failed: boolean;
  // A further page is on its way: «Показать ещё» waits for it.
  loading: boolean;
  more: (() => void) | null;
};

// usePages reads a list a page at a time: the first page for the key, the
// next one on more(). A second more() while a page is on its way does
// nothing, so a double click cannot add a page twice.
export function usePages<T>(key: string, loadPage: (token: string, signal: AbortSignal) => Promise<Page<T> | null>): Pages<T> {
  const [state, setState] = useState<{ key: string; items: T[]; next: string; failed: boolean } | null>(null);
  const [loading, setLoading] = useState(false);
  const busy = useRef(false);
  const controller = useRef<AbortController | null>(null);
  const readFirst = useEffectEvent(loadPage);

  useEffect(() => {
    const aborter = new AbortController();
    controller.current = aborter;
    busy.current = false;
    setLoading(false);
    void readFirst('', aborter.signal).then((page) => {
      if (!aborter.signal.aborted) {
        setState(page === null ? { key, items: [], next: '', failed: true } : { key, ...page, failed: false });
      }
    });
    return () => aborter.abort();
  }, [key]);

  const shown = state !== null && state.key === key ? state : null;
  const more = async () => {
    const aborter = controller.current;
    if (shown === null || shown.next === '' || busy.current || aborter === null) {
      return;
    }
    busy.current = true;
    setLoading(true);
    const page = await loadPage(shown.next, aborter.signal);
    if (aborter.signal.aborted) {
      return;
    }
    busy.current = false;
    setLoading(false);
    setState((was) => {
      if (was === null || was.key !== key) {
        return was;
      }
      return page === null ? { ...was, failed: true } : { key, items: [...was.items, ...page.items], next: page.next, failed: false };
    });
  };

  return {
    items: shown === null || (shown.failed && shown.items.length === 0) ? null : shown.items,
    failed: shown?.failed ?? false,
    loading,
    more: shown !== null && shown.next !== '' ? () => void more() : null,
  };
}

type Listed = { next_page_token?: string };

// readPage reads one page of a BFF list; pick takes the list out of the
// answer.
export async function readPage<B extends Listed, T>(path: string, token: string, pick: (body: B) => T[] | undefined, signal: AbortSignal): Promise<Page<T> | null> {
  const separator = path.includes('?') ? '&' : '?';
  const target = token === '' ? path : `${path}${separator}page_token=${encodeURIComponent(token)}`;
  const answer = await get<B>(target, signal);
  if (answer.status !== 200 || answer.body === null) {
    return null;
  }
  return { items: pick(answer.body) ?? [], next: answer.body.next_page_token ?? '' };
}

// A list read to its end has at most this many pages: a bet has a handful
// of operations, and a BFF that hands out tokens without end must not keep
// a screen reading.
const pagesAtMost = 100;

// readAll follows the pages of a list to its end. A token seen before, or
// more pages than pagesAtMost, fails the read as an answer that did not
// come.
export async function readAll<B extends Listed, T>(path: string, pick: (body: B) => T[] | undefined, signal: AbortSignal): Promise<T[] | null> {
  const items: T[] = [];
  const seen = new Set<string>();
  let token = '';
  do {
    const page = await readPage(path, token, pick, signal);
    if (page === null || seen.size === pagesAtMost) {
      return null;
    }
    seen.add(token);
    items.push(...page.items);
    token = page.next;
    if (token !== '' && seen.has(token)) {
      return null;
    }
  } while (token !== '');
  return items;
}

// One request of GET /catalog/selections names 100 selections at most.
const namesAtOnce = 100;

// readNames reads the names of selections; null when BFF did not give them.
export async function readNames(ids: string[], signal: AbortSignal): Promise<SelectionNames | null> {
  const unique = [...new Set(ids)];
  const names: Required<SelectionNames> = { selections: {}, events: {} };
  for (let from = 0; from < unique.length; from += namesAtOnce) {
    const chunk = unique.slice(from, from + namesAtOnce);
    const answer = await get<SelectionNames>(`/catalog/selections?ids=${chunk.join(',')}`, signal);
    if (answer.status !== 200 || answer.body === null) {
      return null;
    }
    Object.assign(names.selections, answer.body.selections);
    Object.assign(names.events, answer.body.events);
  }
  return names;
}
