// What a page knows of the player, and only after hydration (MEC-WEB,
// «Игрока он не знает»): the server renders the same page for everyone, and
// the browser asks BFF for the balance with the cookies of the player. A 401
// — after one refresh of the session by the client — makes a guest. The
// connection to realtime-service lives here too: by the ticket of the
// player, or of the guest of the brand.

import { createClient, type Answer } from '@pocketbook/ui/bff';
import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, useSyncExternalStore, type ReactNode, type RefObject } from 'react';
import { OddsStore, Realtime, type ConnectionState, type PersonalEvent, type Quote } from './realtime.ts';

// The mark of a session this browser opened: the cookies of the session are
// HttpOnly, so the page keeps a mark of its own beside them. Without it a
// 401 is a guest, and BFF is not asked to refresh a session there is none
// of; a refused refresh takes the mark away.
const sessionMark = 'pocketbook.session';

// readAgain asks BFF again after a pause while it answers a read refused for
// load — the limit of the player, an overloaded or late BFF, a broken
// connection —, three times at most.
async function readAgain<T>(read: () => Promise<Answer<T>>): Promise<Answer<T>> {
  let answer: Answer<T> = { status: 0, body: null };
  for (let attempt = 0; attempt < 4; attempt++) {
    if (attempt > 0) {
      await new Promise((resume) => setTimeout(resume, 500 * 2 ** (attempt - 1)));
    }
    answer = await read();
    if (![0, 429, 503, 504].includes(answer.status)) {
      break;
    }
  }
  return answer;
}

type ProfileAnswer = { profile?: { player_id?: string; currency?: string } };

const readProfile = () => readAgain(() => bff.request<ProfileAnswer>('/me'));

// whoIsSignedIn is the id of the player the cookies of the browser now
// name, as BFF reads them; none for a guest, or when BFF does not tell.
export async function whoIsSignedIn(): Promise<string | undefined> {
  return (await readProfile()).body?.profile?.player_id;
}
export const session = {
  opened: () => localStorage.setItem(sessionMark, '1'),
  closed: () => localStorage.removeItem(sessionMark),
};

export const bff = createClient(undefined, {
  mayRefresh: () => localStorage.getItem(sessionMark) === '1',
  refused: session.closed,
});

export type Balance = { currency: string; available?: string; held?: string };

export type Player = {
  kind: 'unknown' | 'guest' | 'player';
  // The id of the player, from its profile; none for a guest, and while the
  // profile is not read.
  id?: string;
  balances: Balance[];
  // The account the header and the bet slip show.
  currency: string;
  setCurrency: (currency: string) => void;
  // reload reads the balances again; applyBalance takes the balance an
  // answer of BFF gave — the only ways the balance on the screen changes.
  reload: () => Promise<void>;
  applyBalance: (balance: Balance) => void;
  signedOut: () => void;
  // resync reads the balance again and asks the pages to read what they
  // show of the player again — after a connection to realtime-service
  // opened again, or an answer of a bet that did not come.
  resync: () => void;
  onResync: (listener: () => void) => () => void;
  connection: ConnectionState;
  store: OddsStore;
  realtime: Realtime;
  onPersonalEvent: (listener: (event: PersonalEvent) => void) => () => void;
};

const PlayerContext = createContext<Player | null>(null);

export function usePlayer(): Player {
  const player = useContext(PlayerContext);
  if (player === null) {
    throw new Error('usePlayer is used outside of PlayerProvider');
  }
  return player;
}

export function PlayerProvider({ brandId, defaultCurrency, children }: { brandId: string; defaultCurrency: string; children: ReactNode }) {
  // account is the currency of the account of the player: of its first
  // balance, or, before its first top-up, of its profile.
  const [state, setState] = useState<{ kind: Player['kind']; balances: Balance[]; account?: string; id?: string }>({ kind: 'unknown', balances: [] });
  const [chosen, setCurrency] = useState<string | null>(null);
  const [connection, setConnection] = useState<ConnectionState>('connecting');
  const kind = useRef<Player['kind']>('unknown');
  kind.current = state.kind;
  const listeners = useRef(new Set<(event: PersonalEvent) => void>());
  const resyncs = useRef(new Set<() => void>());

  const reload = useCallback(async () => {
    const answer = await readAgain(() => bff.request<{ balances?: Balance[] }>('/balance'));
    if (answer.status === 200) {
      const balances = answer.body?.balances ?? [];
      // The profile names the player — whose requests of bets the slip
      // keeps — and the currency of its account before its first top-up.
      const profile = (await readProfile()).body?.profile;
      setState({ kind: 'player', balances, account: balances[0]?.currency ?? profile?.currency, id: profile?.player_id });
    } else if (answer.status === 401 || answer.status === 403) {
      setState({ kind: 'guest', balances: [] });
    }
  }, []);

  // A sign-in or a sign-out in another tab of the browser changes the
  // cookies of this one: the mark of the session changes with them, and
  // this tab reads its visitor again.
  useEffect(() => {
    const changed = (event: StorageEvent) => {
      if (event.key === sessionMark) {
        void reload();
      }
    };
    window.addEventListener('storage', changed);
    return () => window.removeEventListener('storage', changed);
  }, [reload]);

  const store = useMemo(() => new OddsStore(), []);
  const realtime = useMemo(
    () =>
      new Realtime({
        store,
        ticket: async () => {
          if (kind.current === 'player') {
            const answer = await bff.request<{ ticket: string }>('/realtime/ticket', { method: 'POST' });
            if (answer.status === 200 && answer.body !== null) {
              return answer.body.ticket;
            }
          }
          const answer = await bff.request<{ ticket: string }>('/realtime/guest-ticket', { method: 'POST', body: { brand_id: brandId } });
          return answer.status === 200 && answer.body !== null ? answer.body.ticket : null;
        },
        url: (ticket) => `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws?ticket=${encodeURIComponent(ticket)}`,
        onState: setConnection,
        onResync: () => {
          void reload();
          resyncs.current.forEach((listener) => listener());
        },
        onEvent: (event) => {
          listeners.current.forEach((listener) => listener(event));
          if (event.kind === 'balance') {
            void reload();
          }
        },
      }),
    [store, brandId, reload],
  );

  useEffect(() => {
    void reload();
  }, [reload]);

  // The page says on <html> once it knows its visitor: a guest or a player.
  // The personal widgets have rendered by then; the end-to-end tests wait
  // for it.
  useEffect(() => {
    if (state.kind !== 'unknown') {
      document.documentElement.dataset.visitor = state.kind;
    }
  }, [state.kind]);

  // The connection opens once the kind of the visitor is known, and opens
  // again with the ticket of the new one when the visitor changes.
  const started = useRef(false);
  useEffect(() => {
    if (state.kind === 'unknown') {
      return;
    }
    if (started.current) {
      realtime.reconnect();
    } else {
      started.current = true;
      realtime.start();
    }
  }, [state.kind, state.id, realtime]);
  useEffect(() => () => realtime.stop(), [realtime]);

  const onPersonalEvent = useCallback((listener: (event: PersonalEvent) => void) => {
    listeners.current.add(listener);
    return () => {
      listeners.current.delete(listener);
    };
  }, []);

  const onResync = useCallback((listener: () => void) => {
    resyncs.current.add(listener);
    return () => {
      resyncs.current.delete(listener);
    };
  }, []);

  const player: Player = {
    ...state,
    currency: chosen ?? state.account ?? defaultCurrency,
    setCurrency,
    reload,
    applyBalance: (balance) =>
      setState((before) => ({
        kind: before.kind,
        id: before.id,
        account: before.account ?? balance.currency,
        balances: [...before.balances.filter((b) => b.currency !== balance.currency), balance].sort((a, b) => a.currency.localeCompare(b.currency)),
      })),
    signedOut: () => {
      session.closed();
      setState({ kind: 'guest', balances: [] });
    },
    resync: () => {
      void reload();
      resyncs.current.forEach((listener) => listener());
    },
    onResync,
    connection,
    store,
    realtime,
    onPersonalEvent,
  };
  return <PlayerContext value={player}>{children}</PlayerContext>;
}

// useTopics keeps the topics of realtime-service subscribed while the page
// shows them.
export function useTopics(topics: string[]): void {
  const { realtime } = usePlayer();
  const key = topics.join(',');
  useEffect(() => (key === '' ? undefined : realtime.hold(key.split(','))), [realtime, key]);
}

// useShownTopic holds the topic of a row of a page and tells realtime-service
// whether the row is on the screen, by an IntersectionObserver: after a
// close 1013 only the rows on the screen keep their odds coming. Where
// there is no observer the row counts as on the screen.
export function useShownTopic(row: RefObject<Element | null>, topic: string): void {
  const { realtime } = usePlayer();
  useEffect(() => {
    const watched = realtime.watch(topic);
    const element = row.current;
    if (element === null || typeof IntersectionObserver === 'undefined') {
      watched.show(true);
      return () => watched.release();
    }
    const observer = new IntersectionObserver((entries) => watched.show(entries.some((entry) => entry.isIntersecting)));
    observer.observe(element);
    return () => {
      observer.disconnect();
      watched.release();
    };
  }, [realtime, row, topic]);
}

// useQuote is the quote of a selection; none on the server and until it
// arrives.
export function useQuote(selectionId: string): Quote | undefined {
  const { store } = usePlayer();
  return useSyncExternalStore(
    store.subscribe,
    () => store.get(selectionId),
    () => undefined,
  );
}

export function useLiveEvents(): Set<string> | null {
  const { store } = usePlayer();
  return useSyncExternalStore(
    store.subscribe,
    () => store.live,
    () => null,
  );
}

// useResync calls back when the page must read again what it shows of the
// player (Player.resync).
export function useResync(listener: () => void): void {
  const { onResync } = usePlayer();
  const latest = useRef(listener);
  latest.current = listener;
  useEffect(() => onResync(() => latest.current()), [onResync]);
}

// usePersonalEvents calls back on every personal event of the player.
export function usePersonalEvents(listener: (event: PersonalEvent) => void): void {
  const { onPersonalEvent } = usePlayer();
  const latest = useRef(listener);
  latest.current = listener;
  useEffect(() => onPersonalEvent((event) => latest.current(event)), [onPersonalEvent]);
}

export function balanceOf(player: Player, currency: string): Balance {
  return player.balances.find((b) => b.currency === currency) ?? { currency, available: '0', held: '0' };
}
