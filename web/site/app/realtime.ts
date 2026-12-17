// The connection of a page to realtime-service (MEC-REALTIME, MEC-WEB). Odds
// are not in the HTML: they come here, as a snapshot of every topic the
// page shows and as deltas after it, by a ticket of the guest or of the
// player. A lost connection is told to the page, which shows a Notice, and
// is opened again with a new ticket after a random pause; every topic gets
// a fresh snapshot then. Personal events — a bet, a balance — reach a
// connection of a player only, and are for the page a reason to read again.

import { compare } from '@pocketbook/ui/money';

// The state of a selection in the line.
export type Quote = { odds: string; status: string; version: number; trend?: 'up' | 'down' };

type SelectionView = { selection_id: string; market_id?: string; odds?: string; status?: string; version?: number; removed?: boolean };

export type PersonalEvent =
  | { kind: 'bet'; bet_id: string; status: string }
  | { kind: 'balance'; currency: string; available: string; held: string; version: number };

export type ConnectionState = 'connecting' | 'open' | 'lost';

// How long the arrow of a change stays (the design system).
export const trendFor = 3000;

// OddsStore keeps the quotes of the selections the page shows. A button
// reads its own quote, and only a change of it renders the button again.
export class OddsStore {
  private readonly quotes = new Map<string, Quote>();
  private readonly listeners = new Set<() => void>();
  // The ids of the events live now, from the topic live; null before it.
  live: Set<string> | null = null;

  get = (id: string): Quote | undefined => this.quotes.get(id);

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  private notify(): void {
    for (const listener of this.listeners) {
      listener();
    }
  }

  // apply takes selections of a snapshot or a delta. A quote of a version
  // older than the one kept is skipped; a change of the odds shows its
  // arrow for trendFor.
  apply(selections: SelectionView[]): void {
    for (const view of selections) {
      if (view.removed === true) {
        this.quotes.delete(view.selection_id);
        continue;
      }
      const before = this.quotes.get(view.selection_id);
      const version = view.version ?? 0;
      if (view.odds === undefined || (before !== undefined && version < before.version)) {
        continue;
      }
      const order = before === undefined ? 0 : compare(view.odds, before.odds);
      const trend = order > 0 ? 'up' : order < 0 ? 'down' : before?.trend;
      this.quotes.set(view.selection_id, { odds: view.odds, status: view.status ?? 'open', version, trend });
      if (order !== 0) {
        const id = view.selection_id;
        setTimeout(() => {
          const now = this.quotes.get(id);
          if (now !== undefined && now.version === version && now.trend !== undefined) {
            this.quotes.set(id, { ...now, trend: undefined });
            this.notify();
          }
        }, trendFor);
      }
    }
    this.notify();
  }

  setLive(ids: string[], added: string[] = [], removed: string[] = []): void {
    const live = new Set(this.live === null ? ids : [...this.live, ...ids]);
    added.forEach((id) => live.add(id));
    removed.forEach((id) => live.delete(id));
    this.live = live;
    this.notify();
  }
}

// A subscription command carries at most this many topics: an id of an
// event is 42 bytes, and a command no more than 4096 (REALTIME_MAX_FRAME_BYTES).
const topicsPerCommand = 40;

// realtime-service takes 10 commands a second from a connection, 20 at once
// (REALTIME_COMMANDS_PER_SECOND, REALTIME_COMMAND_BURST), and closes it with
// 1008 above that, for good. A page of live rows changes its topics in
// bursts, so the client gathers the changes into one sync every syncEvery
// and spends its commands from a bucket below the server's, 8 a second and
// 16 at once: whatever the rows do, it cannot outrun the server.
export const syncEvery = 200;
const commandsPerSecond = 8;
const commandBurst = 16;

// The pause before a new connection: a base of pauseFirst, doubled on
// every failure in a row, and up to twice the base more at random, so that
// the pages a stopped instance dropped do not all come back at once
// (MEC-REALTIME); never longer than pauseMost. The first pause is 1 to 3 s.
const pauseFirst = 1000;
const pauseMost = 30_000;

// After a close 1013 the client takes only the topics on the screen, until
// it has held them this long without another 1013; then all of them again.
export const quietAfter1013 = 60_000;

// A close 1000 sooner than this after the open is no end of a session: a
// ticket on a token about to expire, or a clock that differs, would
// otherwise reconnect at once, again and again. It waits the pause of a
// failure instead.
const sessionAtLeast = 5000;

type Command = { op: 'subscribe' | 'unsubscribe'; topics: string[] };

function chunked(op: Command['op'], topics: string[]): Command[] {
  const commands: Command[] = [];
  for (let i = 0; i < topics.length; i += topicsPerCommand) {
    commands.push({ op, topics: topics.slice(i, i + topicsPerCommand) });
  }
  return commands;
}

export function pauseAfter(failures: number, random: number): number {
  const base = pauseFirst * 2 ** (failures - 1);
  return Math.min(pauseMost, base * (1 + 2 * random));
}

export type RealtimeOptions = {
  // A ticket for the connection: of the player, or of the guest.
  ticket: () => Promise<string | null>;
  url: (ticket: string) => string;
  store: OddsStore;
  onEvent: (event: PersonalEvent) => void;
  onState: (state: ConnectionState) => void;
  // onResync is called when a connection opens again after another: the
  // personal events of the time between are lost, and the page reads the
  // balance and the bets again through BFF (MEC-REALTIME).
  onResync: () => void;
  // The pause before a new connection, in ms, after so many failures in a
  // row; a test sets its own.
  pause?: (failures: number) => number;
  open?: (url: string) => WebSocket;
};

export class Realtime {
  private readonly options: RealtimeOptions;
  // The topics the pages hold, with how many hold each, and of those
  // holders how many have the topic on the screen: a hold of a whole page
  // counts as on the screen, a row says so itself (watch). subscribed is
  // what the connection now has.
  private readonly held = new Map<string, number>();
  private readonly shown = new Map<string, number>();
  private subscribed = new Set<string>();
  // After a close 1013 the client could not keep up with its topics: it
  // takes only those on the screen, until it has kept up with them for
  // quietAfter1013 (MEC-WEB, MEC-REALTIME «Код закрытия»).
  private narrow = false;
  private widen: ReturnType<typeof setTimeout> | undefined;
  private openedAt = 0;
  private readonly seq = new Map<string, number>();
  private socket: WebSocket | null = null;
  private stopped = false;
  private nextId = 1;
  private retry: ReturnType<typeof setTimeout> | undefined;
  // generation tells a connection being made from the one that replaced it:
  // a connect that finds another started after it opens nothing.
  private generation = 0;
  private failures = 0;
  private opened = false;
  private syncing: ReturnType<typeof setTimeout> | undefined;
  // The commands the connection may still send: refilled with time, full
  // when it opens.
  private tokens = commandBurst;
  private tokensAt = 0;

  constructor(options: RealtimeOptions) {
    this.options = options;
  }

  start(): void {
    this.stopped = false;
    this.options.onState('connecting');
    void this.connect();
  }

  // reconnect opens the connection again with a new ticket: after the
  // player signed in or out, the ticket of the other kind.
  reconnect(): void {
    this.drop();
    void this.connect();
  }

  stop(): void {
    this.stopped = true;
    this.drop();
  }

  // hold keeps the topics subscribed while the page shows them, as on the
  // screen; the function it returns lets them go.
  hold(topics: string[]): () => void {
    for (const topic of topics) {
      this.count(this.held, topic, 1);
      this.count(this.shown, topic, 1);
    }
    this.sync();
    return () => {
      for (const topic of topics) {
        this.count(this.held, topic, -1);
        this.count(this.shown, topic, -1);
      }
      this.sync();
    };
  }

  // watch holds the topic of a row, which says by show whether it is on
  // the screen; release lets it go.
  watch(topic: string): { show: (visible: boolean) => void; release: () => void } {
    let visible = false;
    this.count(this.held, topic, 1);
    this.sync();
    return {
      show: (now) => {
        if (now !== visible) {
          visible = now;
          this.count(this.shown, topic, now ? 1 : -1);
          this.sync();
        }
      },
      release: () => {
        if (visible) {
          this.count(this.shown, topic, -1);
        }
        this.count(this.held, topic, -1);
        this.sync();
      },
    };
  }

  private count(counts: Map<string, number>, topic: string, by: number): void {
    const count = (counts.get(topic) ?? 0) + by;
    if (count > 0) {
      counts.set(topic, count);
      return;
    }
    counts.delete(topic);
    if (counts === this.held) {
      this.seq.delete(topic);
    }
  }

  // sync asks for one flush within syncEvery, however many topics change
  // meanwhile.
  private sync(): void {
    if (this.syncing === undefined) {
      this.syncing = setTimeout(() => {
        this.syncing = undefined;
        this.flush();
      }, syncEvery);
    }
  }

  // flush brings the subscription of the open connection to the topics
  // held, or after a 1013 to those of them on the screen: unsubscribes
  // first, then subscribes. What the bucket has no command for waits for
  // the next flush.
  private flush(): void {
    const socket = this.socket;
    if (socket === null || socket.readyState !== WebSocket.OPEN) {
      // A connection that opens later subscribes to what is held then.
      return;
    }
    const wanted = new Set([...this.held.keys()].filter((topic) => !this.narrow || this.shown.has(topic)));
    const commands = [
      ...chunked('unsubscribe', [...this.subscribed].filter((topic) => !wanted.has(topic))),
      ...chunked('subscribe', [...wanted].filter((topic) => !this.subscribed.has(topic))),
    ];
    for (const command of commands) {
      if (!this.take()) {
        this.sync();
        return;
      }
      socket.send(JSON.stringify({ id: this.nextId++, ...command }));
      for (const topic of command.topics) {
        if (command.op === 'subscribe') {
          this.subscribed.add(topic);
        } else {
          this.subscribed.delete(topic);
        }
      }
    }
  }

  // take spends a command from the bucket, if it has one.
  private take(): boolean {
    const now = Date.now();
    this.tokens = Math.min(commandBurst, this.tokens + ((now - this.tokensAt) * commandsPerSecond) / 1000);
    this.tokensAt = now;
    if (this.tokens < 1) {
      return false;
    }
    this.tokens -= 1;
    return true;
  }

  // drop forgets the connection and the pause before the next.
  private drop(): void {
    clearTimeout(this.retry);
    clearTimeout(this.widen);
    clearTimeout(this.syncing);
    this.syncing = undefined;
    this.generation++;
    const socket = this.socket;
    this.socket = null;
    socket?.close(1000);
  }

  private async connect(): Promise<void> {
    const generation = ++this.generation;
    let ticket: string | null = null;
    try {
      ticket = await this.options.ticket();
    } catch {
      ticket = null;
    }
    if (this.stopped || generation !== this.generation) {
      return;
    }
    if (ticket === null) {
      this.lost();
      return;
    }
    const socket = (this.options.open ?? ((url) => new WebSocket(url)))(this.options.url(ticket));
    this.socket = socket;
    socket.onopen = () => {
      if (this.socket !== socket) {
        return;
      }
      this.failures = 0;
      this.openedAt = Date.now();
      this.subscribed = new Set();
      this.tokens = commandBurst;
      this.tokensAt = this.openedAt;
      this.seq.clear();
      this.options.onState('open');
      this.flush();
      if (this.narrow) {
        clearTimeout(this.widen);
        this.widen = setTimeout(() => {
          this.narrow = false;
          this.flush();
        }, quietAfter1013);
      }
      if (this.opened) {
        this.options.onResync();
      }
      this.opened = true;
    };
    socket.onmessage = (message) => {
      if (this.socket === socket) {
        this.receive(String(message.data));
      }
    };
    socket.onclose = (event) => {
      if (this.socket !== socket || this.stopped) {
        return;
      }
      this.socket = null;
      clearTimeout(this.widen);
      switch (event.code) {
        case 1000:
          if (Date.now() - this.openedAt < sessionAtLeast) {
            this.lost();
            return;
          }
          // The session of the ticket ended (session_exp): a new ticket,
          // at once, and no word of a lost connection unless that fails.
          void this.connect();
          return;
        case 1008:
          // A fault of this client: a new connection would repeat it.
          this.options.onState('lost');
          return;
        case 1013:
          // The client did not keep up with its topics.
          this.narrow = true;
          this.lost();
          return;
        default:
          this.lost();
      }
    };
  }

  // lost says the connection is lost — the page shows it until a new one
  // opens — and opens a new one after a pause that grows with the failures.
  private lost(): void {
    this.options.onState('lost');
    this.failures++;
    const pause = this.options.pause?.(this.failures) ?? pauseAfter(this.failures, Math.random());
    clearTimeout(this.retry);
    this.retry = setTimeout(() => void this.connect(), pause);
  }

  private receive(text: string): void {
    let message: { type?: string; topic?: string; seq?: number; data?: unknown };
    try {
      message = JSON.parse(text);
    } catch {
      return;
    }
    if (message.type === 'event') {
      this.options.onEvent(message.data as PersonalEvent);
      return;
    }
    if ((message.type !== 'snapshot' && message.type !== 'delta') || message.topic === undefined || !this.held.has(message.topic)) {
      return;
    }
    // A delta older than the last one taken never comes, but one may be
    // replaced by a newer: any greater seq is taken (DEC-100090).
    const seq = message.seq ?? 0;
    if (message.type === 'delta' && seq <= (this.seq.get(message.topic) ?? -1)) {
      return;
    }
    this.seq.set(message.topic, seq);
    const data = message.data as {
      markets?: { market_id: string; selections?: SelectionView[] }[];
      selections?: SelectionView[];
      events?: string[];
      added?: string[];
      removed?: string[];
    };
    if (message.topic === 'live') {
      if (message.type === 'snapshot') {
        this.options.store.live = null;
      }
      this.options.store.setLive(data.events ?? [], data.added, data.removed);
      return;
    }
    const selections = data.selections ?? (data.markets ?? []).flatMap((market) => (market.selections ?? []).map((s) => ({ ...s, market_id: market.market_id })));
    this.options.store.apply(selections);
  }
}
