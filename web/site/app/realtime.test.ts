// @vitest-environment node
import { afterEach, describe, expect, test, vi } from 'vitest';
import { OddsStore, pauseAfter, quietAfter1013, Realtime, syncEvery, trendFor, type ConnectionState, type PersonalEvent } from './realtime.ts';

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe('the odds of the page', () => {
  test('a change shows its arrow for three seconds; an older version is skipped', () => {
    vi.useFakeTimers();
    const store = new OddsStore();
    store.apply([{ selection_id: 's1', odds: '1.95', status: 'open', version: 3 }]);
    expect(store.get('s1')).toEqual({ odds: '1.95', status: 'open', version: 3, trend: undefined });
    store.apply([{ selection_id: 's1', odds: '2.10', status: 'open', version: 4 }]);
    expect(store.get('s1')?.trend).toBe('up');
    store.apply([{ selection_id: 's1', odds: '1.50', status: 'open', version: 2 }]);
    expect(store.get('s1')?.odds).toBe('2.10');
    vi.advanceTimersByTime(trendFor);
    expect(store.get('s1')?.trend).toBeUndefined();
    store.apply([{ selection_id: 's1', odds: '1.80', status: 'suspended', version: 5 }]);
    expect(store.get('s1')).toMatchObject({ trend: 'down', status: 'suspended' });
    store.apply([{ selection_id: 's1', removed: true }]);
    expect(store.get('s1')).toBeUndefined();
  });
});

// FakeSocket stands for the WebSocket of the browser.
class FakeSocket {
  static OPEN = 1;
  readyState = 0;
  url: string;
  constructor(url = '') {
    this.url = url;
  }
  sent: unknown[] = [];
  // When each command was sent, by the clock of the test.
  sentAt: number[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((message: { data: string }) => void) | null = null;
  onclose: ((event: { code: number }) => void) | null = null;
  send(text: string) {
    this.sent.push(JSON.parse(text));
    this.sentAt.push(Date.now());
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

// connection makes a Realtime over fake sockets. Without a pause of its own
// it takes the pause of the page: random, 1 to 3 s. A ticket of null is
// what a page gets when BFF does not give one.
function connection(options: { pause?: () => number; ticket?: () => string | null } = { pause: () => 10 }) {
  vi.stubGlobal('WebSocket', FakeSocket);
  const sockets: FakeSocket[] = [];
  const states: ConnectionState[] = [];
  const events: PersonalEvent[] = [];
  const store = new OddsStore();
  let tickets = 0;
  let resyncs = 0;
  const realtime = new Realtime({
    store,
    ticket: async () => {
      tickets++;
      return options.ticket === undefined ? `ticket-${tickets}` : options.ticket();
    },
    url: (ticket) => `ws://brand-a.localhost/ws?ticket=${ticket}`,
    onState: (state) => states.push(state),
    onEvent: (event) => events.push(event),
    onResync: () => resyncs++,
    pause: options.pause,
    open: (url) => {
      const socket = new FakeSocket(url);
      sockets.push(socket);
      return socket as unknown as WebSocket;
    },
  });
  return { realtime, sockets, states, events, store, tickets: () => tickets, resyncs: () => resyncs };
}

const settle = () => new Promise((resume) => setTimeout(resume, 0));

describe('the connection to realtime-service', () => {
  test('the topics held are subscribed when it opens, at most 40 in a command', async () => {
    const c = connection();
    const topics = Array.from({ length: 45 }, (_, i) => `event:${i}`);
    c.realtime.hold(topics);
    c.realtime.start();
    await settle();
    c.sockets[0].open();
    expect(c.sockets[0].sent).toEqual([
      { id: 1, op: 'subscribe', topics: topics.slice(0, 40) },
      { id: 2, op: 'subscribe', topics: topics.slice(40) },
    ]);
    expect(c.states).toEqual(['connecting', 'open']);
  });

  test('a snapshot and a newer delta give the odds; an older delta is skipped', async () => {
    const c = connection();
    c.realtime.hold(['event:e1']);
    c.realtime.start();
    await settle();
    c.sockets[0].open();
    c.sockets[0].receive({ type: 'snapshot', topic: 'event:e1', seq: 5, data: { event_id: 'e1', markets: [{ market_id: 'm1', selections: [{ selection_id: 's1', odds: '1.95', status: 'open', version: 7 }] }] } });
    c.sockets[0].receive({ type: 'delta', topic: 'event:e1', seq: 5, data: { selections: [{ selection_id: 's1', odds: '9.00', status: 'open', version: 9 }] } });
    expect(c.store.get('s1')?.odds).toBe('1.95');
    c.sockets[0].receive({ type: 'delta', topic: 'event:e1', seq: 8, data: { selections: [{ selection_id: 's1', odds: '2.00', status: 'open', version: 8 }] } });
    expect(c.store.get('s1')?.odds).toBe('2.00');
    c.sockets[0].receive({ type: 'event', data: { kind: 'bet', bet_id: 'b1', status: 'settled' } });
    expect(c.events).toEqual([{ kind: 'bet', bet_id: 'b1', status: 'settled' }]);
  });

  test('a lost connection is told and opened again with a new ticket; 1008 is not', async () => {
    vi.useFakeTimers();
    const c = connection();
    c.realtime.hold(['live']);
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    c.sockets[0].onclose?.({ code: 1001 });
    expect(c.states.at(-1)).toBe('lost');
    await vi.advanceTimersByTimeAsync(10);
    expect(c.tickets()).toBe(2);
    expect(c.sockets[1].url).toBe('ws://brand-a.localhost/ws?ticket=ticket-2');
    c.sockets[1].open();
    expect(c.states.at(-1)).toBe('open');
    expect(c.sockets[1].sent).toMatchObject([{ op: 'subscribe', topics: ['live'] }]);
    c.sockets[1].onclose?.({ code: 1008 });
    expect(c.states.at(-1)).toBe('lost');
    await vi.advanceTimersByTimeAsync(60_000);
    expect(c.sockets).toHaveLength(2);
    c.realtime.stop();
  });

  // MEC-REALTIME, DEC-100090: the pages an instance dropped come back after
  // a random pause, not all at once: 1 s and up to 3 s more, by
  // Math.random.
  test.each([
    { random: 0, pause: 1000 },
    { random: 0.5, pause: 2000 },
    { random: 0.999, pause: 2998 },
  ])('with Math.random $random the page waits $pause ms before a new ticket', async ({ random, pause }) => {
    vi.useFakeTimers();
    vi.spyOn(Math, 'random').mockReturnValue(random);
    const c = connection({});
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    c.sockets[0].onclose?.({ code: 1001 });
    await vi.advanceTimersByTimeAsync(pause - 1);
    expect(c.tickets()).toBe(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(c.tickets()).toBe(2);
    c.realtime.stop();
  });

  // While BFF gives no ticket, the page asks again after a pause each
  // time, and the pause grows with every failure in a row up to 30 s: no
  // storm, however long it lasts (fix round 1, item 4).
  test('without a ticket the page tries again after a pause that grows', async () => {
    vi.useFakeTimers();
    vi.spyOn(Math, 'random').mockReturnValue(0);
    const c = connection({ ticket: () => null });
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(c.sockets).toHaveLength(0);
    expect(c.states.filter((state) => state === 'lost').length).toBe(c.tickets());
    // Pauses of 1, 2, 4, 8, 16 and 30 s: six tries more than the first.
    expect(c.tickets()).toBe(6);
    c.realtime.stop();
    const stopped = c.tickets();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(c.tickets()).toBe(stopped);
  });

  // MEC-WEB, MEC-REALTIME: after 1013 the client takes only the topics on
  // the screen — a row says whether it is —, follows the rows as they come
  // and go, and takes all of them again after a quiet minute.
  test('after 1013 only the rows on the screen are subscribed, and all again after a quiet minute', async () => {
    vi.useFakeTimers();
    const c = connection();
    const subscribed = (socket: FakeSocket) => {
      const topics = new Set<string>();
      for (const command of socket.sent as { op: string; topics: string[] }[]) {
        command.topics.forEach((topic) => (command.op === 'subscribe' ? topics.add(topic) : topics.delete(topic)));
      }
      return [...topics].sort();
    };
    const rows = ['event:0', 'event:1', 'event:2', 'event:3'].map((topic) => c.realtime.watch(topic));
    rows[0].show(true);
    rows[1].show(true);
    c.realtime.hold(['live']);
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    expect(subscribed(c.sockets[0])).toEqual(['event:0', 'event:1', 'event:2', 'event:3', 'live']);

    c.sockets[0].onclose?.({ code: 1013 });
    await vi.advanceTimersByTimeAsync(10);
    c.sockets[1].open();
    expect(subscribed(c.sockets[1])).toEqual(['event:0', 'event:1', 'live']);
    rows[2].show(true);
    rows[0].show(false);
    await vi.advanceTimersByTimeAsync(syncEvery);
    expect(subscribed(c.sockets[1])).toEqual(['event:1', 'event:2', 'live']);

    await vi.advanceTimersByTimeAsync(quietAfter1013);
    expect(subscribed(c.sockets[1])).toEqual(['event:0', 'event:1', 'event:2', 'event:3', 'live']);
    rows[3].release();
    await vi.advanceTimersByTimeAsync(syncEvery);
    expect(subscribed(c.sockets[1])).toEqual(['event:0', 'event:1', 'event:2', 'live']);
    c.realtime.stop();
  });

  test('another 1013 before the quiet minute keeps the client on the rows on the screen', async () => {
    vi.useFakeTimers();
    const c = connection();
    const rows = ['event:0', 'event:1'].map((topic) => c.realtime.watch(topic));
    rows[0].show(true);
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    c.sockets[0].onclose?.({ code: 1013 });
    await vi.advanceTimersByTimeAsync(10);
    c.sockets[1].open();
    await vi.advanceTimersByTimeAsync(quietAfter1013 / 2);
    c.sockets[1].onclose?.({ code: 1013 });
    await vi.advanceTimersByTimeAsync(10);
    c.sockets[2].open();
    await vi.advanceTimersByTimeAsync(quietAfter1013 - 1);
    expect(c.sockets[2].sent).toMatchObject([{ op: 'subscribe', topics: ['event:0'] }]);
    await vi.advanceTimersByTimeAsync(1);
    expect(c.sockets[2].sent).toMatchObject([{ op: 'subscribe', topics: ['event:0'] }, { op: 'subscribe', topics: ['event:1'] }]);
    c.realtime.stop();
  });

  test('a close 1000 sooner than 5 s after the open waits the pause of a failure', async () => {
    vi.useFakeTimers();
    const c = connection();
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    c.sockets[0].onclose?.({ code: 1000 });
    expect(c.states.at(-1)).toBe('lost');
    expect(c.tickets()).toBe(1);
    await vi.advanceTimersByTimeAsync(10);
    expect(c.tickets()).toBe(2);
    c.realtime.stop();
  });

  test('the pause doubles with every failure in a row, from 1 to 3 s, up to 30 s', () => {
    expect([1, 2, 3, 6, 9].map((n) => pauseAfter(n, 0))).toEqual([1000, 2000, 4000, 30000, 30000]);
    expect(pauseAfter(1, 0.999)).toBe(2998);
    expect(pauseAfter(5, 0.999)).toBe(30000);
  });

  test('the end of the session of a ticket (1000) opens a new one at once, without a word of a loss', async () => {
    vi.useFakeTimers();
    const c = connection();
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    await vi.advanceTimersByTimeAsync(5000);
    c.sockets[0].onclose?.({ code: 1000 });
    await vi.advanceTimersByTimeAsync(0);
    expect(c.tickets()).toBe(2);
    expect(c.states).toEqual(['connecting', 'open']);
    c.sockets[1].open();
    expect(c.states).toEqual(['connecting', 'open', 'open']);
    c.realtime.stop();
  });

  test('a reconnect while a ticket is asked for leaves one socket only', async () => {
    vi.useFakeTimers();
    let answer: (ticket: string) => void = () => {};
    const c = connection({ pause: () => 10, ticket: () => null });
    const slow = new Realtime({
      store: c.store,
      ticket: () => new Promise<string>((resolve) => (answer = resolve)),
      url: (ticket) => `ws://x/ws?ticket=${ticket}`,
      onState: () => {},
      onEvent: () => {},
      onResync: () => {},
      open: (url) => {
        const socket = new FakeSocket(url);
        c.sockets.push(socket);
        return socket as unknown as WebSocket;
      },
    });
    slow.start();
    const first = answer;
    slow.reconnect();
    answer('second');
    first('first');
    await vi.advanceTimersByTimeAsync(0);
    expect(c.sockets.map((s) => s.url)).toEqual(['ws://x/ws?ticket=second']);
    slow.stop();
  });

  test('a connection that opens again after another asks the page to read the player again', async () => {
    vi.useFakeTimers();
    const c = connection();
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    expect(c.resyncs()).toBe(0);
    c.sockets[0].onclose?.({ code: 1006 });
    await vi.advanceTimersByTimeAsync(10);
    c.sockets[1].open();
    expect(c.resyncs()).toBe(1);
    c.realtime.stop();
  });
});

// serverCloses tells whether realtime-service would close the connection
// with 1008: its bucket holds 20 commands and gains 10 a second
// (REALTIME_COMMAND_BURST, REALTIME_COMMANDS_PER_SECOND).
function serverCloses(sentAt: number[], openedAt: number): boolean {
  let tokens = 20;
  let at = openedAt;
  for (const time of sentAt) {
    tokens = Math.min(20, tokens + ((time - at) * 10) / 1000);
    at = time;
    if (tokens < 1) {
      return true;
    }
    tokens -= 1;
  }
  return false;
}

describe('the commands a page sends', () => {
  async function opened() {
    vi.useFakeTimers();
    const c = connection();
    c.realtime.start();
    await vi.advanceTimersByTimeAsync(0);
    c.sockets[0].open();
    return { c, socket: c.sockets[0], openedAt: Date.now() };
  }

  test('60 rows mounted at once are one sync: two subscribes, not 60', async () => {
    const { c, socket } = await opened();
    for (let i = 0; i < 60; i++) {
      c.realtime.watch(`event:${i}`);
    }
    expect(socket.sent).toEqual([]);
    await vi.advanceTimersByTimeAsync(syncEvery);
    expect(socket.sent).toMatchObject([
      { op: 'subscribe', topics: Array.from({ length: 40 }, (_, i) => `event:${i}`) },
      { op: 'subscribe', topics: Array.from({ length: 20 }, (_, i) => `event:${40 + i}`) },
    ]);
    c.realtime.stop();
  });

  test('rows replaced again and again stay within the limit of the server', async () => {
    const { c, socket, openedAt } = await opened();
    let rows = Array.from({ length: 30 }, (_, i) => c.realtime.watch(`event:${i}`));
    for (let tick = 0; tick < 500; tick++) {
      // A catalog refresh replaces a row, and a row scrolls in or out.
      rows[tick % rows.length].release();
      rows[tick % rows.length] = c.realtime.watch(`event:${30 + tick}`);
      rows[(tick * 7) % rows.length].show(tick % 2 === 0);
      await vi.advanceTimersByTimeAsync(10);
    }
    await vi.advanceTimersByTimeAsync(10_000);
    const lastSecond = socket.sentAt.filter((time) => time > Date.now() - 1000).length;
    expect(serverCloses(socket.sentAt, openedAt)).toBe(false);
    expect(socket.sent.length / ((socket.sentAt.at(-1)! - openedAt) / 1000)).toBeLessThanOrEqual(10);
    expect(lastSecond).toBeLessThanOrEqual(10);
    rows.forEach((row) => row.release());
    rows = [];
    c.realtime.stop();
  });

  test('a page of a thousand rows is subscribed in time, never above the limit', async () => {
    const { c, socket, openedAt } = await opened();
    const topics = Array.from({ length: 1000 }, (_, i) => `event:${i}`);
    topics.forEach((topic) => c.realtime.watch(topic));
    await vi.advanceTimersByTimeAsync(10_000);
    const subscribed = (socket.sent as { op: string; topics: string[] }[]).flatMap((command) => command.topics);
    expect(subscribed.sort()).toEqual([...topics].sort());
    expect(serverCloses(socket.sentAt, openedAt)).toBe(false);
    c.realtime.stop();
  });
});
