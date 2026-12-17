// The bet slip of the site (MEC-WEB-UI, «Купон», «Ставка либо принята, либо нет»). Each
// selection goes as a bet of its own, POST /api/bets with a key of
// idempotency of its own and the odds the player sees. On 409, 503, 504 or
// a broken connection the same request is sent again with the same key,
// and the answer is the one of the first (MEC-IDEMPOTENCY). The balance
// changes only by the answer of BFF; a refusal says what became of the
// money, and ODDS_CHANGED waits for the player to accept the new odds.

import { currenciesOf, digitsOf, localeOf, type Brand } from '@pocketbook/ui/brand';
import { BetSlip, type LinkComponent } from '@pocketbook/ui/components';
import { add, compare, formatAmount, fractionDigits, mulTrunc, readAmount } from '@pocketbook/ui/money';
import { createContext, useContext, useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from 'react';
import { ru } from './i18n/ru.ts';
import { balanceOf, bff, usePlayer, whoIsSignedIn, type Balance } from './player.tsx';

export type Pick = { selectionId: string; event: string; name: string };

type SlipState = { picks: Pick[]; toggle: (pick: Pick) => void; remove: (selectionId: string) => void };

const SlipContext = createContext<SlipState | null>(null);

export function useSlip(): SlipState {
  const slip = useContext(SlipContext);
  if (slip === null) {
    throw new Error('useSlip is used outside of SlipProvider');
  }
  return slip;
}

export function SlipProvider({ children }: { children: ReactNode }) {
  const [picks, setPicks] = useState<Pick[]>([]);
  const slip: SlipState = {
    picks,
    toggle: (pick) =>
      setPicks((before) => (before.some((p) => p.selectionId === pick.selectionId) ? before.filter((p) => p.selectionId !== pick.selectionId) : [...before, pick])),
    remove: (selectionId) => setPicks((before) => before.filter((p) => p.selectionId !== selectionId)),
  };
  return <SlipContext value={slip}>{children}</SlipContext>;
}

type PlaceAnswer = { status: number; body: { code?: string; current_odds?: string; balance?: Balance } | null };

// The body of POST /api/bets for one selection.
export type BetBody = {
  selections: { selection_id: string; odds: string; odds_version: number }[];
  stake: string;
  currency: string;
  refuse_higher_odds: boolean;
};

// The repeats of a bet whose answer did not come: 409 IN_PROGRESS, 503,
// 504 or no answer at all. Four tries, 250, 500 and 1000 ms apart.
const tries = 4;
const repeatOn = new Set([0, 409, 503, 504]);

export async function placeBet(body: unknown, key: string, sleep = (ms: number) => new Promise((resume) => setTimeout(resume, ms))): Promise<PlaceAnswer> {
  let answer: PlaceAnswer = { status: 0, body: null };
  for (let attempt = 0; attempt < tries; attempt++) {
    if (attempt > 0) {
      await sleep(250 * 2 ** (attempt - 1));
    }
    answer = await bff.request<PlaceAnswer['body']>('/bets', { method: 'POST', body, idempotencyKey: key });
    if (!repeatOn.has(answer.status)) {
      return answer;
    }
  }
  return answer;
}

// What an answer of BFF says of a bet (MEC-BFF-REST, «Коды ответа»):
// accepted; refused, by a rule of placement — the money was not taken — or
// before wallet-service saw it; or not known — no answer, 409, a 5xx —, and
// the bet may stand. A key used for another bet means one was placed with
// it: that is not known here either.
export type Verdict =
  | { kind: 'accepted'; balance?: Balance; stake?: string }
  | { kind: 'refused'; text: string; currentOdds?: string }
  | { kind: 'reused'; text: string }
  | { kind: 'unknown'; text: string };

export function verdictOf(answer: PlaceAnswer): Verdict {
  const code = answer.body?.code ?? '';
  switch (answer.status) {
    case 201:
      return { kind: 'accepted', balance: answer.body?.balance };
    case 422:
      if (ru.slip.refused[code] !== undefined) {
        return { kind: 'refused', text: ru.slip.refused[code], currentOdds: code === 'ODDS_CHANGED' ? answer.body?.current_odds : undefined };
      }
      return code === 'IDEMPOTENCY_KEY_REUSED' ? { kind: 'reused', text: ru.slip.keyReused } : { kind: 'unknown', text: ru.slip.unknown };
    case 400:
    case 413:
      return { kind: 'refused', text: ru.slip.badRequest };
    case 401:
      return { kind: 'refused', text: ru.slip.signIn };
    case 403:
      return { kind: 'refused', text: ru.slip.forbidden };
    case 429:
      return { kind: 'refused', text: ru.slip.tooMany };
    default:
      return { kind: 'unknown', text: ru.slip.unknown };
  }
}

// A request of a bet whose answer is not known yet, and the store of them
// by selection.
export type PendingBet = { key: string; body: BetBody };
export type PendingStore = {
  get(selectionId: string): PendingBet | undefined;
  set(selectionId: string, pending: PendingBet): void;
  delete(selectionId: string): void;
};

export type TabStorage = { getItem(key: string): string | null; setItem(key: string, value: string): void };

// The lifetime of a key of idempotency in wallet-service
// (WALLET_IDEMPOTENCY_TTL): past it a repeat would be a new bet anyway.
const pendingLifetime = 24 * 60 * 60 * 1000;

const pendingKey = 'pocketbook.pending-bets';

type StoredBet = PendingBet & { owner: string; at: number };

// SessionPending keeps the requests of bets whose answer is not known in
// the sessionStorage of the tab, so that they outlive a reload of the page,
// which clears the slip. The next bet on the same selection repeats such a
// request with its key first (placeOnce), and never makes a second bet of
// it (MEC-IDEMPOTENCY). Every request belongs to the player who sent it: a
// key names a bet of one player, and another one signed in in the same tab
// never repeats it — the requests of others are kept for them, unseen. A
// request lives the lifetime of its key. A storage that fails — full, or
// refused by the browser — leaves the requests in the memory of the tab,
// and the slip goes on.
export class SessionPending implements PendingStore {
  private storage: TabStorage | null;
  private readonly owner: string;
  private readonly now: () => number;
  private readonly bets: Record<string, StoredBet>;

  constructor(storage: TabStorage | null, owner: string, now: () => number = Date.now) {
    this.storage = storage;
    this.owner = owner;
    this.now = now;
    let read: Record<string, StoredBet> = {};
    try {
      read = JSON.parse(storage?.getItem(pendingKey) ?? '{}') as Record<string, StoredBet>;
    } catch {
      // A value the page did not write, or a storage it may not read.
    }
    this.bets = Object.fromEntries(Object.entries(read).filter(([, bet]) => this.now() - bet.at < pendingLifetime));
  }

  get(selectionId: string): PendingBet | undefined {
    const bet = this.bets[this.slot(selectionId)];
    return bet === undefined ? undefined : { key: bet.key, body: bet.body };
  }

  // set keeps a request; at is when it was first sent, which a repeat with
  // the same key does not move.
  set(selectionId: string, pending: PendingBet): void {
    const before = this.bets[this.slot(selectionId)];
    const at = before !== undefined && before.key === pending.key ? before.at : this.now();
    this.bets[this.slot(selectionId)] = { ...pending, owner: this.owner, at };
    this.save();
  }

  delete(selectionId: string): void {
    delete this.bets[this.slot(selectionId)];
    this.save();
  }

  private slot(selectionId: string): string {
    return `${this.owner} ${selectionId}`;
  }

  private save(): void {
    try {
      this.storage?.setItem(pendingKey, JSON.stringify(this.bets));
    } catch {
      this.storage = null;
    }
  }
}

// placeOnce places the bet of a selection with the key of its request. A
// key lives with its exact body until BFF answers for sure: a press again
// after an answer that did not come repeats the same request with the same
// key, and never places a second bet (MEC-IDEMPOTENCY). A body that changed
// since — another stake, odds or flag — waits until the outcome of the
// earlier request is known: that request is asked once more first, and
// only after a sure refusal does the new body get a new key. An accepted
// verdict carries the stake of the bet placed, which may be the earlier
// one; a key used for another bet ends its request too. Nothing else ends a
// request: only the server knows what became of a key.
export async function placeOnce(pending: PendingStore, selectionId: string, body: BetBody): Promise<Verdict> {
  const earlier = pending.get(selectionId);
  if (earlier !== undefined && JSON.stringify(earlier.body) !== JSON.stringify(body)) {
    const verdict = verdictOf(await placeBet(earlier.body, earlier.key));
    if (verdict.kind !== 'refused') {
      if (verdict.kind !== 'unknown') {
        pending.delete(selectionId);
      }
      return verdict.kind === 'accepted' ? { ...verdict, stake: earlier.body.stake } : verdict;
    }
    pending.delete(selectionId);
  }
  const kept = pending.get(selectionId);
  const key = kept?.key ?? crypto.randomUUID();
  pending.set(selectionId, { key, body });
  const verdict = verdictOf(await placeBet(body, key));
  if (verdict.kind !== 'unknown') {
    pending.delete(selectionId);
  }
  return verdict.kind === 'accepted' ? { ...verdict, stake: body.stake } : verdict;
}

export function Slip({ brand, Link }: { brand: Brand; Link: LinkComponent }) {
  const player = usePlayer();
  const { picks, remove } = useSlip();
  const [stake, setStake] = useState('10');
  const [stakeError, setStakeError] = useState<string>();
  const [acceptHigher, setAcceptHigher] = useState(brand.accept_higher_odds === true);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<string>();
  // The requests of bets whose answer is not known yet, of the player
  // signed in, in the storage of the tab; made in the browser only. The
  // slip takes no bet until it knows the id of the player (Player.id).
  const stores = useRef(new Map<string, SessionPending>());
  const storeOf = (owner: string): SessionPending => {
    let store = stores.current.get(owner);
    if (store === undefined) {
      let storage: TabStorage | null = null;
      try {
        storage = window.sessionStorage;
      } catch {
        // A browser that refuses the storage: the memory of the tab.
      }
      store = new SessionPending(storage, owner);
      stores.current.set(owner, store);
    }
    return store;
  };
  // The selection whose last request got no answer that tells: only a
  // repeat of that request with its key can (MEC-IDEMPOTENCY). A new
  // visitor has no such request in this slip.
  const [unknown, setUnknown] = useState<string>();
  useEffect(() => {
    setUnknown(undefined);
  }, [player.kind, player.id]);
  // The selection refused with ODDS_CHANGED: the odds it was sent at and
  // the odds of the line BFF answered.
  const [changed, setChanged] = useState<{ selectionId: string; sent: string; price: string }>();
  const [accepted, setAccepted] = useState<{ count: number; reserved: string; available: string }>();

  // The slip shows the odds of the line now; it renders again when any of
  // its selections changes.
  useSyncExternalStore(
    player.store.subscribe,
    () => picks.map((p) => `${p.selectionId}=${player.store.get(p.selectionId)?.odds ?? ''}`).join(),
    () => '',
  );
  const oddsOf = (pick: Pick) => (changed?.selectionId === pick.selectionId ? changed.price : player.store.get(pick.selectionId)?.odds);

  const currency = player.currency;
  const settings = currenciesOf(brand).find((c) => c.currency === currency);
  const digits = digitsOf(brand, currency);
  const money = (amount: string) => formatAmount(amount, currency, digits, localeOf(brand));
  const amount = readAmount(stake);
  const priced = picks.filter((pick) => oddsOf(pick) !== undefined);
  const total = amount === null ? '0' : priced.reduce((sum) => add(sum, amount), '0');
  const payout = amount === null ? '0' : priced.reduce((sum, pick) => add(sum, mulTrunc(amount, oddsOf(pick) ?? '0')), '0');

  // check gives the error of the stake, or none: the field is checked when
  // the slip is sent, never as the player types.
  const check = (): string | undefined => {
    if (amount === null || compare(amount, '0') <= 0) {
      return ru.slip.enterStake;
    }
    if (fractionDigits(amount) > digits) {
      return ru.slip.tooManyDigits(digits);
    }
    if (settings?.stake_min !== undefined && compare(amount, settings.stake_min) < 0) {
      return ru.slip.belowMin(money(settings.stake_min));
    }
    if (settings?.stake_max !== undefined && compare(amount, settings.stake_max) > 0) {
      return ru.slip.aboveMax(money(settings.stake_max));
    }
    if (compare(total, balanceOf(player, currency).available ?? '0') > 0) {
      return ru.slip.noFunds(currency);
    }
    return undefined;
  };

  // bodyOf is the request of a bet on a selection at the odds given, with
  // the stake, the currency and the flag of the slip now.
  const bodyOf = (pick: Pick, odds: string, stakeOf: string): BetBody => ({
    selections: [{ selection_id: pick.selectionId, odds, odds_version: player.store.get(pick.selectionId)?.version ?? 1 }],
    stake: stakeOf,
    currency,
    refuse_higher_odds: !acceptHigher,
  });

  // send places the bets one by one and stops at the first answer that is
  // not an acceptance: the bets placed are taken out of the slip, and the
  // notice counts them beside what stopped the rest. The stake is checked
  // for a new bet, not for a repeat, which sends what was sent.
  const send = async (bets: { pick: Pick; body: BetBody }[], repeat: boolean) => {
    if (player.kind !== 'player' || player.id === undefined) {
      setNotice(ru.slip.signIn);
      return;
    }
    if (!repeat) {
      const error = check();
      setStakeError(error);
      if (error !== undefined) {
        return;
      }
    }
    setBusy(true);
    setNotice(undefined);
    let placed = 0;
    // What the bets placed reserved: the stakes of the requests that were
    // accepted, which may be earlier ones than the stake typed now.
    let reserved = '0';
    let balance: Balance | undefined;
    const tell = (text: string) => setNotice(placed > 0 ? `${ru.slip.placedSome(placed)} ${text}` : text);
    const pending = storeOf(player.id);
    for (const { pick, body } of bets) {
      // A stored request is repeated under the cookies of the browser now:
      // another tab may have signed in another player since this one read
      // its visitor, and the key would place the bet of the first for the
      // second. The tab asks BFF who it is first, and on another player
      // sends nothing and reads its visitor again.
      if (pending.get(pick.selectionId) !== undefined && (await whoIsSignedIn()) !== player.id) {
        setUnknown(undefined);
        setChanged(undefined);
        tell(ru.slip.visitorChanged);
        setBusy(false);
        void player.reload();
        return;
      }
      const verdict = await placeOnce(pending, pick.selectionId, body);
      setUnknown(verdict.kind === 'unknown' ? pick.selectionId : undefined);
      if (verdict.kind === 'accepted') {
        placed++;
        reserved = add(reserved, verdict.stake ?? body.stake);
        balance = verdict.balance ?? balance;
        if (verdict.balance !== undefined) {
          player.applyBalance(verdict.balance);
        }
        remove(pick.selectionId);
        continue;
      }
      const odds = body.selections[0].odds;
      setChanged(verdict.kind === 'refused' && verdict.currentOdds !== undefined ? { selectionId: pick.selectionId, sent: odds, price: verdict.currentOdds } : undefined);
      tell(verdict.text);
      if (verdict.kind === 'reused') {
        // A bet with this key stands: the selection leaves the slip.
        remove(pick.selectionId);
      }
      if (verdict.kind === 'unknown' || verdict.kind === 'reused') {
        // The bet may stand, or stands: the balance and «Мои ставки» are
        // read again. They settle nothing: only the answer to a repeat with
        // the key tells what became of the request.
        player.resync();
      }
      setBusy(false);
      return;
    }
    setChanged(undefined);
    setBusy(false);
    if (placed > 0 && balance !== undefined) {
      setAccepted({ count: placed, reserved: money(reserved), available: money(balance.available ?? '0') });
    }
  };

  const onPlace = () => {
    setAccepted(undefined);
    if (amount === null) {
      setStakeError(check());
      return;
    }
    void send(
      picks.flatMap((pick) => {
        const odds = oddsOf(pick);
        return odds === undefined ? [] : [{ pick, body: bodyOf(pick, odds, amount) }];
      }),
      false,
    );
  };
  const onPlaceChanged = () => {
    const pick = picks.find((p) => p.selectionId === changed?.selectionId);
    if (pick !== undefined && changed !== undefined && amount !== null) {
      void send([{ pick, body: bodyOf(pick, changed.price, amount) }], false);
    }
  };
  // onRepeat sends the request whose answer did not come again, as it was,
  // with its key.
  const onRepeat = () => {
    const pick = picks.find((p) => p.selectionId === unknown);
    const request = pick === undefined || player.id === undefined ? undefined : storeOf(player.id).get(pick.selectionId);
    if (pick !== undefined && request !== undefined) {
      void send([{ pick, body: request.body }], true);
    }
  };
  // While the page does not know its visitor, or the profile of the player
  // has not answered, the slip does not know whose bet it would place.
  const waiting = player.kind === 'unknown' || (player.kind === 'player' && player.id === undefined);

  return (
    <BetSlip
      picks={picks.map((pick) => ({
        key: pick.selectionId,
        event: pick.event,
        name: pick.name,
        price: oddsOf(pick),
        oldPrice: changed?.selectionId === pick.selectionId ? changed.sent : undefined,
      }))}
      onRemove={(key) => {
        remove(key);
        if (changed?.selectionId === key || unknown === key) {
          setChanged(undefined);
          setUnknown(undefined);
          setNotice(undefined);
        }
      }}
      currency={currency}
      stake={stake}
      onStake={(value) => {
        setStake(value);
        setStakeError(undefined);
        setAccepted(undefined);
      }}
      stakeError={stakeError}
      quick={['5', '10', '50']}
      acceptHigher={acceptHigher}
      onAcceptHigher={setAcceptHigher}
      total={money(total)}
      payout={money(payout)}
      busy={busy || waiting}
      hint={waiting ? ru.slip.waitingAccount : undefined}
      onPlace={onPlace}
      notice={notice}
      changed={changed === undefined ? undefined : { key: changed.selectionId, price: changed.price }}
      onPlaceChanged={onPlaceChanged}
      repeat={unknown !== undefined && picks.some((p) => p.selectionId === unknown) ? { key: unknown } : undefined}
      onRepeat={onRepeat}
      accepted={picks.length === 0 ? accepted : undefined}
      myBetsHref="/bets"
      Link={Link}
    />
  );
}
