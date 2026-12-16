import { Button } from '../Button/Button.tsx';
import { Field } from '../Field/Field.tsx';
import { Notice } from '../Notice/Notice.tsx';
import { PlainLink, type LinkComponent } from '../link.tsx';
import { formatOdds } from '../../money.ts';
import { ru } from '../../i18n/ru.ts';
import styles from './BetSlip.module.css';

// BetSlip shows the selections of the player, the stake and the button that
// places them, each as a single bet of the same stake. It only shows: the
// page places the bets and hands it the state of the answer. A bet is
// either accepted or not — there is no state «in progress» — and the
// balance changes only after the answer of the server. A refusal says what
// became of the money; changed odds show the old ones struck out over the
// new and wait for the player to accept them.
export type SlipPick = {
  key: string;
  event: string;
  name: string;
  price?: string;
  // The odds the player saw before the server answered ODDS_CHANGED.
  oldPrice?: string;
};

export type BetSlipProps = {
  picks: SlipPick[];
  onRemove: (key: string) => void;
  currency: string;
  stake: string;
  onStake: (value: string) => void;
  stakeError?: string;
  quick: string[];
  acceptHigher: boolean;
  onAcceptHigher: (value: boolean) => void;
  total: string;
  payout: string;
  busy: boolean;
  onPlace: () => void;
  // A refusal of the server: what happened and what became of the money.
  notice?: string;
  // The new odds of a selection after ODDS_CHANGED.
  changed?: { key: string; price: string };
  onPlaceChanged: () => void;
  // A selection whose request got no answer that tells: the slip offers
  // to repeat it, which places no second bet.
  repeat?: { key: string };
  onRepeat?: () => void;
  // Why the button waits, for a screen reader and the eye.
  hint?: string;
  accepted?: { count: number; reserved: string; available: string };
  myBetsHref: string;
  Link?: LinkComponent;
};

export function BetSlip(props: BetSlipProps) {
  const { picks, accepted, Link = PlainLink } = props;
  return (
    <section className={styles.slip} aria-labelledby="bet-slip-title">
      <div className={styles.head}>
        <h2 id="bet-slip-title" className={styles.title}>
          {ru.slip.title}
        </h2>
        <span className={styles.count}>{picks.length}</span>
        <span className={styles.kind}>{ru.slip.singles}</span>
      </div>
      {accepted !== undefined ? (
        <div role="status" className={styles.accepted}>
          <span className={styles.acceptedTitle}>
            <svg aria-hidden="true" width="18" height="18" viewBox="0 0 24 24">
              <path d="M5 12l5 5L20 7" />
            </svg>
            {accepted.count === 1 ? ru.slip.acceptedOne : ru.slip.acceptedMany}
          </span>
          <div className={styles.line}>
            <span>{ru.slip.reserved}</span>
            <span className={styles.amount}>{accepted.reserved}</span>
          </div>
          <div className={styles.line}>
            <span>{ru.slip.available}</span>
            <span className={styles.amount} data-balance="">
              {accepted.available}
            </span>
          </div>
          <Link href={props.myBetsHref} className={styles.link}>
            {ru.slip.myBets}
          </Link>
        </div>
      ) : picks.length === 0 ? (
        <p className={styles.empty}>{ru.slip.empty}</p>
      ) : (
        <Filled {...props} />
      )}
    </section>
  );
}

function Filled({ picks, onRemove, currency, stake, onStake, stakeError, quick, acceptHigher, onAcceptHigher, total, payout, busy, onPlace, notice, changed, onPlaceChanged, repeat, onRepeat, hint }: BetSlipProps) {
  return (
    <>
      {notice !== undefined && <Notice kind="warning">{notice}</Notice>}
      <ul className={styles.picks}>
        {picks.map((pick) => (
          <li key={pick.key} className={styles.pick}>
            <span className={styles.what}>
              <span className={styles.event}>{pick.event}</span>
              <span className={styles.name}>{pick.name}</span>
            </span>
            <span className={styles.odds}>
              {pick.oldPrice !== undefined && <s className={styles.old}>{formatOdds(pick.oldPrice)}</s>}
              <span>{pick.price === undefined ? '' : formatOdds(pick.price)}</span>
            </span>
            <button type="button" className={styles.remove} aria-label={`${ru.slip.remove}: ${pick.name}`} onClick={() => onRemove(pick.key)}>
              <svg aria-hidden="true" width="16" height="16" viewBox="0 0 24 24">
                <path d="M6 6l12 12M18 6L6 18" />
              </svg>
            </button>
          </li>
        ))}
      </ul>
      <Field
        kind="amount"
        label={picks.length === 1 ? ru.slip.stakeOne(currency) : ru.slip.stakeEach(currency)}
        value={stake}
        onChange={onStake}
        error={stakeError}
      />
      <div role="group" aria-label={ru.slip.quick} className={styles.quick}>
        {quick.map((value) => (
          <button key={value} type="button" className={styles.quickButton} onClick={() => onStake(value)}>
            {value}
          </button>
        ))}
      </div>
      <label className={styles.check}>
        <input type="checkbox" checked={acceptHigher} onChange={(event) => onAcceptHigher(event.target.checked)} />
        {ru.slip.acceptHigher}
      </label>
      <div className={styles.totals}>
        <div className={styles.line}>
          <span>{ru.slip.total}</span>
          <span className={styles.amount}>{total}</span>
        </div>
        <div className={styles.line}>
          <span>{ru.slip.payout}</span>
          <span className={styles.amount}>{payout}</span>
        </div>
      </div>
      {hint !== undefined && (
        <p role="status" className={styles.hint}>
          {hint}
        </p>
      )}
      {repeat !== undefined ? (
        <Button variant="cta" disabled={busy} onClick={onRepeat}>
          {ru.slip.repeat}
        </Button>
      ) : changed !== undefined ? (
        <div className={styles.actions}>
          <Button variant="cta" disabled={busy} onClick={onPlaceChanged}>
            {ru.slip.placeAt(formatOdds(changed.price))}
          </Button>
          <Button variant="secondary" disabled={busy} onClick={() => onRemove(changed.key)}>
            {ru.slip.removeChanged}
          </Button>
        </div>
      ) : (
        <Button variant="cta" disabled={busy} onClick={onPlace}>
          {picks.length === 1 ? ru.slip.placeOne : ru.slip.placeMany(picks.length)}
        </Button>
      )}
    </>
  );
}
