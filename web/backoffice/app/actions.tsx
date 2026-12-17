// The actions on a bet that move money: a settlement by hand and a void.
// Each asks first in a dialog that names the bet and its stake (the design
// system, BoControls), and its answer says what became of the money.

import type { Bet } from '@pocketbook/ui/bets';
import { BoButton, BoCheck } from '@pocketbook/ui/components';
import { mulTrunc } from '@pocketbook/ui/money';
import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { shortBet } from './format.ts';
import { ru } from './i18n/ru.ts';
import { useScoped } from './scope.ts';
import { bff } from './session.tsx';
import styles from './backoffice.module.css';

export type ActionResult = { kind: 'info' | 'warning'; text: string };

type Outcome = 'win' | 'lose' | 'void';

const outcomes: Outcome[] = ['win', 'lose', 'void'];

function payoutBy(bet: Bet, outcome: Outcome): string {
  switch (outcome) {
    case 'win':
      return mulTrunc(bet.stake, bet.selections?.[0]?.odds ?? '0');
    case 'lose':
      return '0';
    case 'void':
      return bet.stake;
  }
}

// refusalOf names a refusal that tells the action did not happen: BFF
// refused it before the wallet, or the wallet's 409 is final and a repeat
// gets the same (MEC-BFF-REST). Anything else — no answer, 5xx — may have
// moved money.
function refusalOf(status: number, code: string | undefined): string | undefined {
  switch (status) {
    case 400:
    case 413:
      return 'BAD_REQUEST';
    case 403:
      return 'FORBIDDEN';
    case 404:
      return 'NOT_FOUND';
    case 409:
      return code;
    case 429:
      return 'RATE_LIMITED';
    default:
      return undefined;
  }
}

export function resultOf(status: number, code: string | undefined, done: string): ActionResult {
  if (status === 200) {
    return { kind: 'info', text: done };
  }
  return { kind: 'warning', text: ru.actions.refused[refusalOf(status, code) ?? ''] ?? ru.actions.unknown };
}

export function BetActions({
  bet,
  canSettle,
  canVoid,
  money,
  onDone,
}: {
  bet: Bet;
  canSettle: boolean;
  canVoid: boolean;
  money: (amount: string) => string;
  onDone: (result: ActionResult) => void;
}) {
  const scoped = useScoped();
  const [asking, setAsking] = useState<'settle' | 'void' | null>(null);
  const [outcome, setOutcome] = useState<Outcome>('win');
  const [busy, setBusy] = useState(false);
  if (!canSettle && !canVoid) {
    return null;
  }

  const act = async (path: string, body: unknown, done: string) => {
    setBusy(true);
    const answer = await bff.request<{ code?: string }>(scoped(path), { method: 'POST', body });
    setBusy(false);
    setAsking(null);
    onDone(resultOf(answer.status, answer.body?.code, done));
  };
  const name = shortBet(bet.bet_id);
  const stake = money(bet.stake);

  return (
    <>
      <div className={styles.actions}>
        {canSettle && (
          <BoButton primary onClick={() => setAsking('settle')}>
            {ru.actions.settle}
          </BoButton>
        )}
        {canVoid && <BoButton onClick={() => setAsking('void')}>{ru.actions.void}</BoButton>}
      </div>
      <p className={styles.muted}>{ru.actions.consequence}</p>

      <ConfirmDialog
        open={asking === 'settle'}
        title={ru.actions.settleTitle(name)}
        confirm={ru.actions.confirmSettle}
        busy={busy}
        onCancel={() => setAsking(null)}
        onConfirm={() => void act(`/admin/bets/${bet.bet_id}/settle`, { outcome }, ru.actions.settled(ru.actions.choices[outcome].toLowerCase()))}
      >
        <p>{ru.actions.settleText(stake)}</p>
        <fieldset className={styles.choices}>
          <legend>{ru.actions.outcome}</legend>
          {outcomes.map((choice) => (
            <BoCheck key={choice} type="radio" name="outcome" label={ru.actions.choices[choice]} checked={outcome === choice} onChange={() => setOutcome(choice)} />
          ))}
        </fieldset>
        <p data-payout={payoutBy(bet, outcome)}>{ru.actions.payoutWill(money(payoutBy(bet, outcome)))}</p>
      </ConfirmDialog>

      <ConfirmDialog
        open={asking === 'void'}
        title={ru.actions.voidTitle(name)}
        confirm={ru.actions.confirmVoid}
        busy={busy}
        onCancel={() => setAsking(null)}
        onConfirm={() => void act(`/admin/bets/${bet.bet_id}/void`, undefined, ru.actions.voided)}
      >
        <p>{ru.actions.voidText(stake)}</p>
      </ConfirmDialog>
    </>
  );
}

// ConfirmDialog is a modal <dialog>: the browser keeps the focus inside it
// and closes it on Escape, which counts as a cancel.
function ConfirmDialog({
  open,
  title,
  confirm,
  busy,
  onCancel,
  onConfirm,
  children,
}: {
  open: boolean;
  title: string;
  confirm: string;
  busy: boolean;
  onCancel: () => void;
  onConfirm: () => void;
  children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  useEffect(() => {
    const dialog = ref.current;
    if (open && dialog !== null && !dialog.open) {
      dialog.showModal();
    }
    if (!open && dialog?.open === true) {
      dialog.close();
    }
  }, [open]);
  return (
    <dialog ref={ref} className={styles.dialog} aria-labelledby={titleId} onClose={onCancel}>
      <form
        onSubmit={(event) => {
          event.preventDefault();
          onConfirm();
        }}
      >
        <h2 id={titleId}>{title}</h2>
        {children}
        <div className={styles.actions}>
          <BoButton primary type="submit" disabled={busy}>
            {confirm}
          </BoButton>
          <BoButton onClick={onCancel}>{ru.actions.cancel}</BoButton>
        </div>
      </form>
    </dialog>
  );
}
