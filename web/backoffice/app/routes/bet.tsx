import { payoutOf, statusOf, type Bet } from '@pocketbook/ui/bets';
import { BoLatchTimeline, BoTable, Notice, StatusBadge } from '@pocketbook/ui/components';
import { compare, formatOdds } from '@pocketbook/ui/money';
import { useState } from 'react';
import { Link, useParams } from 'react-router';
import type { Route } from './+types/bet';
import { BetActions, type ActionResult } from '../actions.tsx';
import { nameOf, SelectionCell, type SelectionName } from '../bets-table.tsx';
import { formatTime, maskPlayer, moneyOf, shortBet } from '../format.ts';
import { ru } from '../i18n/ru.ts';
import { betTotal, entriesTotal, entryRows, latchesOf, oldestFirst, operationName, type Operation } from '../ledger.ts';
import { get, readAll, readNames, useLoad } from '../read.ts';
import { useLinked, useScoped } from '../scope.ts';
import { may, useStaff } from '../session.tsx';
import styles from '../backoffice.module.css';

// The bet card: the bet, its latches and its entries on the player's
// accounts, whose sum is the bet's total; finance and admin settle or void
// it from here.

export const meta = ({ params }: Route.MetaArgs) => [{ title: ru.title(ru.bet.title(shortBet(params.id))) }];

type Card = { bet: Bet; operations: Operation[]; name: SelectionName };

// readCard reads the bet, then all its entries, then its name. A bet that
// is not there is its status; entries that did not come fail the card.
async function readCard(id: string, scoped: (path: string) => string, signal: AbortSignal): Promise<Card | number> {
  const answer = await get<{ bet?: Bet }>(scoped(`/bets/${id}`), signal);
  const bet = answer.body?.bet;
  if (answer.status !== 200 || bet === undefined) {
    return answer.status;
  }
  const operations = await readAll(scoped(`/entries?bet_id=${id}&page_size=100`), (body: { operations?: Operation[]; next_page_token?: string }) => body.operations, signal);
  if (operations === null) {
    return 0;
  }
  const names = await readNames((bet.selections ?? []).map((s) => s.selection_id), signal);
  return { bet, operations: oldestFirst(operations), name: nameOf(names, bet) };
}

// loadCard reads the card, and once more when its entries do not add up to
// the bet's total: a settlement may land between the read of the bet and
// that of its entries. A mismatch that stays is shown.
async function loadCard(id: string, scoped: (path: string) => string, signal: AbortSignal): Promise<Card | number> {
  const card = await readCard(id, scoped, signal);
  if (typeof card === 'number' || compare(entriesTotal(card.operations), betTotal(card.bet)) === 0) {
    return card;
  }
  return readCard(id, scoped, signal);
}

export default function BetCard() {
  const { id = '' } = useParams();
  const { brand, role } = useStaff();
  const scoped = useScoped();
  const linked = useLinked();
  const money = moneyOf(brand);
  const card = useLoad(scoped(`/bets/${id}`), (signal) => loadCard(id, scoped, signal));
  const [result, setResult] = useState<ActionResult | null>(null);

  if (card.data === undefined) {
    return <p className={styles.muted}>{ru.loading}</p>;
  }
  if (typeof card.data === 'number') {
    const missing = card.data === 404 || card.data === 400;
    return (
      <>
        <h1 className={styles.title}>{ru.bet.title(shortBet(id))}</h1>
        <Notice kind="warning" palette="bo">
          {missing ? ru.bet.notFound : ru.common.loadFailed}
        </Notice>
      </>
    );
  }

  const { bet, operations, name } = card.data;
  const amount = (value: string) => money.amount(value, bet.currency);
  const selection = bet.selections?.[0];
  const status = statusOf(bet);
  const payout = payoutOf(bet);
  const total = betTotal(bet);

  return (
    <>
      <header className={styles.head}>
        <h1 className={styles.title}>{ru.bet.title(shortBet(bet.bet_id))}</h1>
        <span data-status={status}>
          <StatusBadge status={status} palette="bo" />
        </span>
      </header>
      {result !== null && (
        <Notice kind={result.kind} palette="bo">
          {result.text}
        </Notice>
      )}
      <div className={styles.columns}>
        <section className={styles.card} aria-labelledby="bet-summary">
          <h2 id="bet-summary">{ru.bet.summary}</h2>
          <dl className={styles.details}>
            <dt>{ru.bet.player}</dt>
            <dd>
              {bet.player_id !== undefined && (
                <Link to={linked(`/entries?player=${bet.player_id}`)} className={styles.cellLink}>
                  {maskPlayer(bet.player_id)}
                </Link>
              )}
            </dd>
            <dt>{ru.bet.selection}</dt>
            <dd>
              <SelectionCell name={name} />
            </dd>
            <dt>{ru.bet.odds}</dt>
            <dd>{formatOdds(selection?.odds ?? '')}</dd>
            <dt>{ru.bet.stake}</dt>
            <dd>{amount(bet.stake)}</dd>
            <dt>{ru.bet.payout}</dt>
            <dd data-bet-payout={payout}>{payout === undefined ? ru.bet.awaiting : amount(payout)}</dd>
            <dt>{ru.bet.total}</dt>
            <dd data-bet-total={total}>{money.entry(total, bet.currency)}</dd>
          </dl>
          {bet.voided_at === undefined && (
            <BetActions
              bet={bet}
              canSettle={may.settle(role) && bet.manual_settlement_at === undefined}
              canVoid={may.void(role)}
              money={amount}
              onDone={(done) => {
                setResult(done);
                card.reload();
              }}
            />
          )}
        </section>
        <section className={styles.card} aria-labelledby="bet-latches">
          <h2 id="bet-latches">{ru.bet.latches}</h2>
          <BoLatchTimeline latches={latchesOf(bet, operations, amount)} />
        </section>
      </div>
      <section className={styles.card} aria-labelledby="bet-entries">
        <h2 id="bet-entries">{ru.bet.entries}</h2>
        <Entries operations={operations} currency={bet.currency} total={total} format={(value) => money.entry(value, bet.currency)} />
      </section>
    </>
  );
}

function Entries({ operations, currency, total, format }: { operations: Operation[]; currency: string; total: string; format: (amount: string) => string }) {
  const sum = entriesTotal(operations);
  const columns = ru.entries.columns;
  return (
    <>
      <BoTable
        caption={ru.bet.entriesCaption}
        rowHeader="operation"
        columns={[
          { key: 'at', label: columns.at },
          { key: 'operation', label: columns.operation },
          { key: 'account', label: columns.account },
          { key: 'amount', label: ru.entries.amountIn(currency), numeric: true },
        ]}
        rows={entryRows(operations).map((row) => ({
          key: row.key,
          cells: {
            at: formatTime(row.operation.created_at),
            operation: operationName(row.operation),
            account: ru.accounts[row.account] ?? row.account,
            amount: <span data-amount={row.amount}>{format(row.amount)}</span>,
          },
        }))}
        foot={{ operation: ru.bet.entriesTotal, amount: <span data-entries-total={sum}>{format(sum)}</span> }}
      />
      {compare(sum, total) !== 0 && (
        <Notice kind="warning" palette="bo">
          {ru.bet.mismatch}
        </Notice>
      )}
      <p className={styles.muted}>{ru.bet.entriesNote}</p>
    </>
  );
}
