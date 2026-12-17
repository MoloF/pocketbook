import { BoButton, BoField, BoTable, Notice } from '@pocketbook/ui/components';
import { useState, type FormEvent } from 'react';
import { Link, useSearchParams } from 'react-router';
import { formatTime, isUuid, maskPlayer, moneyOf, shortBet } from '../format.ts';
import { ru } from '../i18n/ru.ts';
import { entryRows, operationName, type Operation } from '../ledger.ts';
import { readPage, usePages } from '../read.ts';
import { useLinked, useScoped } from '../scope.ts';
import { useStaff } from '../session.tsx';
import styles from '../backoffice.module.css';

// A player's entries: the ledger operations on the player's accounts,
// newest first, a page at a time. The player comes by its id from the
// players screen or a bet card.

export const meta = () => [{ title: ru.title(ru.entries.title) }];

export default function Entries() {
  const [search] = useSearchParams();
  const player = search.get('player') ?? '';
  return (
    <>
      <header className={styles.head}>
        <h1 className={styles.title}>{isUuid(player) ? ru.entries.titleOf(maskPlayer(player)) : ru.entries.title}</h1>
        <ChoosePlayer />
      </header>
      {isUuid(player) ? <PlayerEntries playerId={player} /> : <p className={styles.muted}>{ru.entries.hint}</p>}
    </>
  );
}

function ChoosePlayer() {
  const [, setSearch] = useSearchParams();
  const [id, setId] = useState('');
  const [wrong, setWrong] = useState(false);
  const submit = (event: FormEvent) => {
    event.preventDefault();
    const trimmed = id.trim().toLowerCase();
    setWrong(!isUuid(trimmed));
    if (isUuid(trimmed)) {
      setSearch((was) => {
        const next = new URLSearchParams(was);
        next.set('player', trimmed);
        return next;
      });
      setId('');
    }
  };
  return (
    <form onSubmit={submit} className={styles.form}>
      <BoField label={ru.entries.player} value={id} onChange={setId} />
      <BoButton type="submit">{ru.entries.show}</BoButton>
      {wrong && <p className={styles.muted}>{ru.entries.notUuid}</p>}
    </form>
  );
}

function PlayerEntries({ playerId }: { playerId: string }) {
  const { brand } = useStaff();
  const scoped = useScoped();
  const linked = useLinked();
  const money = moneyOf(brand);
  const path = scoped(`/entries?player_id=${playerId}&page_size=50`);
  const pages = usePages(path, (token, signal) => readPage(path, token, (body: { operations?: Operation[]; next_page_token?: string }) => body.operations, signal));
  const columns = ru.entries.columns;
  if (pages.items === null) {
    return pages.failed ? (
      <Notice kind="warning" palette="bo">
        {ru.common.loadFailed}
      </Notice>
    ) : (
      <p className={styles.muted}>{ru.loading}</p>
    );
  }
  if (pages.items.length === 0) {
    return <p className={styles.muted}>{ru.entries.empty}</p>;
  }
  return (
    <>
      <BoTable
        caption={ru.entries.caption}
        rowHeader="operation"
        columns={[
          { key: 'at', label: columns.at },
          { key: 'operation', label: columns.operation },
          { key: 'bet', label: columns.bet },
          { key: 'account', label: columns.account },
          { key: 'amount', label: columns.amount, numeric: true },
          { key: 'currency', label: columns.currency },
        ]}
        rows={entryRows(pages.items).map((row) => ({
          key: row.key,
          cells: {
            at: formatTime(row.operation.created_at),
            operation: operationName(row.operation),
            bet:
              row.operation.bet_id === undefined ? (
                ''
              ) : (
                <Link to={linked(`/bets/${row.operation.bet_id}`)} className={styles.cellLink}>
                  {shortBet(row.operation.bet_id)}
                </Link>
              ),
            account: ru.accounts[row.account] ?? row.account,
            amount: <span data-amount={row.amount}>{money.entry(row.amount, row.operation.currency ?? '')}</span>,
            currency: row.operation.currency ?? '',
          },
        }))}
      />
      {pages.failed && (
        <Notice kind="warning" palette="bo">
          {ru.common.loadFailed}
        </Notice>
      )}
      {pages.more !== null && (
        <div className={styles.actions}>
          <BoButton onClick={pages.more} disabled={pages.loading}>
            {ru.common.more}
          </BoButton>
        </div>
      )}
    </>
  );
}
