import { BoButton, BoField, BoSelect, Notice } from '@pocketbook/ui/components';
import { useState, type FormEvent } from 'react';
import { useNavigate, useSearchParams } from 'react-router';
import { BetsTable, readBetRows } from '../bets-table.tsx';
import { isUuid } from '../format.ts';
import { ru } from '../i18n/ru.ts';
import { periods, sinceOf } from '../period.ts';
import { usePages } from '../read.ts';
import { useLinked, useScoped } from '../scope.ts';
import styles from '../backoffice.module.css';

// The brand's bets, filtered by status and by when they were accepted. The
// filters live in the address and apply at once (the design system,
// BoControls).

export const meta = () => [{ title: ru.title(ru.bets.title) }];

const statuses = ['all', 'accepted', 'settled', 'voided'];

export default function Bets() {
  const scoped = useScoped();
  const [search, setSearch] = useSearchParams();
  const status = statuses.includes(search.get('status') ?? '') ? (search.get('status') as string) : 'all';
  const period = periods.includes(search.get('period') ?? '') ? (search.get('period') as string) : 'week';
  // The moment a period counts back from: when the screen opened, then
  // when a period was chosen. A start taken at each render would change the
  // list's key, and the list would be read again and again.
  const [anchor, setAnchor] = useState(() => new Date());
  const query = new URLSearchParams({ page_size: '50' });
  if (status !== 'all') {
    query.set('status', status);
  }
  const since = sinceOf(period, anchor);
  if (since !== undefined) {
    query.set('from', since);
  }
  const path = scoped(`/bets?${query}`);
  const pages = usePages(path, (token, signal) => readBetRows(token === '' ? path : `${path}&page_token=${encodeURIComponent(token)}`, signal));

  const choose = (name: string, value: string) => {
    if (name === 'period') {
      setAnchor(new Date());
    }
    setSearch((was) => {
      const next = new URLSearchParams(was);
      next.set(name, value);
      return next;
    });
  };

  return (
    <>
      <header className={styles.head}>
        <h1 className={styles.title}>{ru.bets.title}</h1>
        <FindBet />
        <BoSelect label={ru.bets.status} value={status} options={statuses.map((value) => ({ value, label: ru.bets.statuses[value] }))} onChange={(value) => choose('status', value)} />
        <BoSelect label={ru.bets.period} value={period} options={periods.map((value) => ({ value, label: ru.bets.periods[value] }))} onChange={(value) => choose('period', value)} />
      </header>
      {pages.failed && (
        <Notice kind="warning" palette="bo">
          {ru.common.loadFailed}
        </Notice>
      )}
      {pages.items === null && !pages.failed && <p className={styles.muted}>{ru.loading}</p>}
      {pages.items !== null && pages.items.length === 0 && <p className={styles.muted}>{ru.bets.empty}</p>}
      {pages.items !== null && pages.items.length > 0 && <BetsTable rows={pages.items} caption={ru.bets.caption} />}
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

// FindBet opens a bet's card by its id, which support gets from a player or
// a log.
function FindBet() {
  const navigate = useNavigate();
  const linked = useLinked();
  const [id, setId] = useState('');
  const [wrong, setWrong] = useState(false);
  const submit = (event: FormEvent) => {
    event.preventDefault();
    const trimmed = id.trim();
    setWrong(!isUuid(trimmed));
    if (isUuid(trimmed)) {
      void navigate(linked(`/bets/${trimmed.toLowerCase()}`));
    }
  };
  return (
    <form role="search" onSubmit={submit} className={styles.form}>
      <BoField type="search" label={ru.bets.find} value={id} onChange={setId} />
      {wrong && <p className={styles.muted}>{ru.bets.notUuid}</p>}
    </form>
  );
}
