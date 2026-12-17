import { payoutOf, statusOf, type Bet } from '@pocketbook/ui/bets';
import { digitsOf, localeOf, type Brand } from '@pocketbook/ui/brand';
import { nameSelection, type SelectionNames } from '@pocketbook/ui/catalog';
import { ChipGroup, StatusBadge } from '@pocketbook/ui/components';
import { formatAmount, formatOdds } from '@pocketbook/ui/money';
import { useCallback, useEffect, useState } from 'react';
import { Link, useRouteLoaderData } from 'react-router';
import type { Route } from './+types/bets';
import { ru } from '../i18n/ru.ts';
import { pageMeta } from '../meta.ts';
import { balanceOf, bff, usePersonalEvents, usePlayer, useResync } from '../player.tsx';
import styles from '../page.module.css';

// My bets (MEC-WEB-UI, «Экраны и данные», «Мои ставки»): the page is the same for everyone
// on the server, and the browser reads the bets of the player after
// hydration — GET /api/bets with a filter of status, the names of their
// selections from GET /api/catalog/selections, the entries of a bet from
// GET /api/entries. A personal event of realtime-service is a reason to read
// them again. The status comes from the latches of a bet.

export const meta: Route.MetaFunction = ({ matches }) => pageMeta(matches, { title: ru.titles.bets, path: '/bets', index: false });

type Filter = '' | 'accepted' | 'settled' | 'voided';

const acceptedAt = new Intl.DateTimeFormat('ru-RU', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });

export default function Bets() {
  const player = usePlayer();
  const brand = useRouteLoaderData('root')?.brand as Brand;
  const [filter, setFilter] = useState<Filter>('');
  const [bets, setBets] = useState<Bet[] | null>(null);
  const [names, setNames] = useState<SelectionNames>({});
  const [failed, setFailed] = useState(false);

  const load = useCallback(async () => {
    const answer = await bff.request<{ bets?: Bet[] }>(`/bets?page_size=50${filter === '' ? '' : `&status=${filter}`}`);
    if (answer.status !== 200) {
      setFailed(answer.status !== 401);
      return;
    }
    const list = answer.body?.bets ?? [];
    setFailed(false);
    setBets(list);
    const ids = [...new Set(list.flatMap((bet) => (bet.selections ?? []).map((s) => s.selection_id)))].slice(0, 100);
    if (ids.length > 0) {
      const named = await bff.request<SelectionNames>(`/catalog/selections?ids=${ids.join(',')}`);
      if (named.status === 200 && named.body !== null) {
        setNames(named.body);
      }
    }
  }, [filter]);

  useEffect(() => {
    if (player.kind === 'player') {
      void load();
    }
  }, [player.kind, load]);
  usePersonalEvents((event) => {
    if (event.kind === 'bet') {
      void load();
    }
  });
  // The events of a lost connection, or a bet whose answer did not come.
  useResync(() => {
    if (player.kind === 'player') {
      void load();
    }
  });

  if (player.kind === 'guest') {
    return (
      <>
        <h1 className={styles.title}>{ru.titles.bets}</h1>
        <p className={styles.muted}>
          <Link to="/signin" className={styles.link}>
            {ru.bets.signIn}
          </Link>
        </p>
      </>
    );
  }

  const money = (amount: string, currency: string) => formatAmount(amount, currency, digitsOf(brand, currency), localeOf(brand));
  const balance = balanceOf(player, player.currency);
  const open = (bets ?? []).filter((bet) => statusOf(bet) === 'accepted').length;
  const nameOf = (selectionId: string) => {
    const named = nameSelection(names, selectionId);
    return named === undefined ? { event: ru.bets.noName, name: '' } : { event: named.match, name: named.selection };
  };

  return (
    <>
      <h1 className={styles.title}>{ru.titles.bets}</h1>
      <div className={styles.tiles}>
        <div className={styles.tile}>
          <span>{ru.bets.available}</span>
          <span className={styles.amount} data-balance="available">
            {player.kind === 'player' ? money(balance.available ?? '0', balance.currency) : ''}
          </span>
          <span>{ru.bets.account(balance.currency)}</span>
        </div>
        <div className={styles.tile}>
          <span>{ru.bets.held}</span>
          <span className={styles.amount}>{player.kind === 'player' ? money(balance.held ?? '0', balance.currency) : ''}</span>
        </div>
      </div>
      <ChipGroup<Filter>
        label={ru.bets.filter}
        options={[
          { value: '', label: ru.bets.all },
          { value: 'accepted', label: filter === '' && open > 0 ? `${ru.bets.accepted} · ${open}` : ru.bets.accepted },
          { value: 'settled', label: ru.bets.settled },
          { value: 'voided', label: ru.bets.voided },
        ]}
        selected={filter}
        onSelect={setFilter}
      />
      {failed && <p className={styles.muted}>{ru.bets.loadFailed}</p>}
      {bets !== null && bets.length === 0 && <p className={styles.muted}>{ru.bets.empty}</p>}
      {bets !== null && bets.length > 0 && (
        <div className={styles.table}>
          <table>
            <thead>
              <tr>
                <th scope="col">{ru.bets.columns.at}</th>
                <th scope="col">{ru.bets.columns.what}</th>
                <th scope="col" className={styles.number}>
                  {ru.bets.columns.odds}
                </th>
                <th scope="col" className={styles.number}>
                  {ru.bets.columns.stake}
                </th>
                <th scope="col">{ru.bets.columns.status}</th>
                <th scope="col" className={styles.number}>
                  {ru.bets.columns.payout}
                </th>
              </tr>
            </thead>
            <tbody>
              {bets.map((bet) => {
                const selection = bet.selections?.[0];
                const named = nameOf(selection?.selection_id ?? '');
                const status = statusOf(bet);
                return (
                  <tr key={bet.bet_id} data-bet={bet.bet_id}>
                    <td>{bet.accepted_at === undefined ? '' : acceptedAt.format(new Date(bet.accepted_at))}</td>
                    <th scope="row">
                      <div>{named.event}</div>
                      <div className={styles.second}>{named.name}</div>
                      <Entries betId={bet.bet_id} currency={bet.currency} money={money} />
                    </th>
                    <td className={styles.number}>{selection === undefined ? '' : formatOdds(selection.odds)}</td>
                    <td className={styles.number}>{money(bet.stake, bet.currency)}</td>
                    <td data-status={status}>
                      <StatusBadge status={status} />
                    </td>
                    <td className={styles.number}>
                      {status === 'accepted' ? <span className={styles.second}>{ru.bets.awaiting}</span> : money(payoutOf(bet) ?? '0', bet.currency)}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

type Operation = { operation_id: string; kind?: string; entries?: { account?: string; amount?: string }[] };

// Entries shows the operations of the ledger of a bet when the player opens
// them: each moves money between the accounts of the player and sums to 0.
function Entries({ betId, currency, money }: { betId: string; currency: string; money: (amount: string, currency: string) => string }) {
  const [operations, setOperations] = useState<Operation[] | null>(null);
  return (
    <details
      onToggle={(event) => {
        if (event.currentTarget.open && operations === null) {
          void bff.request<{ operations?: Operation[] }>(`/entries?bet_id=${betId}`).then((answer) => setOperations(answer.body?.operations ?? []));
        }
      }}
    >
      <summary className={styles.summary}>{ru.bets.entries}</summary>
      <ul className={styles.second}>
        {(operations ?? []).flatMap((operation) =>
          (operation.entries ?? []).map((entry, i) => (
            <li key={`${operation.operation_id}-${i}`} data-operation={operation.operation_id} data-amount={entry.amount}>
              {`${operation.kind ?? ''} · ${entry.account ?? ''} · ${money(entry.amount ?? '0', currency)}`}
            </li>
          )),
        )}
      </ul>
    </details>
  );
}
