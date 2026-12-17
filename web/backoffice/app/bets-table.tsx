import { statusOf, type Bet } from '@pocketbook/ui/bets';
import { nameSelection, type SelectionNames } from '@pocketbook/ui/catalog';
import { BoTable, StatusBadge } from '@pocketbook/ui/components';
import { formatOdds } from '@pocketbook/ui/money';
import { Link } from 'react-router';
import { formatTime, maskPlayer, moneyOf, shortBet } from './format.ts';
import { ru } from './i18n/ru.ts';
import { get, readNames, type Page } from './read.ts';
import { useLinked } from './scope.ts';
import { useStaff } from './session.tsx';
import styles from './backoffice.module.css';

// A selection's name: its match and market, «gone» once the names have
// expired (LINE_NAMES_TTL), «unread» when BFF did not give them.
export type SelectionName = { match: string; selection: string } | 'gone' | 'unread';

export type BetRow = { bet: Bet; name: SelectionName };

export function nameOf(names: SelectionNames | null, bet: Bet): SelectionName {
  if (names === null) {
    return 'unread';
  }
  return nameSelection(names, bet.selections?.[0]?.selection_id ?? '') ?? 'gone';
}

// readBetRows reads a page of bets with their names: a row and its name come
// together, so no row shows a name still on its way.
export async function readBetRows(path: string, signal: AbortSignal): Promise<Page<BetRow> | null> {
  const answer = await get<{ bets?: Bet[]; next_page_token?: string }>(path, signal);
  if (answer.status !== 200 || answer.body === null) {
    return null;
  }
  const bets = answer.body.bets ?? [];
  const names = await readNames(
    bets.flatMap((bet) => (bet.selections ?? []).map((s) => s.selection_id)),
    signal,
  );
  return { items: bets.map((bet) => ({ bet, name: nameOf(names, bet) })), next: answer.body.next_page_token ?? '' };
}

export function SelectionCell({ name }: { name: SelectionName }) {
  if (typeof name === 'string') {
    return <>{name === 'gone' ? ru.common.noName : ru.common.nameUnread}</>;
  }
  return (
    <>
      {name.match}
      <span className={styles.second}>{name.selection}</span>
    </>
  );
}

// BetsTable lists the brand's bets; a bet's id opens its card, a player's
// mask its entries. Root, who works across brands, sees the brand too.
export function BetsTable({ rows, caption }: { rows: BetRow[]; caption: string }) {
  const { brand, role } = useStaff();
  const linked = useLinked();
  const money = moneyOf(brand);
  const columns = ru.bets.columns;
  const brandColumn = role === 'root' ? [{ key: 'brand', label: columns.brand }] : [];
  return (
    <BoTable
      caption={caption}
      rowHeader="bet"
      columns={[
        { key: 'bet', label: columns.bet },
        ...brandColumn,
        { key: 'at', label: columns.at },
        { key: 'player', label: columns.player },
        { key: 'what', label: columns.what },
        { key: 'odds', label: columns.odds, numeric: true },
        { key: 'stake', label: columns.stake, numeric: true },
        { key: 'status', label: columns.status },
      ]}
      rows={rows.map(({ bet, name }) => {
        const status = statusOf(bet);
        return {
          key: bet.bet_id,
          cells: {
            bet: (
              <Link to={linked(`/bets/${bet.bet_id}`)} className={styles.cellLink}>
                {shortBet(bet.bet_id)}
              </Link>
            ),
            brand: brand.name ?? brand.brand_id,
            at: formatTime(bet.accepted_at),
            player:
              bet.player_id === undefined ? (
                ''
              ) : (
                <Link to={linked(`/entries?player=${bet.player_id}`)} className={styles.cellLink}>
                  {maskPlayer(bet.player_id)}
                </Link>
              ),
            what: <SelectionCell name={name} />,
            odds: formatOdds(bet.selections?.[0]?.odds ?? ''),
            stake: money.amount(bet.stake, bet.currency),
            status: (
              <span data-status={status}>
                <StatusBadge status={status} palette="bo" />
              </span>
            ),
          },
        };
      })}
    />
  );
}
