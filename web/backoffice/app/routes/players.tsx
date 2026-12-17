import { BoButton, BoField, BoTable, Notice } from '@pocketbook/ui/components';
import { useState, type FormEvent } from 'react';
import { Link } from 'react-router';
import { formatTime, maskPlayer, moneyOf } from '../format.ts';
import { ru } from '../i18n/ru.ts';
import { readPage, usePages } from '../read.ts';
import { useLinked, useScoped } from '../scope.ts';
import { bff, useStaff } from '../session.tsx';
import styles from '../backoffice.module.css';

// The brand's players without personal data: a mask instead of a name, and
// no email. A player is found by email in the body of POST
// /admin/players/search, never in the address, which the proxy log would
// keep.

export const meta = () => [{ title: ru.title(ru.players.title) }];

type PlayerSummary = {
  player_id: string;
  masked_id?: string;
  status?: string;
  currency?: string;
  kyc_status?: string;
  limits?: { daily_stake?: string };
  created_at?: string;
};

export default function Players() {
  const scoped = useScoped();
  const path = scoped('/admin/players?page_size=20');
  const pages = usePages(path, (token, signal) => readPage(path, token, (body: { players?: PlayerSummary[]; next_page_token?: string }) => body.players, signal));
  return (
    <>
      <header className={styles.head}>
        <h1 className={styles.title}>{ru.players.title}</h1>
        <Search />
      </header>
      {pages.failed && (
        <Notice kind="warning" palette="bo">
          {ru.common.loadFailed}
        </Notice>
      )}
      {pages.items === null && !pages.failed && <p className={styles.muted}>{ru.loading}</p>}
      {pages.items !== null && pages.items.length === 0 && <p className={styles.muted}>{ru.players.empty}</p>}
      {pages.items !== null && pages.items.length > 0 && <PlayersTable players={pages.items} caption={ru.players.caption} />}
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

type Found = { kind: 'found'; player: PlayerSummary } | { kind: 'missing' } | { kind: 'bad' } | { kind: 'failed' };

function Search() {
  const scoped = useScoped();
  const [email, setEmail] = useState('');
  const [found, setFound] = useState<Found | null>(null);
  const [busy, setBusy] = useState(false);
  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setBusy(true);
    const answer = await bff.request<{ player_id: string; player?: PlayerSummary }>(scoped('/admin/players/search'), { method: 'POST', body: { email: email.trim() } });
    setBusy(false);
    if (answer.status === 200 && answer.body !== null) {
      setFound({ kind: 'found', player: answer.body.player ?? { player_id: answer.body.player_id } });
    } else {
      setFound({ kind: answer.status === 404 ? 'missing' : answer.status === 400 ? 'bad' : 'failed' });
    }
  };
  return (
    <div className={styles.card}>
      <form role="search" aria-label={ru.players.search} onSubmit={(event) => void submit(event)} className={styles.form}>
        <BoField type="email" label={ru.players.email} value={email} onChange={setEmail} />
        <BoButton primary type="submit" disabled={busy || email.trim() === ''}>
          {ru.players.find}
        </BoButton>
      </form>
      {found?.kind === 'found' && <PlayersTable players={[found.player]} caption={ru.players.found} />}
      {found?.kind === 'missing' && <p>{ru.players.notFound}</p>}
      {found?.kind === 'bad' && <p>{ru.players.badEmail}</p>}
      {found?.kind === 'failed' && <p>{ru.common.loadFailed}</p>}
    </div>
  );
}

// PlayersTable lists players by their masks. Root, who works across
// brands, sees the brand too.
function PlayersTable({ players, caption }: { players: PlayerSummary[]; caption: string }) {
  const { brand, role } = useStaff();
  const linked = useLinked();
  const money = moneyOf(brand);
  const columns = ru.players.columns;
  const brandColumn = role === 'root' ? [{ key: 'brand', label: columns.brand }] : [];
  return (
    <BoTable
      caption={caption}
      rowHeader="player"
      columns={[
        { key: 'player', label: columns.player },
        ...brandColumn,
        { key: 'status', label: columns.status },
        { key: 'currency', label: columns.currency },
        { key: 'kyc', label: columns.kyc },
        { key: 'limit', label: columns.limit, numeric: true },
        { key: 'since', label: columns.since },
      ]}
      rows={players.map((player) => ({
        key: player.player_id,
        cells: {
          player: (
            <Link to={linked(`/entries?player=${player.player_id}`)} className={styles.cellLink}>
              {player.masked_id ?? maskPlayer(player.player_id)}
            </Link>
          ),
          brand: brand.name ?? brand.brand_id,
          status: ru.players.statuses[player.status ?? ''] ?? '',
          currency: player.currency ?? '',
          kyc: ru.players.kyc[player.kyc_status ?? ''] ?? '',
          limit: player.limits?.daily_stake === undefined ? ru.common.notSet : money.amount(player.limits.daily_stake, player.currency ?? ''),
          since: formatTime(player.created_at),
        },
      }))}
    />
  );
}
