import { isLive, type CatalogEvent } from '@pocketbook/ui/catalog';
import { Notice } from '@pocketbook/ui/components';
import { Link } from 'react-router';
import { BetsTable, readBetRows } from '../bets-table.tsx';
import { ru } from '../i18n/ru.ts';
import { get, useLoad } from '../read.ts';
import { useLinked, useScoped } from '../scope.ts';
import { useStaff } from '../session.tsx';
import styles from '../backoffice.module.css';

// The overview: the brand and the role, the catalog in numbers and the
// brand's latest 20 bets. Sums of money over a period are reports, outside
// the stage.

export const meta = () => [{ title: ru.title(ru.overview.title) }];

export default function Overview() {
  const { brand, role } = useStaff();
  const scoped = useScoped();
  const linked = useLinked();
  const latestPath = scoped('/bets?page_size=20');
  const catalog = useLoad('/catalog/events', (signal) => get<{ events?: CatalogEvent[] }>('/catalog/events', signal));
  const latest = useLoad(latestPath, (signal) => readBetRows(latestPath, signal));
  const events = catalog.data?.status === 200 ? (catalog.data.body?.events ?? []) : null;
  const rows = latest.data?.items;

  return (
    <>
      <h1 className={styles.title}>{ru.overview.title}</h1>
      <div className={styles.tiles}>
        <section className={styles.card} aria-labelledby="overview-brand">
          <h2 id="overview-brand">{ru.overview.brand}</h2>
          <p className={styles.tileValue}>{brand.name ?? brand.brand_id}</p>
          <p className={styles.muted}>{brand.domain}</p>
        </section>
        <section className={styles.card} aria-labelledby="overview-role">
          <h2 id="overview-role">{ru.overview.role}</h2>
          <p className={styles.tileValue}>{ru.roles[role]}</p>
        </section>
        <section className={styles.card} aria-labelledby="overview-catalog">
          <h2 id="overview-catalog">{ru.overview.catalog}</h2>
          {events === null ? (
            <p className={styles.muted}>{catalog.data === undefined ? ru.loading : ru.common.loadFailed}</p>
          ) : (
            <>
              <p className={styles.tileValue}>{ru.overview.events(events.length)}</p>
              <p className={styles.muted}>{ru.overview.live(events.filter(isLive).length)}</p>
            </>
          )}
        </section>
      </div>
      <section aria-labelledby="overview-latest">
        <header className={styles.head}>
          <h2 id="overview-latest" className={styles.subtitle}>
            {ru.overview.latest}
          </h2>
          <Link to={linked('/bets')} className={styles.cellLink}>
            {ru.overview.allBets}
          </Link>
        </header>
        {latest.data === null && (
          <Notice kind="warning" palette="bo">
            {ru.common.loadFailed}
          </Notice>
        )}
        {rows !== undefined && rows.length === 0 && <p className={styles.muted}>{ru.bets.empty}</p>}
        {rows !== undefined && rows.length > 0 && <BetsTable rows={rows} caption={ru.overview.latest} />}
      </section>
    </>
  );
}
