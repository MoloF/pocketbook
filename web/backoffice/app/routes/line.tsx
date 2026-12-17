import { matchName, sportName, type CatalogEvent } from '@pocketbook/ui/catalog';
import { BoTable, Notice } from '@pocketbook/ui/components';
import { Link } from 'react-router';
import { formatTime, stateOf } from '../format.ts';
import { ru } from '../i18n/ru.ts';
import { get, useLoad } from '../read.ts';
import { useLinked } from '../scope.ts';
import styles from '../backoffice.module.css';

// The line: BFF's catalog, read only. The feed runs the line; suspending a
// market or setting odds by hand is outside the stage. The catalog has no
// odds.

export const meta = () => [{ title: ru.title(ru.line.title) }];

export default function Line() {
  const linked = useLinked();
  const answer = useLoad('/catalog/events', (signal) => get<{ events?: CatalogEvent[] }>('/catalog/events', signal)).data;
  const events = answer?.status === 200 ? (answer.body?.events ?? []).filter((event) => event.home_team !== undefined) : null;
  const columns = ru.line.columns;
  return (
    <>
      <header className={styles.head}>
        <h1 className={styles.title}>{ru.line.title}</h1>
        <p className={styles.muted}>{ru.line.readOnly}</p>
      </header>
      {answer === undefined && <p className={styles.muted}>{ru.loading}</p>}
      {answer !== undefined && events === null && (
        <Notice kind="warning" palette="bo">
          {ru.common.loadFailed}
        </Notice>
      )}
      {events !== null && events.length === 0 && <p className={styles.muted}>{ru.line.empty}</p>}
      {events !== null && events.length > 0 && (
        <BoTable
          caption={ru.line.caption}
          rowHeader="match"
          columns={[
            { key: 'start', label: columns.start },
            { key: 'sport', label: columns.sport },
            { key: 'league', label: columns.league },
            { key: 'match', label: columns.match },
            { key: 'state', label: columns.state },
            { key: 'markets', label: columns.markets, numeric: true },
          ]}
          rows={events
            .toSorted((a, b) => (a.starts_at ?? '').localeCompare(b.starts_at ?? ''))
            .map((event) => ({
              key: event.event_id,
              cells: {
                start: formatTime(event.starts_at),
                sport: sportName(event.sport),
                league: event.league ?? '',
                match: (
                  <Link to={linked(`/line/${event.event_id}`)} className={styles.cellLink}>
                    {matchName(event)}
                  </Link>
                ),
                state: stateOf(event),
                markets: event.markets?.length ?? 0,
              },
            }))}
        />
      )}
    </>
  );
}
