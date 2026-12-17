import { isOpen, marketName, matchName, selectionLabel, sportName, type CatalogEvent } from '@pocketbook/ui/catalog';
import { BoTable, Notice } from '@pocketbook/ui/components';
import { Link, useParams } from 'react-router';
import type { Route } from './+types/event';
import { formatTime, stateOf } from '../format.ts';
import { ru } from '../i18n/ru.ts';
import { get, useLoad } from '../read.ts';
import { useLinked } from '../scope.ts';
import styles from '../backoffice.module.css';

// A match of the line with its markets and selections, as BFF's catalog
// has it now (GET /catalog/events/{id}).

export const meta = ({ params }: Route.MetaArgs) => [{ title: ru.title(`${ru.line.title} · ${params.id.slice(-6)}`) }];

export default function Event() {
  const { id = '' } = useParams();
  const linked = useLinked();
  const answer = useLoad(`/catalog/events/${id}`, (signal) => get<CatalogEvent>(`/catalog/events/${id}`, signal)).data;
  const event = answer?.status === 200 ? answer.body : null;
  const columns = ru.event.columns;

  if (answer === undefined) {
    return <p className={styles.muted}>{ru.loading}</p>;
  }
  if (event === null) {
    return (
      <>
        <h1 className={styles.title}>{ru.line.title}</h1>
        <Notice kind="warning" palette="bo">
          {answer.status === 404 ? ru.event.notFound : ru.common.loadFailed}
        </Notice>
        <Link to={linked('/line')} className={styles.cellLink}>
          {ru.event.back}
        </Link>
      </>
    );
  }
  return (
    <>
      <header className={styles.head}>
        <h1 className={styles.title}>{matchName(event)}</h1>
        <Link to={linked('/line')} className={styles.cellLink}>
          {ru.event.back}
        </Link>
      </header>
      <p className={styles.muted}>{[sportName(event.sport), event.league, formatTime(event.starts_at), stateOf(event)].filter(Boolean).join(' · ')}</p>
      <BoTable
        caption={ru.event.caption}
        rowHeader="selection"
        columns={[
          { key: 'market', label: columns.market },
          { key: 'selection', label: columns.selection },
          { key: 'status', label: columns.status },
        ]}
        rows={(event.markets ?? []).flatMap((market) =>
          (market.selections ?? []).map((selection) => ({
            key: selection.selection_id,
            cells: {
              market: marketName(market),
              selection: selectionLabel(event, market, selection, true),
              status: isOpen(market) ? ru.event.open : ru.event.suspended,
            },
          })),
        )}
      />
    </>
  );
}
