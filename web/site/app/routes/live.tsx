import { isLive } from '@pocketbook/ui/catalog';
import type { Route } from './+types/live';
import { siteContext } from '../context.ts';
import { ru } from '../i18n/ru.ts';
import { ConnectionNotice, LiveRow } from '../line.tsx';
import { pageMeta } from '../meta.ts';
import { useLiveEvents, useTopics } from '../player.tsx';
import { eventsPerPage, showRow } from '../view.ts';
import styles from '../page.module.css';

// Live (MEC-WEB): the matches under way with their score and the outcome
// of the match. The topic live tells which of them are still live; a match
// that has ended leaves the page without a new request of it.
export function loader({ context }: Route.LoaderArgs) {
  const { catalog } = context.get(siteContext);
  return { rows: catalog.events.filter(isLive).slice(0, eventsPerPage).map(showRow) };
}

export const meta: Route.MetaFunction = ({ matches }) => {
  const root = matches[0]?.loaderData as { brand: { name?: string } } | undefined;
  return pageMeta(matches, { title: ru.titles.live, description: ru.descriptions.live(root?.brand.name ?? ''), path: '/live' });
};

export default function Live({ loaderData }: Route.ComponentProps) {
  const live = useLiveEvents();
  const rows = loaderData.rows.filter((row) => live === null || live.has(row.event.id));
  // The page holds the topic live; every row holds the topic of its event.
  useTopics(['live']);
  return (
    <>
      <ConnectionNotice />
      <h1 className={styles.title}>{ru.titles.live}</h1>
      {rows.length === 0 && <p className={styles.muted}>{ru.line.liveEmpty}</p>}
      <div className={styles.liveRow}>
        {rows.map((row) => (
          <LiveRow key={row.event.id} row={row} />
        ))}
      </div>
    </>
  );
}
