import { isLive, isPrematch, sportName } from '@pocketbook/ui/catalog';
import { ChipGroup } from '@pocketbook/ui/components';
import { Link, useNavigate } from 'react-router';
import type { Route } from './+types/line';
import { siteContext } from '../context.ts';
import { ru } from '../i18n/ru.ts';
import { ConnectionNotice, leagues, LineRow, LiveRow } from '../line.tsx';
import { pageMeta } from '../meta.ts';
import { eventsPerPage, showRow } from '../view.ts';
import styles from '../page.module.css';

// The line (MEC-WEB-UI, «Экраны и данные»): the matches before their start,
// by sport and league, from the catalog in memory, and the first live ones
// above them. Odds come after hydration, by the topics of these events.
export function loader({ context, request }: Route.LoaderArgs) {
  const { catalog } = context.get(siteContext);
  const sport = new URL(request.url).searchParams.get('sport') ?? '';
  const sports = [...new Set(catalog.events.map((event) => event.sport ?? ''))];
  const prematch = catalog.events.filter((event) => isPrematch(event) && (sport === '' || event.sport === sport));
  const live = catalog.events.filter(isLive);
  return {
    sport,
    sports: sports.map((value) => ({ value, label: sportName(value) })),
    rows: prematch.slice(0, eventsPerPage).map(showRow),
    live: live.slice(0, 3).map(showRow),
    liveCount: live.length,
  };
}

export const meta: Route.MetaFunction = ({ matches }) => {
  const root = matches[0]?.loaderData as { brand: { name?: string } } | undefined;
  return pageMeta(matches, { title: ru.titles.line, description: ru.descriptions.line(root?.brand.name ?? ''), path: '/' });
};

export default function Line({ loaderData }: Route.ComponentProps) {
  const { sport, sports, rows, live, liveCount } = loaderData;
  const navigate = useNavigate();
  return (
    <>
      <ConnectionNotice />
      {live.length > 0 && (
        <section aria-labelledby="live-now">
          <div className={styles.sectionHead}>
            <h2 id="live-now" className={styles.sectionTitle}>
              {ru.line.liveNow}
            </h2>
            <Link to="/live" className={styles.link}>
              {ru.line.allLive(liveCount)}
            </Link>
          </div>
          <div className={styles.liveRow}>
            {live.map((row) => (
              <LiveRow key={row.event.id} row={row} />
            ))}
          </div>
        </section>
      )}
      <h1 className={styles.title}>{ru.titles.line}</h1>
      <ChipGroup
        label={ru.sports.label}
        options={[{ value: '', label: ru.sports.all }, ...sports]}
        selected={sport}
        onSelect={(value) => navigate(value === '' ? '/' : `/?sport=${value}`)}
      />
      {rows.length === 0 && <p className={styles.muted}>{ru.line.empty}</p>}
      {leagues(rows).map((league) => (
        <section key={league.title} aria-label={league.title} className={styles.league}>
          <h2 className={styles.leagueTitle}>{league.title}</h2>
          {league.rows.map((row) => (
            <LineRow key={row.event.id} row={row} />
          ))}
        </section>
      ))}
    </>
  );
}
