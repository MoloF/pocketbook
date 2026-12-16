import { ChipGroup, MarketCard } from '@pocketbook/ui/components';
import { useState } from 'react';
import { data, Link } from 'react-router';
import type { Route } from './+types/event';
import { siteContext } from '../context.ts';
import { ru } from '../i18n/ru.ts';
import { ConnectionNotice } from '../line.tsx';
import { pageMeta } from '../meta.ts';
import { useOddsButtons } from '../odds.ts';
import { useLocalStart } from '../time.ts';
import { useTopics } from '../player.tsx';
import { showEvent, showMarket, type ShownMarket } from '../view.ts';
import styles from '../page.module.css';

// The page of an event (MEC-WEB): its scoreboard and every market of it,
// grouped by kind, from the catalog in memory; the odds come by the topic
// event:<id>. An event the catalog does not have is 404, inside the frame
// of the site.
export function loader({ context, params }: Route.LoaderArgs) {
  const { catalog } = context.get(siteContext);
  const event = catalog.byId.get(params.id);
  if (event === undefined) {
    return data({ event: null, markets: [] }, { status: 404 });
  }
  return { event: showEvent(event), markets: (event.markets ?? []).map((market) => showMarket(event, market, true)) };
}

export const meta: Route.MetaFunction = ({ matches, loaderData, params }) => {
  const event = loaderData?.event;
  if (event === null || event === undefined) {
    return pageMeta(matches, { title: ru.titles.notFound, path: `/event/${params.id}`, index: false });
  }
  return pageMeta(matches, {
    title: ru.titles.event(event.home, event.away),
    description: ru.descriptions.event(event.home, event.away, event.league),
    path: `/event/${event.id}`,
  });
};

export default function Event({ loaderData }: Route.ComponentProps) {
  const { event, markets } = loaderData;
  const [kind, setKind] = useState('');
  const start = useLocalStart(event ?? { day: '', time: '' });
  useTopics(event === null ? [] : [`event:${event.id}`]);
  if (event === null) {
    return (
      <>
        <h1 className={styles.title}>{ru.titles.notFound}</h1>
        <p className={styles.muted}>{ru.errors.notFound}</p>
      </>
    );
  }
  const kinds = [...new Set(markets.map((market) => market.kind))];
  return (
    <>
      <nav aria-label={ru.event.breadcrumbs} className={styles.breadcrumbs}>
        <Link to="/">{event.sport}</Link>
        <span aria-hidden="true">/</span>
        <span>{event.league}</span>
      </nav>
      <section aria-label={ru.event.score(event.homeScore, event.awayScore)} className={styles.board}>
        <div className={styles.boardHead}>
          <span>{event.league}</span>
          {event.live ? (
            <span>{`${ru.event.live} · ${event.minute}`}</span>
          ) : (
            <span>
              {`${ru.event.prematch} · `}
              <time className={styles.start} dateTime={event.startsAt}>{`${start.day} ${start.time}`}</time>
            </span>
          )}
        </div>
        <div className={styles.teams}>
          <h1 className={styles.team}>{event.home}</h1>
          <div className={styles.score}>{`${event.homeScore} : ${event.awayScore}`}</div>
          <p className={styles.team}>{event.away}</p>
        </div>
        <span className={styles.muted}>{ru.event.realtime}</span>
      </section>
      <ConnectionNotice />
      {kinds.length > 1 && (
        <ChipGroup
          label={ru.markets.other}
          options={[{ value: '', label: ru.sports.all }, ...kinds.map((value) => ({ value, label: ru.markets[value] ?? ru.markets.other }))]}
          selected={kind}
          onSelect={setKind}
        />
      )}
      <div className={styles.markets}>
        {markets
          .filter((market) => kind === '' || market.kind === kind)
          .map((market) => (
            <Market key={market.id} market={market} />
          ))}
      </div>
    </>
  );
}

function Market({ market }: { market: ShownMarket }) {
  const buttons = useOddsButtons(market.selections);
  return <MarketCard title={market.title} suspended={market.suspended} rows={[buttons]} />;
}
