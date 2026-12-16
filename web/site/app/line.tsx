// The pieces the pages of the line share: a row of an event, a card of a
// live match, and the Notice that the connection to the line is lost.

import { EventRow, LiveCard, Notice } from '@pocketbook/ui/components';
import { useRef } from 'react';
import { ru } from './i18n/ru.ts';
import { useOddsButtons } from './odds.ts';
import { usePlayer, useShownTopic } from './player.tsx';
import styles from './page.module.css';
import { RouterLink } from './link.tsx';
import { useLocalStart } from './time.ts';
import type { ShownRow } from './view.ts';

export function LineRow({ row }: { row: ShownRow }) {
  const box = useRef<HTMLDivElement>(null);
  useShownTopic(box, `event:${row.event.id}`);
  const result = useOddsButtons(row.result?.selections ?? []);
  const total = useOddsButtons(row.total?.selections ?? []);
  const groups = [
    ...(row.result === undefined ? [] : [{ label: ru.markets.match_result, buttons: result }]),
    ...(row.total === undefined ? [] : [{ label: ru.markets.total, buttons: total }]),
  ];
  const shown = (row.result === undefined ? 0 : 1) + (row.total === undefined ? 0 : 1);
  const start = useLocalStart(row.event);
  return (
    <div ref={box}>
      <EventRow
        day={start.day}
        time={start.time}
        startsAt={row.event.startsAt}
        home={row.event.home}
        away={row.event.away}
        href={`/event/${row.event.id}`}
        groups={groups}
        more={row.event.marketCount - shown}
        Link={RouterLink}
      />
    </div>
  );
}

export function LiveRow({ row }: { row: ShownRow }) {
  const box = useRef<HTMLDivElement>(null);
  useShownTopic(box, `event:${row.event.id}`);
  const buttons = useOddsButtons(row.result?.selections ?? []);
  return (
    <div ref={box} className={styles.live}>
      <LiveCard
        league={row.event.league}
        minute={row.event.minute}
        home={row.event.home}
        away={row.event.away}
        homeScore={row.event.homeScore}
        awayScore={row.event.awayScore}
        href={`/event/${row.event.id}`}
        groupLabel={ru.markets.match_result}
        buttons={buttons}
        Link={RouterLink}
      />
    </div>
  );
}

// ConnectionNotice tells the player the odds may be old while the
// connection to realtime-service is lost (MEC-WEB-UI, «Нет связи — так и
// сказано»).
export function ConnectionNotice() {
  const { connection } = usePlayer();
  return connection === 'lost' ? <Notice kind="info">{ru.line.disconnected}</Notice> : null;
}

// leagues groups the rows of a page by sport and league, in their order.
export function leagues(rows: ShownRow[]): { title: string; rows: ShownRow[] }[] {
  const groups = new Map<string, ShownRow[]>();
  for (const row of rows) {
    const title = `${row.event.sport} · ${row.event.league}`;
    groups.set(title, [...(groups.get(title) ?? []), row]);
  }
  return [...groups].map(([title, rows]) => ({ title, rows }));
}
