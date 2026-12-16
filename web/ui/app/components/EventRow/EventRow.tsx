import { OddsButton, type OddsButtonProps } from '../OddsButton/OddsButton.tsx';
import { PlainLink, type LinkComponent } from '../link.tsx';
import styles from './EventRow.module.css';

// EventRow is an event of the line in one row: its time, its two teams, a
// link to its page, the groups of its main markets — the outcome of the
// match, then the total — and how many markets more. The order of the
// selections is always 1, X, 2, then over, under. On a narrow screen the
// groups go under the teams.
export type OddsGroup = { label: string; buttons: (OddsButtonProps & { key: string })[] };

export type EventRowProps = {
  day: string;
  time: string;
  // The start, for <time datetime>: a machine reads it, and the page writes
  // it again in the zone of the browser.
  startsAt?: string;
  home: string;
  away: string;
  href: string;
  groups: OddsGroup[];
  more?: number;
  Link?: LinkComponent;
};

export function EventRow({ day, time, startsAt, home, away, href, groups, more, Link = PlainLink }: EventRowProps) {
  return (
    <div className={styles.row}>
      <time className={styles.when} dateTime={startsAt}>
        <span className={styles.day}>{day}</span>
        <span className={styles.time}>{time}</span>
      </time>
      <Link href={href} className={styles.teams}>
        <span>{home}</span>
        <span>{away}</span>
      </Link>
      {groups.map((group) => (
        <div key={group.label} role="group" aria-label={group.label} className={group.buttons.length === 3 ? styles.three : styles.two}>
          {group.buttons.map(({ key, ...button }) => (
            <OddsButton key={key} {...button} />
          ))}
        </div>
      ))}
      {more !== undefined && more > 0 && (
        <Link href={href} className={styles.more}>
          {`+${more}`}
        </Link>
      )}
    </div>
  );
}
