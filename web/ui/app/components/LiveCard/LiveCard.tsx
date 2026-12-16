import { OddsButton, type OddsButtonProps } from '../OddsButton/OddsButton.tsx';
import { StatusBadge } from '../StatusBadge/StatusBadge.tsx';
import { PlainLink, type LinkComponent } from '../link.tsx';
import styles from './LiveCard.module.css';

// LiveCard is a match under way: its league, its minute, the teams with
// their score and the outcome of the match, without opening its page.
export type LiveCardProps = {
  league: string;
  minute?: string;
  home: string;
  away: string;
  homeScore: string;
  awayScore: string;
  href: string;
  groupLabel: string;
  buttons: (OddsButtonProps & { key: string })[];
  Link?: LinkComponent;
};

export function LiveCard({ league, minute, home, away, homeScore, awayScore, href, groupLabel, buttons, Link = PlainLink }: LiveCardProps) {
  return (
    <article className={styles.card}>
      <div className={styles.head}>
        <span className={styles.league}>{league}</span>
        <StatusBadge status="live" minute={minute} />
      </div>
      <Link href={href} className={styles.teams}>
        <span className={styles.side}>
          <span>{home}</span>
          <span className={styles.score}>{homeScore}</span>
        </span>
        <span className={styles.side}>
          <span>{away}</span>
          <span className={styles.score}>{awayScore}</span>
        </span>
      </Link>
      <div role="group" aria-label={groupLabel} className={styles.odds}>
        {buttons.map(({ key, ...button }) => (
          <OddsButton key={key} {...button} />
        ))}
      </div>
    </article>
  );
}
