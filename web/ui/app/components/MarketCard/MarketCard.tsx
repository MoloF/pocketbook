import { OddsButton, type OddsButtonProps } from '../OddsButton/OddsButton.tsx';
import { ru } from '../../i18n/ru.ts';
import styles from './MarketCard.module.css';

// MarketCard is a market on the page of an event: its name and its rows of
// selections. A closed or suspended market keeps its place and its height:
// its buttons show the lock, and its title the mark of suspension.
export type MarketCardProps = {
  title: string;
  suspended?: boolean;
  rows: (OddsButtonProps & { key: string })[][];
};

export function MarketCard({ title, suspended = false, rows }: MarketCardProps) {
  return (
    <section className={styles.card} aria-label={title}>
      <div className={styles.head}>
        <h2 className={styles.title}>{title}</h2>
        {suspended && <span className={styles.mark}>{ru.market.suspended}</span>}
      </div>
      {rows.map((row) => (
        <div key={row.map((button) => button.key).join()} className={styles.row}>
          {row.map(({ key, ...button }) => (
            <OddsButton key={key} {...button} size="event" suspended={suspended || button.suspended} />
          ))}
        </div>
      ))}
    </section>
  );
}
