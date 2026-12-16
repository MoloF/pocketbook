import { ru } from '../../i18n/ru.ts';
import styles from './BoLatchTimeline.module.css';

// BoLatchTimeline is the history of a bet in the back-office: its latches in
// order — accepted_at, settled_at once per version of the result,
// voided_at, manual_settlement_at — with what each set. A latch that was not
// set is shown too: the operator sees what did not happen.
export type Latch = { name: string; at?: string; note: string };

export function BoLatchTimeline({ latches }: { latches: Latch[] }) {
  return (
    <ol className={styles.list}>
      {latches.map((latch) => (
        <li key={latch.name} className={latch.at === undefined ? styles.unset : styles.set}>
          <span className={styles.dot} aria-hidden="true" />
          <span className={styles.what}>
            <code className={styles.name}>{latch.name}</code>
            <span className={styles.note}>{latch.note}</span>
          </span>
          <span className={styles.at}>{latch.at ?? ru.latch.notSet}</span>
        </li>
      ))}
    </ol>
  );
}
