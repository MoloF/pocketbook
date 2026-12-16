import { formatOdds } from '../../money.ts';
import { ru } from '../../i18n/ru.ts';
import styles from './OddsButton.module.css';

// OddsButton adds a selection to the bet slip and takes it out on a second
// press. Its width never depends on the number: odds arrive after the page
// is shown and change in real time, and the line must not move. Until the
// odds arrive the button is a blank of the same size (DEC-100164); a
// suspended market shows a lock instead of a number. A change shows an
// arrow for three seconds, never a green or red button.
export type OddsButtonProps = {
  label: string;
  // The odds as a decimal string; none while they have not arrived.
  price?: string;
  selected?: boolean;
  trend?: 'up' | 'down';
  suspended?: boolean;
  size?: 'line' | 'event';
  // The selection, for the tests that find the button.
  selectionId?: string;
  onClick?: () => void;
};

export function OddsButton({ label, price, selected = false, trend, suspended = false, size = 'line', selectionId, onClick }: OddsButtonProps) {
  const waiting = price === undefined && !suspended;
  return (
    <button
      type="button"
      className={`${styles.button} ${styles[size]}`}
      aria-pressed={selected}
      disabled={suspended || waiting}
      data-selection={selectionId}
      onClick={onClick}
    >
      <span className={styles.label}>{label}</span>
      {suspended ? (
        <svg role="img" aria-label={ru.odds.suspended} width="16" height="16" viewBox="0 0 24 24" className={styles.icon}>
          <path d="M7 11V7a5 5 0 0110 0v4M5 11h14v10H5z" />
        </svg>
      ) : waiting ? (
        <span className={styles.blank}>
          <span className="visually-hidden">{ru.odds.waiting}</span>
        </span>
      ) : (
        <span className={styles.price}>
          {trend !== undefined && (
            <svg role="img" aria-label={trend === 'up' ? ru.odds.rose : ru.odds.fell} width="12" height="12" viewBox="0 0 24 24" className={styles[trend]}>
              <path d={trend === 'up' ? 'M12 19V5m-7 7l7-7 7 7' : 'M12 5v14m7-7l-7 7-7-7'} />
            </svg>
          )}
          <span data-odds="">{formatOdds(price ?? '')}</span>
        </span>
      )}
    </button>
  );
}
