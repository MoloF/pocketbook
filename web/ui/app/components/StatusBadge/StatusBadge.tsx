import { ru } from '../../i18n/ru.ts';
import styles from './StatusBadge.module.css';

// StatusBadge names the status of a bet, computed from its latches, or
// that an event is live, with its minute. Its words come from the design
// system, never from the page: a bet has no status «in progress». The
// back-office shows the same words in its own palette.
export type Status = 'accepted' | 'won' | 'lost' | 'voided' | 'resettled' | 'live';

export function StatusBadge({ status, minute, palette = 'site' }: { status: Status; minute?: string; palette?: 'site' | 'bo' }) {
  return (
    <span className={palette === 'bo' ? `${styles[status]} ${styles.bo}` : styles[status]}>
      {ru.status[status]}
      {status === 'live' && minute !== undefined ? ` · ${minute}` : ''}
    </span>
  );
}
