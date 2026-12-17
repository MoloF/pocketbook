import type { ReactNode } from 'react';
import styles from './Notice.module.css';

// Notice is a message inside a block. A warning says that an action did
// not happen and what became of the money; an info tells the state of the
// system, such as a lost connection. Buttons of a decision go under it,
// never inside. The back-office shows it in its own palette.
export function Notice({ kind, palette = 'site', children }: { kind: 'warning' | 'info'; palette?: 'site' | 'bo'; children: ReactNode }) {
  return (
    <div role={kind === 'warning' ? 'alert' : 'status'} className={palette === 'bo' ? `${styles[kind]} ${styles.bo}` : styles[kind]}>
      <svg aria-hidden="true" width="18" height="18" viewBox="0 0 24 24" className={styles.icon}>
        {kind === 'warning' ? <path d="M12 9v4m0 4h.01M10.3 3.9L1.8 18a2 2 0 001.7 3h17a2 2 0 001.7-3L13.7 3.9a2 2 0 00-3.4 0z" /> : <path d="M12 16v-4m0-4h.01M22 12a10 10 0 11-20 0 10 10 0 0120 0z" />}
      </svg>
      <span>{children}</span>
    </div>
  );
}
