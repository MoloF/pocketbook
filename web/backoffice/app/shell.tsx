import { BoButton, Notice } from '@pocketbook/ui/components';
import { useState, type ReactNode } from 'react';
import { NavLink } from 'react-router';
import { ru } from './i18n/ru.ts';
import { useStaff } from './session.tsx';
import styles from './backoffice.module.css';

const sections = [
  { to: '/', label: ru.nav.overview, end: true },
  { to: '/bets', label: ru.nav.bets },
  { to: '/line', label: ru.nav.line },
  { to: '/players', label: ru.nav.players },
  { to: '/entries', label: ru.nav.entries },
  { to: '/brand', label: ru.nav.brand },
];

// Shell frames every screen: the menu on the left, with the staff member's
// role and brand always in view (the design system), and the screen
// beside it.
export function Shell({ children }: { children: ReactNode }) {
  const { role, brand, signOut } = useStaff();
  const [signOutFailed, setSignOutFailed] = useState(false);
  return (
    <div className={styles.page}>
      <aside className={styles.sidebar}>
        <p className={styles.product}>{ru.product}</p>
        <nav aria-label={ru.nav.label} className={styles.nav}>
          {sections.map((section) => (
            <NavLink key={section.to} to={section.to} end={section.end} className={({ isActive }) => (isActive ? styles.navActive : styles.navLink)}>
              {section.label}
            </NavLink>
          ))}
        </nav>
        <div className={styles.scope}>
          <p>
            {ru.scope.role}: <strong data-role={role}>{ru.roles[role]}</strong>
          </p>
          <p>
            {ru.scope.brand}: <strong>{brand.name ?? brand.brand_id}</strong>
          </p>
          <BoButton onClick={() => void signOut().then((done) => setSignOutFailed(!done))}>{ru.session.signOut}</BoButton>
          {signOutFailed && <Notice kind="warning" palette="bo">{ru.session.signOutFailed}</Notice>}
        </div>
      </aside>
      <main className={styles.main}>{children}</main>
    </div>
  );
}
