import '@pocketbook/ui/tokens.css';
import '@pocketbook/ui/fonts.css';
import '@pocketbook/ui/base.css';
import './backoffice.css';
import { BoButton } from '@pocketbook/ui/components';
import type { ReactNode } from 'react';
import { Links, Meta, Outlet, Scripts, ScrollRestoration } from 'react-router';
import { ru } from './i18n/ru.ts';
import { RootSession } from './root-session.tsx';
import { StaffProvider, useSession, type SessionState } from './session.tsx';
import { Shell } from './shell.tsx';
import styles from './backoffice.module.css';

export const meta = () => [{ title: ru.product }];

export const links = () => [{ rel: 'icon', href: 'data:,' }];

export function Layout({ children }: { children: ReactNode }) {
  return (
    <html lang="ru">
      <head>
        <meta charSet="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <meta name="robots" content="noindex" />
        <Meta />
        <Links />
      </head>
      <body>
        {children}
        <ScrollRestoration />
        <Scripts />
      </body>
    </html>
  );
}

export default function App() {
  const { state, retry, signOut, setBrand } = useSession();
  if (state.kind === 'staff') {
    const brand = (
      <p>
        {ru.scope.brand}: <strong>{state.brand.name ?? state.brand.brand_id}</strong>
      </p>
    );
    return (
      <StaffProvider value={{ role: state.role, brand: state.brand, brandChanged: setBrand, signOut }}>
        <Shell role={state.role} brand={brand} signOut={signOut}>
          <Outlet />
        </Shell>
      </StaffProvider>
    );
  }
  if (state.kind === 'root') {
    return <RootSession signOut={signOut} />;
  }
  if (state.kind === 'loading') {
    return <HydrateFallback />;
  }
  return <Gate state={state} retry={retry} signOut={signOut} />;
}

// The page the build writes into index.html, until the app knows its
// session.
export function HydrateFallback() {
  return (
    <main className={styles.gate}>
      <p className={styles.muted}>{ru.loading}</p>
    </main>
  );
}

// Gate stands before the back-office for anyone without a staff session.
// Signing in is a full navigation: BFF answers it with a redirect to the
// realm, which comes back to /api/staff/callback.
function Gate({ state, retry, signOut }: { state: Exclude<SessionState, { kind: 'staff' } | { kind: 'root' } | { kind: 'loading' }>; retry: () => void; signOut: () => Promise<boolean> }) {
  return (
    <main className={styles.gate}>
      <div className={styles.card}>
        <p className={styles.product}>{ru.product}</p>
        <h1 className={styles.title}>{ru.session.title}</h1>
        {state.kind === 'signed-out' && (
          <>
            <p className={styles.muted}>{ru.session.text}</p>
            <a href="/api/staff/login" className={styles.primaryLink}>
              {ru.session.signIn}
            </a>
          </>
        )}
        {state.kind === 'not-staff' && (
          <>
            <p>{ru.session.notStaff}</p>
            <BoButton onClick={() => void signOut()}>{ru.session.signOut}</BoButton>
          </>
        )}
        {state.kind === 'failed' && (
          <>
            <p>{ru.session.failed}</p>
            <BoButton onClick={retry}>{ru.session.retry}</BoButton>
          </>
        )}
      </div>
    </main>
  );
}

export function ErrorBoundary() {
  return (
    <main className={styles.gate}>
      <div className={styles.card}>
        <h1 className={styles.title}>{ru.broken}</h1>
        <a href="/" className={styles.cellLink}>
          {ru.notFound.home}
        </a>
      </div>
    </main>
  );
}
