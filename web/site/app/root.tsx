import '@pocketbook/ui/tokens.css';
import '@pocketbook/ui/fonts.css';
import '@pocketbook/ui/base.css';
import { currenciesOf, digitsOf, localeOf, themeOf } from '@pocketbook/ui/brand';
import { isLive, sportName } from '@pocketbook/ui/catalog';
import { CurrencySelect } from '@pocketbook/ui/components';
import { formatAmount } from '@pocketbook/ui/money';
import type { ReactNode } from 'react';
import { isRouteErrorResponse, Link, Links, Meta, NavLink, Outlet, Scripts, ScrollRestoration, useRouteLoaderData } from 'react-router';
import type { Route } from './+types/root';
import { siteContext } from './context.ts';
import { ru } from './i18n/ru.ts';
import { RouterLink } from './link.tsx';
import { useNonce } from './nonce.ts';
import { PlayerProvider, usePlayer } from './player.tsx';
import { Slip, SlipProvider } from './slip.tsx';
import styles from './site.module.css';

// The brand of the host and what every page shows of the catalog: the
// sports with their counts and how many matches are live. The settings of
// the brand are public: its name, palette, locale, currencies, operator and
// licence (GET /brands/by-domain/{domain}).
export function loader({ context }: Route.LoaderArgs) {
  const { brand, catalog, origin, demoDeposits } = context.get(siteContext);
  const sports = new Map<string, number>();
  for (const event of catalog.events) {
    sports.set(event.sport ?? '', (sports.get(event.sport ?? '') ?? 0) + 1);
  }
  return {
    brand,
    origin,
    demoDeposits,
    sports: [...sports].map(([sport, count]) => ({ sport, name: sportName(sport), count })),
    liveCount: catalog.events.filter(isLive).length,
  };
}

export const links: Route.LinksFunction = () => [{ rel: 'icon', href: 'data:,' }];

export function Layout({ children }: { children: ReactNode }) {
  const data = useRouteLoaderData<typeof loader>('root');
  const nonce = useNonce();
  return (
    <html lang="ru" data-theme={data === undefined ? undefined : themeOf(data.brand)}>
      <head>
        <meta charSet="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <Meta />
        <Links />
      </head>
      <body>
        {children}
        <ScrollRestoration nonce={nonce} />
        <Scripts nonce={nonce} />
      </body>
    </html>
  );
}

export default function App({ loaderData }: Route.ComponentProps) {
  const { brand } = loaderData;
  const defaultCurrency = currenciesOf(brand).find((c) => c.is_default === true)?.currency ?? currenciesOf(brand)[0]?.currency ?? 'EUR';
  return (
    <PlayerProvider brandId={brand.brand_id} defaultCurrency={defaultCurrency}>
      <SlipProvider>
        <Frame>
          <Outlet />
        </Frame>
      </SlipProvider>
    </PlayerProvider>
  );
}

function Frame({ children }: { children: ReactNode }) {
  const data = useRouteLoaderData<typeof loader>('root');
  if (data === undefined) {
    return children;
  }
  const { brand, sports, liveCount } = data;
  return (
    <div className={styles.page}>
      <Header />
      <div className={styles.columns}>
        <aside className={styles.sidebar} aria-label={ru.sports.menu}>
          <nav aria-label={ru.sports.kinds} className={styles.sports}>
            {sports.map((sport) => (
              <Link key={sport.sport} to={`/?sport=${sport.sport}`} className={styles.sport}>
                <span>{sport.name}</span>
                <span className={styles.count}>{sport.count}</span>
              </Link>
            ))}
            <Link to="/live" className={styles.sport}>
              <span>{ru.nav.live}</span>
              <span className={styles.liveCount}>{liveCount}</span>
            </Link>
          </nav>
        </aside>
        <main className={styles.main}>{children}</main>
        <aside className={styles.slip} aria-label={ru.slipColumn}>
          <Slip brand={brand} Link={RouterLink} />
        </aside>
      </div>
      <footer className={styles.footer}>
        <span>{ru.footer.adults}</span>
        <span>{ru.footer.operator(brand.operator ?? '', brand.license ?? '')}</span>
        <Link to="/rules" className={styles.footerLink}>
          {ru.footer.rules}
        </Link>
        <Link to="/responsible" className={styles.footerLink}>
          {ru.footer.responsible}
        </Link>
      </footer>
    </div>
  );
}

// The header: the brand, the sections, and — once the page knows the
// visitor — the account of the player or the way to sign in.
function Header() {
  const data = useRouteLoaderData<typeof loader>('root');
  const player = usePlayer();
  if (data === undefined) {
    return null;
  }
  const { brand, liveCount, demoDeposits } = data;
  const accounts = (player.balances.length > 0 ? player.balances : [{ currency: player.currency, available: '0' }]).map((balance) => ({
    code: balance.currency,
    balance: formatAmount(balance.available ?? '0', balance.currency, digitsOf(brand, balance.currency), localeOf(brand)),
  }));
  const section = ({ isActive }: { isActive: boolean }) => (isActive ? styles.sectionActive : styles.section);
  return (
    <header className={styles.header}>
      <Link to="/" className={styles.brand}>
        {brand.name}
      </Link>
      <nav aria-label={ru.nav.sections} className={styles.sections}>
        <NavLink to="/" end className={section}>
          {ru.nav.line}
        </NavLink>
        <NavLink to="/live" className={section}>
          {ru.nav.live}
          <span className={styles.liveCount}>{liveCount}</span>
        </NavLink>
        <NavLink to="/bets" className={section}>
          {ru.nav.bets}
        </NavLink>
      </nav>
      <div className={styles.account}>
        {player.kind === 'player' ? (
          <>
            <CurrencySelect accounts={accounts} selected={player.currency} onSelect={player.setCurrency} />
            {demoDeposits && (
              <Link to="/deposit" className={styles.action}>
                {ru.nav.deposit}
              </Link>
            )}
            <Link to="/profile" className={styles.action}>
              {ru.nav.profile}
            </Link>
          </>
        ) : (
          <>
            <Link to="/signin" className={styles.action}>
              {ru.nav.signIn}
            </Link>
            <Link to="/signup" className={styles.primaryAction}>
              {ru.nav.signUp}
            </Link>
          </>
        )}
      </div>
    </header>
  );
}

export function ErrorBoundary({ error }: Route.ErrorBoundaryProps) {
  const notFound = isRouteErrorResponse(error) && error.status === 404;
  return (
    <main className={styles.error}>
      <title>{notFound ? ru.titles.notFound : ru.titles.unavailable}</title>
      <h1>{notFound ? ru.titles.notFound : ru.titles.unavailable}</h1>
      <p>{notFound ? ru.errors.notFound : ru.errors.unavailable}</p>
      <a href="/">{ru.errors.toLine}</a>
    </main>
  );
}
