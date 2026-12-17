// Root's back-office. Root picks the brand it works in from the menu, and
// the address keeps it. Without a brand only the line opens: every other
// screen is a brand's, and reads nothing until one is chosen.

import type { Answer } from '@pocketbook/ui/bff';
import type { Brand } from '@pocketbook/ui/brand';
import { BoButton, BoSelect, Notice } from '@pocketbook/ui/components';
import { useCallback, useState, type FormEvent } from 'react';
import { Outlet, useLocation, useNavigate, useSearchParams } from 'react-router';
import { ru } from './i18n/ru.ts';
import { get, readAll, useLoad } from './read.ts';
import { brandParam, linked, scoped, ScopeProvider } from './scope.ts';
import { StaffProvider } from './session.tsx';
import { sections, Shell } from './shell.tsx';
import styles from './backoffice.module.css';

export type BrandSummary = { brand_id: string; name?: string; domain?: string };

// readBrands reads every brand root picks from, by name.
async function readBrands(signal: AbortSignal): Promise<BrandSummary[] | null> {
  const brands = await readAll('/admin/brands?page_size=100', (body: { brands?: BrandSummary[]; next_page_token?: string }) => body.brands, signal);
  return brands?.toSorted((a, b) => (a.name ?? '').localeCompare(b.name ?? '', 'ru')) ?? null;
}

const isLine = (pathname: string) => pathname === '/line' || pathname.startsWith('/line/');

export function RootSession({ signOut }: { signOut: () => Promise<boolean> }) {
  const [search] = useSearchParams();
  const { pathname } = useLocation();
  const { data: brands, reload: rereadBrands } = useLoad('/admin/brands', readBrands);
  // BFF writes a UUID in lower case; an address may not.
  const asked = (search.get(brandParam) ?? '').toLowerCase();
  const brandId = brands?.some((brand) => brand.brand_id === asked) === true ? asked : '';
  const path = brandId === '' ? null : scoped('/admin/brand', brandId);
  const { data: settings, reload: rereadSettings } = useLoad(path, (signal) => get<Brand>(path ?? '', signal));
  // Root reads the settings again after a save: the name in the menu may
  // have changed too.
  const readAgain = useCallback(() => {
    rereadSettings();
    rereadBrands();
  }, [rereadSettings, rereadBrands]);

  const brand = settings?.status === 200 ? settings.body : null;
  let screen;
  if (brand !== null) {
    screen = (
      <StaffProvider value={{ role: 'root', brand, brandChanged: readAgain, signOut }}>
        <Outlet key={brandId} />
      </StaffProvider>
    );
  } else if (isLine(pathname)) {
    screen = <Outlet />;
  } else {
    screen = <NoBrand asked={asked} brands={brands} settings={settings} />;
  }

  const brandLine = brands ? <BrandSwitch key={brandId} brands={brands} value={brandId} /> : <p className={styles.muted}>{brands === null ? ru.common.loadFailed : ru.loading}</p>;
  // Links carry the brand asked for even while the list is read, so that a
  // click then keeps it.
  return (
    <ScopeProvider value={asked}>
      <Shell role="root" brand={brandLine} signOut={signOut}>
        {screen}
      </Shell>
    </ScopeProvider>
  );
}

// NoBrand stands in for a brand's screen until root's brand is read.
function NoBrand({ asked, brands, settings }: { asked: string; brands: BrandSummary[] | null | undefined; settings: Answer<Brand> | undefined }) {
  const known = brands?.some((brand) => brand.brand_id === asked) === true;
  if (asked === '') {
    return (
      <Notice kind="info" palette="bo">
        {ru.root.choose}
      </Notice>
    );
  }
  if (brands === undefined || (known && settings === undefined)) {
    return <p className={styles.muted}>{ru.loading}</p>;
  }
  const failed = brands === null || (known && settings?.status !== 404);
  return (
    <Notice kind="warning" palette="bo">
      {failed ? ru.common.loadFailed : ru.root.unknown}
    </Notice>
  );
}

// BrandSwitch picks root's brand. The list alone changes nothing, so
// that the keys can move through it (WCAG 3.2.2); the button opens the
// brand, on the list of the section on screen: a bet or a player of the old
// brand is not in the new.
function BrandSwitch({ brands, value }: { brands: BrandSummary[]; value: string }) {
  const navigate = useNavigate();
  const { pathname } = useLocation();
  const [choice, setChoice] = useState(value);
  const section = sections.find((s) => s.to !== '/' && pathname.startsWith(s.to))?.to ?? '/';
  const options = [{ value: '', label: ru.root.pick }, ...brands.map((brand) => ({ value: brand.brand_id, label: brand.name ?? brand.brand_id }))];
  const open = (event: FormEvent) => {
    event.preventDefault();
    void navigate(linked(section, choice));
  };
  return (
    <form onSubmit={open} className={styles.switch}>
      <BoSelect label={ru.scope.brand} value={choice} options={options} onChange={setChoice} />
      <BoButton type="submit">{ru.root.open}</BoButton>
    </form>
  );
}
