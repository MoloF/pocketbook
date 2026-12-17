import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { createRoutesStub } from 'react-router';
import { afterEach, describe, expect, test, vi } from 'vitest';
import App from './root.tsx';
import Bets from './routes/bets.tsx';
import BrandSettings from './routes/brand.tsx';
import Line from './routes/line.tsx';
import Overview from './routes/overview.tsx';
import Players from './routes/players.tsx';

// Root's back-office: the brand it works in comes from the menu and lives
// in the address; every request of a brand route names it.

const brandA = { brand_id: '019b2400-0000-7000-8000-0000000000a1', name: 'Brand A', domain: 'brand-a.localhost', locale: 'en-IE', version: '1' };
const brandB = { brand_id: '019b2400-0000-7000-8000-0000000000b1', name: 'Brand B', domain: 'brand-b.localhost', locale: 'en-IE', version: '1' };
const bet = {
  bet_id: '019b2400-0000-7000-8000-0000009c21e4',
  player_id: '019b2400-0000-7000-8000-00000048a1f0',
  selections: [{ selection_id: 's1', odds: '2.5' }],
  stake: '10',
  currency: 'EUR',
  status: 'BET_STATUS_ACCEPTED',
  accepted_at: '2026-12-16T14:00:00Z',
};

// fakeBff answers as BFF does to a session with the given roles, and keeps
// every address it was asked. The list of the brands waits for listed.
function fakeBff(roles: string[], listed: Promise<void> = Promise.resolve()) {
  const asked: URL[] = [];
  vi.stubGlobal('fetch', async (input: string) => {
    const url = new URL(input.replace(/^\/api/, ''), 'http://bo.test');
    asked.push(url);
    if (url.pathname === '/admin/brands') {
      await listed;
    }
    const brandId = url.searchParams.get('brand_id');
    const body = ((): unknown => {
      switch (url.pathname) {
        case '/session':
          return { brand_id: roles.includes('root') ? '' : brandA.brand_id, roles };
        case '/admin/brands':
          // Two pages, not in the order of their names.
          return url.searchParams.get('page_token') === 'p2' ? { brands: [brandA] } : { brands: [brandB], next_page_token: 'p2' };
        case '/admin/brand':
          return brandId === null || brandId === brandA.brand_id ? brandA : brandId === brandB.brand_id ? brandB : undefined;
        case '/bets':
          return { bets: [bet] };
        case '/admin/players':
          return { players: [{ player_id: bet.player_id, masked_id: 'pl_48a1f0' }] };
        case '/catalog/events':
          return { events: [] };
        case '/catalog/selections':
          return {};
        default:
          return undefined;
      }
    })();
    return new Response(JSON.stringify(body ?? { code: 'NOT_FOUND' }), { status: body === undefined ? 404 : 200 });
  });
  return asked;
}

// The brand routes of BFF: those a screen reads before a brand is chosen
// must be none.
const brandRoutes = ['/bets', '/entries', '/admin/players', '/admin/brand'];

function show(path: string) {
  const Stub = createRoutesStub([
    {
      path: '/',
      Component: App,
      children: [
        { index: true, Component: Overview },
        { path: 'bets', Component: Bets },
        { path: 'line', Component: Line },
        { path: 'players', Component: Players },
        { path: 'brand', Component: BrandSettings },
      ],
    },
  ]);
  render(<Stub initialEntries={[path]} />);
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe('root without a brand', () => {
  test.each(['/', '/bets', '/players'])('on %s is asked to choose one and reads no brand route', async (path) => {
    const asked = fakeBff(['root']);
    show(path);
    expect(await screen.findByText('Выберите бренд в меню слева')).toBeDefined();
    expect(asked.filter((url) => brandRoutes.includes(url.pathname))).toEqual([]);
  });

  test('chooses from every brand, by name', async () => {
    fakeBff(['root']);
    show('/');
    const choice = await screen.findByRole('combobox', { name: 'Бренд' });
    await within(choice).findByRole('option', { name: 'Brand A' });
    expect(within(choice).getAllByRole('option').map((option) => option.textContent)).toEqual(['Выберите бренд', 'Brand A', 'Brand B']);
  });

  test('reads the line', async () => {
    const asked = fakeBff(['root']);
    show('/line');
    expect(await screen.findByText('Событий в каталоге сейчас нет.')).toBeDefined();
    expect(asked.map((url) => url.pathname)).toContain('/catalog/events');
  });

  test('with a brand of nobody hears it is not found', async () => {
    const asked = fakeBff(['root']);
    show('/bets?brand=019b2400-0000-7000-8000-0000000000ff');
    expect(await screen.findByText('Бренд не найден')).toBeDefined();
    expect(asked.filter((url) => brandRoutes.includes(url.pathname))).toEqual([]);
  });
});

describe('root in a brand', () => {
  test("names it on every brand route and shows it in the table's column", async () => {
    const asked = fakeBff(['root']);
    show(`/bets?brand=${brandB.brand_id}`);
    const table = await screen.findByRole('table', { name: 'Ставки бренда' });
    expect(within(table).getByRole('columnheader', { name: 'Бренд' })).toBeDefined();
    expect(within(table).getByText('Brand B')).toBeDefined();
    const reads = asked.filter((url) => brandRoutes.includes(url.pathname));
    expect(reads.length).toBeGreaterThan(1);
    expect(reads.map((url) => url.searchParams.get('brand_id'))).toEqual(reads.map(() => brandB.brand_id));
    expect(screen.getByRole('link', { name: 'Ставки' }).getAttribute('href')).toBe(`/bets?brand=${brandB.brand_id}`);
  });

  test("shows it in the players' column", async () => {
    fakeBff(['root']);
    show(`/players?brand=${brandB.brand_id}`);
    const table = await screen.findByRole('table', { name: 'Игроки бренда' });
    expect(within(table).getByRole('columnheader', { name: 'Бренд' })).toBeDefined();
    expect(within(table).getByText('Brand B')).toBeDefined();
  });

  test('takes a brand written in capitals', async () => {
    const asked = fakeBff(['root']);
    show(`/bets?brand=${brandB.brand_id.toUpperCase()}`);
    await screen.findByRole('table', { name: 'Ставки бренда' });
    const reads = asked.filter((url) => brandRoutes.includes(url.pathname));
    expect(reads.map((url) => url.searchParams.get('brand_id'))).toEqual(reads.map(() => brandB.brand_id));
  });

  test('keeps it in the links while the brands are read', async () => {
    let list: () => void = () => {};
    fakeBff(['root'], new Promise((resolve) => (list = resolve)));
    show(`/line?brand=${brandB.brand_id}`);
    const bets = await screen.findByRole('link', { name: 'Ставки' });
    expect(bets.getAttribute('href')).toBe(`/bets?brand=${brandB.brand_id}`);
    list();
  });

  test("switches to another on «Открыть бренд» alone, and reads the section's list there", async () => {
    const asked = fakeBff(['root']);
    show(`/players?brand=${brandB.brand_id}`);
    await screen.findByRole('table', { name: 'Игроки бренда' });
    const players = () => asked.filter((url) => url.pathname === '/admin/players').map((url) => url.searchParams.get('brand_id'));
    fireEvent.change(screen.getByRole('combobox', { name: 'Бренд' }), { target: { value: brandA.brand_id } });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(players()).toEqual([brandB.brand_id]);
    expect(screen.getByText('Brand B', { selector: 'td' })).toBeDefined();

    fireEvent.click(screen.getByRole('button', { name: 'Открыть бренд' }));
    await screen.findByText('Brand A', { selector: 'td' });
    expect(players()).toEqual([brandB.brand_id, brandA.brand_id]);
  });

  test('drops a draft of the settings when it switches', async () => {
    fakeBff(['root']);
    show(`/brand?brand=${brandB.brand_id}`);
    const name = await screen.findByRole('textbox', { name: 'Название бренда' });
    fireEvent.change(name, { target: { value: 'A draft' } });
    fireEvent.change(screen.getByRole('combobox', { name: 'Бренд' }), { target: { value: brandA.brand_id } });
    fireEvent.click(screen.getByRole('button', { name: 'Открыть бренд' }));
    expect(await screen.findByDisplayValue('Brand A')).toBeDefined();
    expect(screen.queryByDisplayValue('A draft')).toBeNull();
  });
});

test('the staff never names a brand, even with one in the address', async () => {
  const asked = fakeBff(['finance']);
  show(`/bets?brand=${brandB.brand_id}`);
  await screen.findByRole('table', { name: 'Ставки бренда' });
  expect(asked.filter((url) => url.searchParams.has('brand_id'))).toEqual([]);
  expect(asked.map((url) => url.pathname)).not.toContain('/admin/brands');
  expect(screen.queryByRole('columnheader', { name: 'Бренд' })).toBeNull();
});
