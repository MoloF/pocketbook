// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { linked, scoped } from './scope.ts';
import { may, staffRole } from './session.tsx';

const brand = '019b2400-0000-7000-8000-0000000000b1';

// Root names its brand in brand_id; the rest of the staff, whose brand is in
// its token, never does.
describe('a path of BFF', () => {
  test.each([
    { name: 'of the staff', path: '/bets?page_size=20', brandId: null, want: '/bets?page_size=20' },
    { name: 'of root', path: '/bets?page_size=20', brandId: brand, want: `/bets?page_size=20&brand_id=${brand}` },
    { name: 'of root, without a query', path: '/admin/brand', brandId: brand, want: `/admin/brand?brand_id=${brand}` },
    { name: 'of root without a brand', path: '/bets', brandId: '', want: '/bets' },
  ])('$name', ({ path, brandId, want }) => {
    expect(scoped(path, brandId)).toBe(want);
  });
});

describe("a screen's address", () => {
  test.each([
    { name: 'of the staff', to: '/bets', brandId: null, want: '/bets' },
    { name: 'of root', to: '/entries?player=p1', brandId: brand, want: `/entries?player=p1&brand=${brand}` },
    { name: 'of root without a brand', to: '/line', brandId: '', want: '/line' },
  ])('$name', ({ to, brandId, want }) => {
    expect(linked(to, brandId)).toBe(want);
  });
});

describe('root', () => {
  test('is the strongest role', () => {
    expect(staffRole(['support', 'root'])).toBe('root');
  });

  test('may do everything', () => {
    expect([may.settle('root'), may.void('root'), may.editBrand('root')]).toEqual([true, true, true]);
  });
});
