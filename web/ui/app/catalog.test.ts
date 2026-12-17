// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { marketName, nameSelection, selectionLabel } from './catalog.ts';

describe('catalog names', () => {
  const event = { home_team: 'Арктика', away_team: 'Гранит' };

  test.each([
    { market: { kind: 'match_result' }, selection: { kind: 'home' }, short: '1', full: 'Арктика' },
    { market: { kind: 'match_result' }, selection: { kind: 'draw' }, short: 'X', full: 'Ничья' },
    { market: { kind: 'total', parameter: '2.5' }, selection: { kind: 'over' }, short: 'Б 2.5', full: 'Больше 2.5' },
    { market: { kind: 'handicap', parameter: '-1.5' }, selection: { kind: 'away', parameter: '1.5' }, short: '2', full: 'Гранит (1.5)' },
    { market: { kind: 'exact_goals' }, selection: { kind: 'goals', parameter: '3' }, short: 'Голов: 3', full: 'Голов: 3' },
  ])('$market.kind $selection.kind', ({ market, selection, short, full }) => {
    expect(selectionLabel(event, market, selection, false)).toBe(short);
    expect(selectionLabel(event, market, selection, true)).toBe(full);
  });

  test('a handicap names its line with a typographic minus', () => {
    expect(marketName({ kind: 'handicap', parameter: '-1.5' })).toBe('Фора −1.5');
    expect(marketName({ kind: 'something_new' })).toBe('Рынок');
  });

  test('a selection of a bet is named by its match and market', () => {
    const names = {
      selections: { s1: { event_id: 'e1', market_kind: 'total', market_parameter: '2.5', selection_kind: 'under' } },
      events: { e1: event },
    };
    expect(nameSelection(names, 's1')).toEqual({ match: 'Арктика — Гранит', selection: 'Тотал: Меньше 2.5' });
    // The names live LINE_NAMES_TTL; after that the bet has none.
    expect(nameSelection(names, 's2')).toBeUndefined();
    expect(nameSelection({ selections: names.selections }, 's1')).toBeUndefined();
  });
});
