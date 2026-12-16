// The buttons of odds of a page: a selection of the catalog, with the quote
// realtime-service gave it after hydration and its place in the bet slip.
// On the server and until the snapshot comes there is no quote, and the
// button is a blank (DEC-100164).

import type { OddsButtonProps } from '@pocketbook/ui/components';
import { useMemo, useSyncExternalStore } from 'react';
import type { Quote } from './realtime.ts';
import { usePlayer } from './player.tsx';
import { useSlip } from './slip.tsx';

// A selection as a page shows it: its label on the button, and its name
// and event in the bet slip.
export type ShownSelection = { id: string; label: string; name: string; event: string; suspended: boolean };

// useQuotes reads the quotes of a group of selections: the component
// renders again only when one of them changes.
export function useQuotes(ids: string[]): (Quote | undefined)[] {
  const { store } = usePlayer();
  const key = useSyncExternalStore(
    store.subscribe,
    () => ids.map((id) => {
      const quote = store.get(id);
      return quote === undefined ? '' : `${quote.odds}|${quote.status}|${quote.version}|${quote.trend ?? ''}`;
    }).join(';'),
    () => '',
  );
  // The key says when a quote changed: a new array only then.
  return useMemo(() => ids.map((id) => store.get(id)), [key, store]);
}

export function useOddsButtons(selections: ShownSelection[]): (OddsButtonProps & { key: string })[] {
  const quotes = useQuotes(selections.map((s) => s.id));
  const { picks, toggle } = useSlip();
  return selections.map((selection, i) => {
    const quote = quotes[i];
    return {
      key: selection.id,
      selectionId: selection.id,
      label: selection.label,
      price: quote?.odds,
      trend: quote?.trend,
      suspended: selection.suspended || (quote !== undefined && quote.status !== 'open'),
      selected: picks.some((pick) => pick.selectionId === selection.id),
      onClick: () => toggle({ selectionId: selection.id, event: selection.event, name: selection.name }),
    };
  });
}
