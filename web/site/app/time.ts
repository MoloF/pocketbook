// The start of an event (DEC-100186). The server writes it in UTC and says
// so: it cannot know the zone of the visitor, and the HTML read without
// scripts shows that. Once the page is hydrated, the browser writes it again
// in its own zone, with the locale of the brand, and without the mark.

import { localeOf, type Brand } from '@pocketbook/ui/brand';
import { useEffect, useState } from 'react';
import { useRouteLoaderData } from 'react-router';

export type Start = { day: string; time: string };

// localStart is a start in a zone — the browser's when none is given — for
// the locale of the brand.
export function localStart(startsAt: string, locale: string, timeZone?: string): Start {
  const at = new Date(startsAt);
  return {
    day: new Intl.DateTimeFormat(locale, { day: '2-digit', month: '2-digit', timeZone }).format(at),
    time: new Intl.DateTimeFormat(locale, { hour: '2-digit', minute: '2-digit', timeZone }).format(at),
  };
}

// useLocalStart is the start the server wrote until the page is hydrated,
// and the one of the browser after: the first render of the browser is the
// server's, so the page hydrates without a mismatch.
export function useLocalStart(event: { startsAt?: string; day: string; time: string }): Start {
  const brand = (useRouteLoaderData('root') as { brand: Brand } | undefined)?.brand;
  const locale = brand === undefined ? 'ru-RU' : localeOf(brand);
  const [local, setLocal] = useState<Start | null>(null);
  useEffect(() => {
    if (event.startsAt !== undefined) {
      setLocal(localStart(event.startsAt, locale));
    }
  }, [event.startsAt, locale]);
  return local ?? { day: event.day, time: event.time };
}
