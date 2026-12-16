// @vitest-environment node
import { expect, test } from 'vitest';
import { localStart } from './time.ts';

// DEC-100186: after hydration a start is written in the zone of the browser,
// with the locale of the brand, and without the mark of UTC.
test.each([
  { locale: 'en-IE', zone: 'Asia/Tokyo', day: '17/12', time: '03:30' },
  { locale: 'de-DE', zone: 'Europe/Berlin', day: '16.12.', time: '19:30' },
  { locale: 'en-IE', zone: 'UTC', day: '16/12', time: '18:30' },
])('$locale in $zone', ({ locale, zone, day, time }) => {
  expect(localStart('2026-12-16T18:30:00Z', locale, zone)).toEqual({ day, time });
});
