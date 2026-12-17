// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { sinceOf } from './period.ts';

// CI runs in UTC, where the browser's midnight and UTC midnight are the same
// moment; a zone of its own tells them apart on any machine.
process.env.TZ = 'Asia/Kolkata';

describe('where a period starts', () => {
  // 15:30 in Kolkata, UTC+5:30.
  const now = new Date('2026-12-16T10:00:00Z');

  test.each([
    { period: 'today', want: '2026-12-15T18:30:00.000Z' },
    { period: 'week', want: '2026-12-09T10:00:00.000Z' },
    { period: 'month', want: '2026-11-16T10:00:00.000Z' },
    { period: 'all', want: undefined },
  ])('$period', ({ period, want }) => {
    expect(sinceOf(period, now)).toBe(want);
  });
});
