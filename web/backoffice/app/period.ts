// The periods the bets are filtered by. The start of a period is sent to
// BFF as `from`, RFC 3339; the end is now, so no `to` is sent.

export const periods = ['today', 'week', 'month', 'all'];

const day = 24 * 60 * 60 * 1000;

// sinceOf is the start of a period, or none for all time. «Today» starts at
// midnight where the staff is.
export function sinceOf(period: string, now: Date): string | undefined {
  switch (period) {
    case 'today':
      return new Date(now.getFullYear(), now.getMonth(), now.getDate()).toISOString();
    case 'week':
      return new Date(now.getTime() - 7 * day).toISOString();
    case 'month':
      return new Date(now.getTime() - 30 * day).toISOString();
    default:
      return undefined;
  }
}
