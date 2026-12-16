// The log of the server of the site: one JSON object per line on stdout,
// as the services of the core write theirs (RULE-OBSERVABILITY-FIRST), with
// the trace of the request when there is one. Cookies, tokens, tickets and
// query strings never get here: the server reads none of them (MEC-PII).

type Level = 'info' | 'warn' | 'error';

export type Fields = Record<string, string | number | boolean | undefined>;

export function log(level: Level, msg: string, fields: Fields = {}): void {
  process.stdout.write(`${JSON.stringify({ time: new Date().toISOString(), level, msg, ...fields })}\n`);
}
