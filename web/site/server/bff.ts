// The calls of the server of the site to BFF: open routes only — the
// catalog and the settings of a brand — and never longer than
// SITE_BFF_TIMEOUT. The server holds no token: it asks what a guest may.

import type { Trace } from './trace.ts';

export type BffAnswer = { status: number; body: unknown };

export async function getFromBff(baseURL: string, path: string, timeout: number, trace: Trace): Promise<BffAnswer> {
  const response = await fetch(`${baseURL}${path}`, {
    headers: { accept: 'application/json', traceparent: trace.traceparent },
    signal: AbortSignal.timeout(timeout),
  });
  const text = await response.text();
  let body: unknown = null;
  try {
    body = text === '' ? null : JSON.parse(text);
  } catch {
    // 404 of the router of BFF is plain text.
  }
  return { status: response.status, body };
}
