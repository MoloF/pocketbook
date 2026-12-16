// The trace of a request of the site: a W3C trace id, which the log lines
// of the request carry as trace_id and which BFF continues from the header
// traceparent of the calls the request makes (RULE-OBSERVABILITY-FIRST).

import { randomBytes } from 'node:crypto';

export type Trace = { traceId: string; traceparent: string };

export function newTrace(): Trace {
  const traceId = randomBytes(16).toString('hex');
  return { traceId, traceparent: `00-${traceId}-${randomBytes(8).toString('hex')}-01` };
}
