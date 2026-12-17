// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { resultOf } from './actions.tsx';
import { ru } from './i18n/ru.ts';

// What finance reads after an action: done, refused with the money
// untouched, or unknown — only an answer that never came may have moved
// money.
describe('the answer to an action', () => {
  const refused = ru.actions.refused;
  test.each([
    { status: 200, code: undefined, kind: 'info', text: 'done' },
    { status: 409, code: 'ALREADY_SETTLED_MANUALLY', kind: 'warning', text: refused.ALREADY_SETTLED_MANUALLY },
    { status: 409, code: 'BET_VOIDED', kind: 'warning', text: refused.BET_VOIDED },
    { status: 403, code: 'FORBIDDEN', kind: 'warning', text: refused.FORBIDDEN },
    { status: 404, code: 'NOT_FOUND', kind: 'warning', text: refused.NOT_FOUND },
    { status: 429, code: 'RATE_LIMITED', kind: 'warning', text: refused.RATE_LIMITED },
    { status: 400, code: 'BAD_REQUEST', kind: 'warning', text: refused.BAD_REQUEST },
    { status: 413, code: 'REQUEST_TOO_LARGE', kind: 'warning', text: refused.BAD_REQUEST },
    { status: 409, code: 'SOMETHING_NEW', kind: 'warning', text: ru.actions.unknown },
    { status: 503, code: 'UNAVAILABLE', kind: 'warning', text: ru.actions.unknown },
    { status: 504, code: 'DEADLINE_EXCEEDED', kind: 'warning', text: ru.actions.unknown },
    { status: 0, code: undefined, kind: 'warning', text: ru.actions.unknown },
  ])('$status $code', ({ status, code, kind, text }) => {
    expect(resultOf(status, code, 'done')).toEqual({ kind, text });
  });
});
