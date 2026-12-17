// @vitest-environment node
import { describe, expect, test } from 'vitest';
import { saveOutcome } from './brand-form.ts';
import { ru } from './i18n/ru.ts';

describe('the answer to a brand save', () => {
  const refused = ru.brand.refused;
  test.each([
    { status: 409, code: 'STALE_VERSION', text: refused.STALE_VERSION, reread: true },
    { status: 409, code: 'DOMAIN_TAKEN', text: refused.DOMAIN_TAKEN, reread: false },
    { status: 400, code: 'BAD_REQUEST', text: refused.BAD_REQUEST, reread: false },
    { status: 413, code: 'REQUEST_TOO_LARGE', text: refused.BAD_REQUEST, reread: false },
    { status: 403, code: 'FORBIDDEN', text: refused.FORBIDDEN, reread: false },
    { status: 429, code: 'RATE_LIMITED', text: refused.RATE_LIMITED, reread: false },
    // No answer, or BFF failed: the settings may be saved, so they are read.
    { status: 0, code: undefined, text: ru.brand.unknown, reread: true },
    { status: 503, code: 'UNAVAILABLE', text: ru.brand.unknown, reread: true },
  ])('$status $code', ({ status, code, text, reread }) => {
    expect(saveOutcome(status, code)).toEqual({ text, reread });
  });
});
