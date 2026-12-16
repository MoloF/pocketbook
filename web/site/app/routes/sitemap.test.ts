// @vitest-environment node
import { expect, test } from 'vitest';
import { escapeXML } from './sitemap.ts';

test('an address in the sitemap is escaped for XML', () => {
  expect(escapeXML(`http://brand-a.localhost:8000/?a=1&b=<"x'>`)).toBe('http://brand-a.localhost:8000/?a=1&amp;b=&lt;&quot;x&apos;&gt;');
});
