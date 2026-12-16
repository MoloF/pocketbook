// @vitest-environment node
import { readFileSync } from 'node:fs';
import { expect, test } from 'vitest';
import { tokensCSS } from '../scripts/tokens.ts';

// tokens.css is written from tokens.json; a change of one without the other
// fails here. `pnpm --dir web/ui run tokens` writes it again.
test('tokens.css is what tokens.json gives', () => {
  const read = (name: string) => readFileSync(new URL(`../${name}`, import.meta.url), 'utf8');
  expect(read('tokens.css')).toBe(tokensCSS(JSON.parse(read('tokens.json'))));
});
