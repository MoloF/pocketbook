// Proves the rules of the lint of the web layer (MEC-WEB): every fixture in
// lint/fixtures breaks them, and a linter that accepts it guards nothing.
// Each rule has to reject exactly the number of lines written below in its
// fixture: a package dropped from a rule leaves one line accepted, a rule
// that stopped working leaves them all, and the count fails either way. Run
// by `make lint` after the lint of the code itself, which the fixtures are
// left out of.

import { ESLint } from 'eslint';
import stylelint from 'stylelint';
import config from '../stylelint.config.js';

// The rejections each fixture must get, by rule: the seventeen clients
// imports.ts loads statically, packages and paths under them, and the three
// it loads by import() and require(); the six floats of numbers.ts, globalThis.Number( and
// globalThis.parseFloat( among them; the eight colours of colours.tsx and
// those of colours.module.css. Every form of a colour the rules name —
// short, four-digit, long and eight-digit hex, rgb() and rgba(), hsl() and
// hsla() — and a package under each name of a client are in a fixture, so
// a rule that stops matching one of them changes a count.
const want: Record<string, Record<string, number>> = {
  'lint/fixtures/imports.ts': { 'no-restricted-imports': 17, 'no-restricted-syntax': 3 },
  'lint/fixtures/numbers.ts': { 'no-restricted-globals': 1, 'no-restricted-properties': 1, 'no-restricted-syntax': 4 },
  'lint/fixtures/colours.tsx': { 'no-restricted-syntax': 8 },
  'lint/fixtures/colours.module.css': { 'color-no-hex': 2, 'function-disallowed-list': 4, 'color-named': 1 },
};

const root = new URL('..', import.meta.url).pathname;
const got: Record<string, Record<string, number>> = {};
const count = (file: string, rule: string) => {
  got[file] ??= {};
  got[file][rule] = (got[file][rule] ?? 0) + 1;
};

const eslint = new ESLint({ cwd: root, ignore: false });
for (const result of await eslint.lintFiles(['lint/fixtures/*.{ts,tsx}'])) {
  for (const message of result.messages) {
    count(result.filePath.slice(root.length), message.ruleId ?? `fatal: ${message.message}`);
  }
}

const styles = await stylelint.lint({ cwd: root, files: 'lint/fixtures/*.css', config: { ...config, ignoreFiles: [] } });
for (const result of styles.results) {
  for (const warning of result.warnings) {
    count((result.source ?? '').slice(root.length), warning.rule);
  }
}

if (JSON.stringify(sorted(want)) !== JSON.stringify(sorted(got))) {
  console.error('lint: the fixtures of web/lint/fixtures were not rejected as written');
  console.error(`want ${JSON.stringify(sorted(want))}`);
  console.error(`got  ${JSON.stringify(sorted(got))}`);
  process.exit(1);
}
console.log('lint: every fixture of web/lint/fixtures is rejected by its rules');

function sorted(counts: Record<string, Record<string, number>>): [string, [string, number][]][] {
  return Object.keys(counts)
    .sort()
    .map((file) => [file, Object.entries(counts[file]).sort(([a], [b]) => a.localeCompare(b))]);
}
