// Writes tokens.css from tokens.json of the design system to stdout:
// `pnpm --dir web/ui run tokens`. tokens.json is the one place a colour, a
// size or a font is written; every component reads them as CSS variables,
// and a test (app/tokens.test.ts) fails when tokens.css is not what this
// script writes from tokens.json now.
//
// A theme of a brand changes only the colours that have a value per theme:
// `data-theme` on <html> picks the column (MEC-WEB). The rest — signals, the
// palette `bo-*` of the back-office, spacing, radii, the shadow, sizes and
// type — is the same for every brand.

import { readFileSync } from 'node:fs';

type Colour = { name: string; value: string | Record<string, string> };
type Token = { name: string; value: string };
type TypeStyle = { name: string; fontSize: string; lineHeight: number; fontWeight: number };
type Tokens = {
  color: { themes: { id: string }[]; tokens: Colour[] };
  type: { families: Record<string, string>; groups: { family: string; styles: TypeStyle[] }[] };
  spacing: { tokens: Token[] };
  radius: { tokens: Token[] };
  shadow: { tokens: Token[] };
  size: { tokens: Token[] };
};

export function tokensCSS(tokens: Tokens): string {
  const lines: string[] = ['/* Written from tokens.json by scripts/tokens.ts: do not edit by hand. */', ''];

  // The first theme is the default one, for a page that names none.
  const [first, ...rest] = tokens.color.themes;
  for (const theme of [first, ...rest]) {
    const selector = theme === first ? `:root,\n[data-theme='${theme.id}']` : `[data-theme='${theme.id}']`;
    lines.push(`${selector} {`);
    for (const colour of tokens.color.tokens) {
      if (typeof colour.value !== 'string') {
        lines.push(`  --${colour.name}: ${colour.value[theme.id]};`);
      }
    }
    lines.push('}', '');
  }

  lines.push(':root {');
  for (const colour of tokens.color.tokens) {
    if (typeof colour.value === 'string') {
      lines.push(`  --${colour.name}: ${colour.value};`);
    }
  }
  for (const group of [tokens.spacing, tokens.radius, tokens.shadow, tokens.size]) {
    for (const token of group.tokens) {
      lines.push(`  --${token.name}: ${token.value};`);
    }
  }
  for (const [name, family] of Object.entries(tokens.type.families)) {
    lines.push(`  --font-${name}: ${family};`);
  }
  // A style of type is one value of the shorthand `font`: weight, size,
  // line height and family, so a component writes `font: var(--type-body)`.
  for (const group of tokens.type.groups) {
    for (const style of group.styles) {
      lines.push(`  --type-${style.name}: ${style.fontWeight} ${style.fontSize}/${style.lineHeight} var(--font-${group.family});`);
    }
  }
  lines.push('}', '');
  return lines.join('\n');
}

if (import.meta.main) {
  const tokens = JSON.parse(readFileSync(new URL('../tokens.json', import.meta.url), 'utf8')) as Tokens;
  process.stdout.write(tokensCSS(tokens));
}
