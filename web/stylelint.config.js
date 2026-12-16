// stylelint of the web layer (MEC-WEB-UI, «Только токены»): a colour in CSS
// comes from a variable of the tokens, so hex, rgb() and its kin and the
// named colours are refused everywhere but in tokens.css, which is written
// from tokens.json. lint/fixtures.ts proves the rules on a fixture.
export default {
  ignoreFiles: ['**/node_modules/**', '**/build/**', 'ui/tokens.css', 'lint/fixtures/**', 'e2e/test-results/**', 'e2e/playwright-report/**'],
  rules: {
    'color-no-hex': true,
    'color-named': 'never',
    'function-disallowed-list': ['rgb', 'rgba', 'hsl', 'hsla'],
  },
};
