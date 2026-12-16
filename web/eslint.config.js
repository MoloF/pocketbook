// ESLint of the web layer (MEC-WEB). Three rules hold the code of web/ to
// the canon, and lint/fixtures.ts proves each of them on a fixture that
// breaks it:
//
//   - the server of the site reaches BFF only: no client of PostgreSQL,
//     Kafka, Redis or gRPC is imported anywhere in web/ (RULE-BFF-ONLY);
//   - money is a decimal string: parseFloat and Number( would make a binary
//     float of it (MEC-WEB-UI, «Деньги — строки»);
//   - a colour comes from the tokens only: hex and rgb() in a string of
//     code — an inline style, say — are refused as stylelint refuses them
//     in CSS (MEC-WEB-UI, «Только токены»).
//
// The parser of typescript-eslint reads TypeScript and JSX; it takes the
// TypeScript 6 of this package, the last its range accepts, while the
// packages check their types with TypeScript 7. No rule needs the types.

import tsParser from '@typescript-eslint/parser';

const bffOnly = 'The web layer reaches BFF only (RULE-BFF-ONLY): no client of PostgreSQL, Kafka, Redis or gRPC.';
const noFloat = 'Money and odds stay decimal strings: use web/ui/app/money.ts, never a float (MEC-WEB-UI).';
const tokensOnly = 'A colour comes from the tokens: use a CSS variable of tokens.css, never a hex code or an rgb function (MEC-WEB-UI).';

// A colour written in code: #abc, #abcd, #aabbcc, #aabbccdd, or rgb(,
// rgba(, hsl(, hsla(.
const colour = '/#([0-9a-fA-F]{3,4}|[0-9a-fA-F]{6}|[0-9a-fA-F]{8})\\b|\\b(rgba?|hsla?)\\(/';

// The clients the web layer may not load, in any way: PostgreSQL, Kafka,
// Redis and gRPC, the packages under their names too.
const client = '/^(pg|postgres|kafkajs|node-rdkafka|ioredis|redis|grpc|@confluentinc\\/kafka-javascript)(\\/.*)?$|^@(grpc|redis|connectrpc)\\//';

export default [
  {
    ignores: ['**/node_modules/', '**/build/', '**/.react-router/', 'lint/fixtures/', 'e2e/test-results/', 'e2e/playwright-report/', 'e2e/logs/'],
  },
  {
    files: ['**/*.{ts,tsx,js}'],
    languageOptions: {
      parser: tsParser,
      parserOptions: { ecmaFeatures: { jsx: true } },
    },
    rules: {
      'no-restricted-imports': [
        'error',
        {
          paths: ['pg', 'postgres', 'kafkajs', 'node-rdkafka', '@confluentinc/kafka-javascript', 'ioredis', 'redis', 'grpc'].map((name) => ({ name, message: bffOnly })),
          patterns: [
            {
              group: ['pg/*', 'postgres/*', 'kafkajs/*', 'node-rdkafka/*', '@confluentinc/kafka-javascript/*', 'ioredis/*', 'redis/*', 'grpc/*', '@redis/*', '@grpc/*', '@connectrpc/*'],
              message: bffOnly,
            },
          ],
        },
      ],
      'no-restricted-globals': ['error', { name: 'parseFloat', message: noFloat }],
      'no-restricted-properties': ['error', { object: 'Number', property: 'parseFloat', message: noFloat }],
      'no-restricted-syntax': [
        'error',
        { selector: "CallExpression[callee.name='Number']", message: noFloat },
        { selector: "NewExpression[callee.name='Number']", message: noFloat },
        { selector: "CallExpression[callee.object.name=/^(globalThis|window|self)$/][callee.property.name=/^(Number|parseFloat)$/]", message: noFloat },
        { selector: `ImportExpression[source.value=${client}]`, message: bffOnly },
        { selector: `CallExpression[callee.name='require'][arguments.0.value=${client}]`, message: bffOnly },
        { selector: `Literal[value=${colour}]`, message: tokensOnly },
        { selector: `TemplateElement[value.raw=${colour}]`, message: tokensOnly },
      ],
    },
  },
];
