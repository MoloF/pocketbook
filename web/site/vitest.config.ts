import { defineConfig } from 'vitest/config';

// The units of the site: the server, its caches and limits in Node, the
// pieces of the pages in jsdom (a file says which with
// @vitest-environment).
export default defineConfig({
  test: {
    include: ['app/**/*.test.{ts,tsx}', 'server/**/*.test.ts'],
  },
});
