import { defineConfig } from 'vitest/config';

// The units of the design system run in jsdom: the components render as
// in a browser, without one.
export default defineConfig({
  test: {
    environment: 'jsdom',
    include: ['app/**/*.test.{ts,tsx}'],
  },
});
