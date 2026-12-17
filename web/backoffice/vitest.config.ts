import { defineConfig } from 'vitest/config';

// The screens render in jsdom against a fake BFF.
export default defineConfig({
  test: {
    environment: 'jsdom',
    include: ['app/**/*.test.{ts,tsx}'],
  },
});
