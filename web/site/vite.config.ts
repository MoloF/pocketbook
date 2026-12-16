import { reactRouter } from '@react-router/dev/vite';
import { defineConfig } from 'vite';

// The build of the site: the pages for the browser in build/client, and for
// the server build/server/index.js, whose entry is server/app.ts — the
// handler of React Router with the context of the site — so the server
// (server/main.ts) and the loaders share one module of that context.
export default defineConfig({
  environments: {
    ssr: { build: { rollupOptions: { input: './server/app.ts' } } },
  },
  plugins: [reactRouter()],
});
