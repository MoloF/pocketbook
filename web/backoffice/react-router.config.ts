import type { Config } from '@react-router/dev/config';

// The back-office is a single-page app (DEC-100161): the build writes
// index.html and its assets, and web-proxy serves them as static files.
// Nothing renders on a server at run time.
export default {
  ssr: false,
} satisfies Config;
