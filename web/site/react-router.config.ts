import type { Config } from '@react-router/dev/config';

// The site renders on the server (DEC-100161). Its static pages — the rules
// of bets and responsible play — have no loader of their own and render
// from the brand of the host like every page: a page built ahead of time
// would know no brand.
export default {
  ssr: true,
} satisfies Config;
