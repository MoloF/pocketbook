import { index, route, type RouteConfig } from '@react-router/dev/routes';

// The screens of the site (MEC-WEB-UI, «Экраны и данные») and its files for
// search engines.
export default [
  index('routes/line.tsx'),
  route('live', 'routes/live.tsx'),
  route('event/:id', 'routes/event.tsx'),
  route('bets', 'routes/bets.tsx'),
  route('signin', 'routes/signin.tsx'),
  route('signup', 'routes/signup.tsx'),
  route('profile', 'routes/profile.tsx'),
  route('deposit', 'routes/deposit.tsx'),
  route('rules', 'routes/rules.tsx'),
  route('responsible', 'routes/responsible.tsx'),
  route('robots.txt', 'routes/robots.ts'),
  route('sitemap.xml', 'routes/sitemap.ts'),
  route('*', 'routes/not-found.tsx'),
] satisfies RouteConfig;
