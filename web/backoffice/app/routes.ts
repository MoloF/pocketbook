import { index, route, type RouteConfig } from '@react-router/dev/routes';

// The screens of the back-office (MEC-WEB-UI, «Экраны и данные»).
export default [
  index('routes/overview.tsx'),
  route('bets', 'routes/bets.tsx'),
  route('bets/:id', 'routes/bet.tsx'),
  route('line', 'routes/line.tsx'),
  route('line/:id', 'routes/event.tsx'),
  route('players', 'routes/players.tsx'),
  route('entries', 'routes/entries.tsx'),
  route('brand', 'routes/brand.tsx'),
  route('*', 'routes/not-found.tsx'),
] satisfies RouteConfig;
