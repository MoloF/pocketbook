import type { Route } from './+types/robots';
import { siteContext } from '../context.ts';

// robots.txt of the brand of the host: the line, live, the events and the
// static pages are open to search engines; the API and the pages of the
// player are not.
export function loader({ context }: Route.LoaderArgs) {
  const { origin } = context.get(siteContext);
  const disallowed = ['/api/', '/ws', '/bets', '/signin', '/signup', '/profile', '/deposit'];
  const text = ['User-agent: *', ...disallowed.map((path) => `Disallow: ${path}`), 'Allow: /', `Sitemap: ${origin}/sitemap.xml`, ''].join('\n');
  return new Response(text, { headers: { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' } });
}
