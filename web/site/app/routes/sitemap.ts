import type { Route } from './+types/sitemap';
import { siteContext } from '../context.ts';

// escapeXML writes the five characters XML gives a meaning as entities: an
// address may hold & in its query, and nothing of a host is trusted.
export function escapeXML(text: string): string {
  return text.replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&apos;' })[c] as string);
}

// sitemap.xml of the brand of the host: the pages of the line and every
// event of the catalog in memory, on the domain of the brand.
export function loader({ context }: Route.LoaderArgs) {
  const { origin, catalog } = context.get(siteContext);
  const paths = ['/', '/live', '/rules', '/responsible', ...catalog.events.map((event) => `/event/${event.event_id}`)];
  const urls = paths.map((path) => `  <url><loc>${escapeXML(`${origin}${path}`)}</loc></url>`).join('\n');
  const xml = `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls}\n</urlset>\n`;
  return new Response(xml, { headers: { 'Content-Type': 'application/xml; charset=utf-8', 'Cache-Control': 'no-store' } });
}
