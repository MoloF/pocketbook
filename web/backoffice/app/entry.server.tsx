import { prerender } from 'react-dom/static';
import { ServerRouter, type EntryContext } from 'react-router';

// The build renders index.html once, the frame the app takes over in the
// browser (SPA mode); nothing renders on a server at run time. The render
// waits for all of the page: the data React Router hands the browser to
// hydrate with is streamed into it, and a page cut short never hydrates.
export default async function handleRequest(request: Request, status: number, headers: Headers, context: EntryContext) {
  const { prelude } = await prerender(<ServerRouter context={context} url={request.url} />);
  headers.set('Content-Type', 'text/html; charset=utf-8');
  return new Response(prelude, { status, headers });
}
