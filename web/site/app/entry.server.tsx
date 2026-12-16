import { PassThrough } from 'node:stream';
import { createReadableStreamFromReadable } from '@react-router/node';
import { renderToPipeableStream } from 'react-dom/server';
import { ServerRouter, type EntryContext, type RouterContextProvider } from 'react-router';
import { siteContext } from './context.ts';
import { NonceContext } from './nonce.ts';

// The render of a page on the server. It waits for the whole page, not the
// first part of it: a search engine and a browser without scripts get the
// same complete HTML (MEC-WEB). Its scripts carry the nonce of the CSP of
// the answer, and a render that takes longer than SITE_RENDER_TIMEOUT is
// cut.
export default function handleRequest(
  request: Request,
  status: number,
  headers: Headers,
  routerContext: EntryContext,
  loadContext: RouterContextProvider,
) {
  if (request.method === 'HEAD') {
    return new Response(null, { status, headers });
  }
  const { nonce, renderTimeout } = loadContext.get(siteContext);
  return new Promise<Response>((resolve, reject) => {
    let timeout: NodeJS.Timeout | undefined;
    const { pipe, abort } = renderToPipeableStream(
      <NonceContext value={nonce}>
        <ServerRouter context={routerContext} url={request.url} nonce={nonce} />
      </NonceContext>,
      {
        nonce,
        onAllReady() {
          const body = new PassThrough({
            final(callback) {
              clearTimeout(timeout);
              callback();
            },
          });
          headers.set('Content-Type', 'text/html; charset=utf-8');
          headers.set('Cache-Control', 'no-store');
          pipe(body);
          resolve(new Response(createReadableStreamFromReadable(body), { status, headers }));
        },
        onShellError(error: unknown) {
          clearTimeout(timeout);
          reject(error);
        },
        onError() {
          status = 500;
        },
      },
    );
    timeout = setTimeout(abort, renderTimeout);
  });
}

// An error of a loader or of a render: one line of the JSON log of the
// server (server/log.ts), without the query of the request.
export function handleError(error: unknown, { request }: { request: Request }) {
  if (request.signal.aborted) {
    return;
  }
  const line = { time: new Date().toISOString(), level: 'error', msg: 'a page failed to render', path: new URL(request.url).pathname, error: String(error) };
  process.stdout.write(`${JSON.stringify(line)}\n`);
}
