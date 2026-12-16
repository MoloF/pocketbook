// The part of the server that the build of the site bundles with the pages
// (vite.config.ts): React Router's handler of the build, and the context
// every render gets. It is one module with the loaders, so the key of the
// context is the one they read. server/main.ts imports it from the build.

import { createRequestHandler, RouterContextProvider } from 'react-router';
// The build of React Router provides this module.
import * as build from 'virtual:react-router/server-build';
import { siteContext, type Site } from '../app/context.ts';

const handle = createRequestHandler(build, 'production');

export function render(request: Request, site: Site): Promise<Response> {
  const context = new RouterContextProvider();
  context.set(siteContext, site);
  return handle(request, context);
}
