// The files of the build for the browser — scripts, styles, fonts — served
// from memory: the build is small and does not change while the server
// runs, so it is read once at the start, and a path that is not in it is no
// file. Names under /assets/ carry the hash of their content and never
// change, so the browser keeps them.

import { readFileSync, readdirSync } from 'node:fs';
import { extname, join, relative, sep } from 'node:path';

export type StaticFile = { body: Buffer; type: string; immutable: boolean };

const types: Record<string, string> = {
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.woff2': 'font/woff2',
  '.svg': 'image/svg+xml',
  '.json': 'application/json',
};

export function readStaticFiles(dir: string): Map<string, StaticFile> {
  const files = new Map<string, StaticFile>();
  for (const entry of readdirSync(dir, { recursive: true, withFileTypes: true })) {
    if (!entry.isFile()) {
      continue;
    }
    const path = join(entry.parentPath, entry.name);
    const url = `/${relative(dir, path).split(sep).join('/')}`;
    const type = types[extname(path)];
    if (type !== undefined) {
      files.set(url, { body: readFileSync(path), type, immutable: url.startsWith('/assets/') });
    }
  }
  return files;
}
