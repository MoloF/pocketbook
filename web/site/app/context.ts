// What the server of the site hands every render (server/site.ts): the
// brand of the host, the catalog in memory, the nonce of the scripts of the
// page and its origin. Nothing in it comes from the player: the server reads
// no cookie of sign-in (MEC-WEB).

import type { Brand } from '@pocketbook/ui/brand';
import { createContext } from 'react-router';
import type { Catalog } from './catalog.ts';

export type Site = {
  brand: Brand;
  catalog: Catalog;
  nonce: string;
  // The scheme, host and port the browser sees, for canonical and the
  // sitemap: the domain of the brand.
  origin: string;
  demoDeposits: boolean;
  renderTimeout: number;
};

export const siteContext = createContext<Site>();
