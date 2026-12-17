// Root works in every brand. The brand it chose lives in the address as
// ?brand=<uuid>, so a link or a reload keeps it, and every request of a
// brand route names it in brand_id. The rest of the staff has its brand in
// its token and never reads ?brand= or sends brand_id: BFF refuses that.

import { createContext, useContext } from 'react';

export const brandParam = 'brand';

// Root's chosen brand: its id, '' while it has chosen none. null for the
// rest of the staff.
const ScopeContext = createContext<string | null>(null);

export const ScopeProvider = ScopeContext.Provider;

function withParam(path: string, name: string, value: string | null): string {
  if (value === null || value === '') {
    return path;
  }
  const separator = path.includes('?') ? '&' : '?';
  return `${path}${separator}${name}=${encodeURIComponent(value)}`;
}

// scoped is a path of BFF in root's brand.
export function scoped(path: string, brandId: string | null): string {
  return withParam(path, 'brand_id', brandId);
}

// linked is a screen's address that keeps root's brand.
export function linked(to: string, brandId: string | null): string {
  return withParam(to, brandParam, brandId);
}

export function useScoped(): (path: string) => string {
  const brandId = useContext(ScopeContext);
  return (path) => scoped(path, brandId);
}

export function useLinked(): (to: string) => string {
  const brandId = useContext(ScopeContext);
  return (to) => linked(to, brandId);
}
