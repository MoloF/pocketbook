// The head of a page for search engines (MEC-WEB, «Для поисковиков»): its
// title with the name of the brand, its description and its canonical
// address on the domain of the brand. A page of the player is not indexed.

import type { Brand } from '@pocketbook/ui/brand';
import type { MetaDescriptor } from 'react-router';

type Match = { id: string; loaderData: unknown } | undefined;

export function pageMeta(matches: Match[], page: { title: string; description?: string; path: string; index?: boolean }): MetaDescriptor[] {
  const root = matches.find((match) => match?.id === 'root')?.loaderData as { brand: Brand; origin: string } | undefined;
  const meta: MetaDescriptor[] = [{ title: root === undefined ? page.title : `${page.title} — ${root.brand.name}` }];
  if (page.description !== undefined) {
    meta.push({ name: 'description', content: page.description });
  }
  if (root !== undefined) {
    meta.push({ tagName: 'link', rel: 'canonical', href: `${root.origin}${page.path}` });
  }
  if (page.index === false) {
    meta.push({ name: 'robots', content: 'noindex' });
  }
  return meta;
}
