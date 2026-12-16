import type { ReactNode } from 'react';

// The components link to pages with the link of the page's router, which
// the page hands them; a plain anchor otherwise. They know no router.
export type LinkProps = { href: string; className?: string; children: ReactNode };
export type LinkComponent = (props: LinkProps) => ReactNode;

export function PlainLink({ href, className, children }: LinkProps) {
  return (
    <a href={href} className={className}>
      {children}
    </a>
  );
}
