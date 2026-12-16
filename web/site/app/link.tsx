import type { LinkComponent } from '@pocketbook/ui/components';
import { Link } from 'react-router';

// RouterLink hands the components of the design system the link of the
// router, so a page opens without a new request of the document.
export const RouterLink: LinkComponent = ({ href, className, children }) => (
  <Link to={href} className={className}>
    {children}
  </Link>
);
