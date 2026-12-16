import { data } from 'react-router';
import type { Route } from './+types/not-found';
import { ru } from '../i18n/ru.ts';
import styles from '../page.module.css';

// A path of no page: 404 in the frame of the site, with its footer.
export function loader() {
  return data(null, { status: 404 });
}

export const meta: Route.MetaFunction = () => [{ title: ru.titles.notFound }, { name: 'robots', content: 'noindex' }];

export default function NotFound() {
  return (
    <>
      <h1 className={styles.title}>{ru.titles.notFound}</h1>
      <p className={styles.muted}>{ru.errors.notFound}</p>
    </>
  );
}
