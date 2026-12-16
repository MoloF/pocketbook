import type { Route } from './+types/responsible';
import { ru } from '../i18n/ru.ts';
import { responsible } from '../i18n/pages.ts';
import { pageMeta } from '../meta.ts';
import styles from '../page.module.css';

// Responsible play: a static page, in the frame of the brand of the host.
export const meta: Route.MetaFunction = ({ matches }) => pageMeta(matches, { title: ru.titles.responsible, description: responsible[0], path: '/responsible' });

export default function Responsible() {
  return (
    <article className={styles.prose}>
      <h1 className={styles.title}>{ru.titles.responsible}</h1>
      {responsible.map((text) => (
        <p key={text}>{text}</p>
      ))}
    </article>
  );
}
