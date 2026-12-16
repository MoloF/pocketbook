import type { Route } from './+types/rules';
import { ru } from '../i18n/ru.ts';
import { rules } from '../i18n/pages.ts';
import { pageMeta } from '../meta.ts';
import styles from '../page.module.css';

// The rules of bets: a static page, in the frame of the brand of the host.
export const meta: Route.MetaFunction = ({ matches }) => pageMeta(matches, { title: ru.titles.rules, description: rules[0], path: '/rules' });

export default function Rules() {
  return (
    <article className={styles.prose}>
      <h1 className={styles.title}>{ru.titles.rules}</h1>
      {rules.map((text) => (
        <p key={text}>{text}</p>
      ))}
    </article>
  );
}
