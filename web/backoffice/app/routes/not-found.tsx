import { Link } from 'react-router';
import { ru } from '../i18n/ru.ts';
import { useLinked } from '../scope.ts';
import styles from '../backoffice.module.css';

export const meta = () => [{ title: ru.title(ru.notFound.title) }];

export default function NotFound() {
  const linked = useLinked();
  return (
    <>
      <h1 className={styles.title}>{ru.notFound.title}</h1>
      <p className={styles.muted}>{ru.notFound.text}</p>
      <Link to={linked('/')} className={styles.cellLink}>
        {ru.notFound.home}
      </Link>
    </>
  );
}
