import type { Brand } from '@pocketbook/ui/brand';
import { Button, Field, Notice } from '@pocketbook/ui/components';
import { useState, type FormEvent } from 'react';
import { Link, useNavigate, useRouteLoaderData } from 'react-router';
import type { Route } from './+types/signin';
import { ru } from '../i18n/ru.ts';
import { pageMeta } from '../meta.ts';
import { bff, session, usePlayer } from '../player.tsx';
import styles from '../page.module.css';

// Sign-in (MEC-WEB, «Вход в браузере»): POST /api/session, whose answer
// sets the cookies of the session and carries no token. A realm that did
// not answer is 503, which the form sends again.
export const meta: Route.MetaFunction = ({ matches }) => pageMeta(matches, { title: ru.titles.signIn, path: '/signin', index: false });

// signIn opens the session of the player; it repeats a 503 up to four times.
export async function signIn(brandId: string, email: string, password: string): Promise<number> {
  let status = 0;
  for (let attempt = 0; attempt < 4; attempt++) {
    if (attempt > 0) {
      await new Promise((resume) => setTimeout(resume, 250 * 2 ** (attempt - 1)));
    }
    status = (await bff.request('/session', { method: 'POST', body: { brand_id: brandId, email, password } })).status;
    if (status !== 503) {
      break;
    }
  }
  if (status === 200) {
    session.opened();
  }
  return status;
}

export default function SignIn() {
  const brand = useRouteLoaderData('root')?.brand as Brand;
  const player = usePlayer();
  const navigate = useNavigate();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [error, setError] = useState<string>();
  const [busy, setBusy] = useState(false);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    setBusy(true);
    const status = await signIn(brand.brand_id, email, password);
    setBusy(false);
    if (status === 200) {
      await player.reload();
      navigate('/');
      return;
    }
    setError(status === 401 ? ru.auth.wrong : ru.auth.failed);
  };

  return (
    <>
      <h1 className={styles.title}>{ru.titles.signIn}</h1>
      <form className={styles.form} onSubmit={(event) => void submit(event)}>
        {error !== undefined && <Notice kind="warning">{error}</Notice>}
        <Field label={ru.auth.email} kind="email" name="email" autoComplete="username" value={email} onChange={setEmail} />
        <Field label={ru.auth.password} kind="password" name="password" autoComplete="current-password" value={password} onChange={setPassword} />
        <Button variant="primary" type="submit" disabled={busy}>
          {ru.auth.signIn}
        </Button>
        <Link to="/signup" className={styles.link}>
          {ru.auth.toSignUp}
        </Link>
      </form>
    </>
  );
}
