import { currenciesOf, type Brand } from '@pocketbook/ui/brand';
import { Button, Field, Notice } from '@pocketbook/ui/components';
import { useId, useState, type FormEvent } from 'react';
import { Link, useNavigate, useRouteLoaderData } from 'react-router';
import type { Route } from './+types/signup';
import { ru } from '../i18n/ru.ts';
import { pageMeta } from '../meta.ts';
import { bff, usePlayer } from '../player.tsx';
import { signIn } from './signin.tsx';
import styles from '../page.module.css';

// Sign-up (MEC-WEB): POST /api/signup with a key of idempotency of the form,
// then the sign-in by POST /api/session. A 503 — a login the realm has not
// finished making — is sent again with the same key, which finishes what
// the first try started (MEC-BFF-REST, «Игрок»).
export const meta: Route.MetaFunction = ({ matches }) => pageMeta(matches, { title: ru.titles.signUp, path: '/signup', index: false });

export default function SignUp() {
  const brand = useRouteLoaderData('root')?.brand as Brand;
  const currencies = currenciesOf(brand);
  const player = usePlayer();
  const navigate = useNavigate();
  const currencyId = useId();
  const [key] = useState(() => crypto.randomUUID());
  const [fullName, setFullName] = useState('');
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [currency, setCurrency] = useState(currencies.find((c) => c.is_default === true)?.currency ?? currencies[0]?.currency ?? 'EUR');
  const [error, setError] = useState<string>();
  const [busy, setBusy] = useState(false);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (password.length < 8) {
      setError(ru.auth.short);
      return;
    }
    setBusy(true);
    const body = { brand_id: brand.brand_id, full_name: fullName, email, currency, password };
    let status = 0;
    let code = '';
    for (let attempt = 0; attempt < 5; attempt++) {
      if (attempt > 0) {
        await new Promise((resume) => setTimeout(resume, 250 * 2 ** (attempt - 1)));
      }
      const answer = await bff.request<{ code?: string }>('/signup', { method: 'POST', body, idempotencyKey: key });
      status = answer.status;
      code = answer.body?.code ?? '';
      if (status !== 503) {
        break;
      }
    }
    if (status === 201 && (await signIn(brand.brand_id, email, password)) === 200) {
      await player.reload();
      navigate('/');
      return;
    }
    setBusy(false);
    setError(code === 'EMAIL_TAKEN' || code === 'PLAYER_EXISTS' ? ru.auth.taken : ru.auth.failed);
  };

  return (
    <>
      <h1 className={styles.title}>{ru.titles.signUp}</h1>
      <form className={styles.form} onSubmit={(event) => void submit(event)}>
        {error !== undefined && <Notice kind="warning">{error}</Notice>}
        <Field label={ru.auth.fullName} name="full_name" autoComplete="name" value={fullName} onChange={setFullName} />
        <Field label={ru.auth.email} kind="email" name="email" autoComplete="email" value={email} onChange={setEmail} />
        <Field label={ru.auth.password} kind="password" name="password" autoComplete="new-password" value={password} onChange={setPassword} />
        <div className={styles.field}>
          <label htmlFor={currencyId} className={styles.second}>
            {ru.auth.currency}
          </label>
          <select id={currencyId} className={styles.select} value={currency} onChange={(event) => setCurrency(event.target.value)}>
            {currencies.map((c) => (
              <option key={c.currency} value={c.currency}>
                {c.currency}
              </option>
            ))}
          </select>
        </div>
        <Button variant="primary" type="submit" disabled={busy}>
          {ru.auth.signUp}
        </Button>
        <Link to="/signin" className={styles.link}>
          {ru.auth.toSignIn}
        </Link>
      </form>
    </>
  );
}
