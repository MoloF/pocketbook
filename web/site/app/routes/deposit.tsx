import { digitsOf, localeOf, type Brand } from '@pocketbook/ui/brand';
import { Button, Field, Notice } from '@pocketbook/ui/components';
import { compare, formatAmount, readAmount } from '@pocketbook/ui/money';
import { useState } from 'react';
import { Link, useRouteLoaderData } from 'react-router';
import type { Route } from './+types/deposit';
import { ru } from '../i18n/ru.ts';
import { pageMeta } from '../meta.ts';
import { bff, usePlayer, type Balance } from '../player.tsx';
import styles from '../page.module.css';

// The demo top-up (MEC-WEB): POST /api/deposits with a key of idempotency,
// which BFF has only in its dev profile. Where the site is not told so by
// SITE_DEMO_DEPOSITS there is no form. The balance changes by the answer.
export const meta: Route.MetaFunction = ({ matches }) => pageMeta(matches, { title: ru.titles.deposit, path: '/deposit', index: false });

export default function Deposit() {
  const root = useRouteLoaderData('root') as { brand: Brand; demoDeposits: boolean } | undefined;
  const player = usePlayer();
  const [amount, setAmount] = useState('100');
  const [key, setKey] = useState(() => crypto.randomUUID());
  const [message, setMessage] = useState<{ kind: 'warning' | 'info'; text: string }>();
  const [busy, setBusy] = useState(false);

  if (root === undefined || !root.demoDeposits) {
    return <p className={styles.muted}>{ru.deposit.off}</p>;
  }
  if (player.kind === 'guest') {
    return (
      <Link to="/signin" className={styles.link}>
        {ru.nav.signIn}
      </Link>
    );
  }

  const submit = async () => {
    const value = readAmount(amount);
    if (value === null || compare(value, '0') <= 0) {
      setMessage({ kind: 'warning', text: ru.deposit.enterAmount });
      return;
    }
    setBusy(true);
    const answer = await bff.request<{ balance?: Balance }>('/deposits', { method: 'POST', body: { amount: value, currency: player.currency }, idempotencyKey: key });
    setBusy(false);
    const balance = answer.body?.balance;
    if (answer.status !== 200 || balance === undefined) {
      // The same key repeats this top-up, never a second one.
      setMessage({ kind: 'warning', text: ru.profile.failed });
      return;
    }
    player.applyBalance(balance);
    setKey(crypto.randomUUID());
    const shown = formatAmount(balance.available ?? '0', balance.currency, digitsOf(root.brand, balance.currency), localeOf(root.brand));
    setMessage({ kind: 'info', text: ru.deposit.done(shown) });
  };

  return (
    <>
      <h1 className={styles.title}>{ru.titles.deposit}</h1>
      <p className={styles.muted}>{ru.deposit.note}</p>
      <section className={styles.form} aria-label={ru.titles.deposit}>
        {message !== undefined && <Notice kind={message.kind}>{message.text}</Notice>}
        <Field kind="amount" label={ru.deposit.amount(player.currency)} value={amount} onChange={setAmount} />
        <Button variant="primary" disabled={busy} onClick={() => void submit()}>
          {ru.deposit.submit}
        </Button>
      </section>
    </>
  );
}
