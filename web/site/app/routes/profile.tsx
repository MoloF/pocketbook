import { readAgain } from '@pocketbook/ui/bff';
import { Button, Field, Notice } from '@pocketbook/ui/components';
import { readAmount } from '@pocketbook/ui/money';
import { useEffect, useState } from 'react';
import { Link, useNavigate } from 'react-router';
import type { Route } from './+types/profile';
import { ru } from '../i18n/ru.ts';
import { pageMeta } from '../meta.ts';
import { bff, usePlayer } from '../player.tsx';
import styles from '../page.module.css';

// The profile of the player (MEC-WEB): GET /api/me after hydration, read
// again while BFF refuses it for load (MEC-WEB-UI, «Клиент BFF»), the daily
// limit of stakes by PUT /api/me/limits, the stub of KYC by POST
// /api/me/kyc, the sign-out by DELETE /api/session and the erasure of the
// account by DELETE /api/me.
export const meta: Route.MetaFunction = ({ matches }) => pageMeta(matches, { title: ru.titles.profile, path: '/profile', index: false });

type Profile = { full_name?: string; email?: string; currency?: string; limits?: { daily_stake?: string }; kyc_status?: string };

// What the page has of the profile. The tiles and the forms wait for it: a
// field shown before it would let the player type a limit that its answer
// then replaces.
type ProfileState = { kind: 'loading' } | { kind: 'failed' } | { kind: 'ready'; profile: Profile };

export default function ProfilePage() {
  const player = usePlayer();
  const navigate = useNavigate();
  const [read, setRead] = useState<{ playerId: string; state: ProfileState } | null>(null);
  const [limit, setLimit] = useState('');
  const [documentNumber, setDocumentNumber] = useState('');
  const [message, setMessage] = useState<{ kind: 'warning' | 'info'; text: string }>();

  // The profile is read for the player the page has now, by its id: a
  // sign-out and a sign-in in another tab change it, and nothing read for
  // the one before is shown. A player PlayerProvider could not name has the
  // empty id, and its profile is read all the same.
  const playerId = player.kind === 'player' ? (player.id ?? '') : null;
  const state: ProfileState = read !== null && read.playerId === playerId ? read.state : { kind: 'loading' };

  useEffect(() => {
    if (playerId === null) {
      return;
    }
    const controller = new AbortController();
    const { signal } = controller;
    void readAgain(() => bff.request<{ profile?: Profile }>('/me', { signal }), { signal }).then((answer) => {
      if (signal.aborted) {
        return;
      }
      const profile = answer.body?.profile;
      if (answer.status !== 200 || profile === undefined) {
        setRead({ playerId, state: { kind: 'failed' } });
        return;
      }
      setLimit(profile.limits?.daily_stake ?? '');
      setRead({ playerId, state: { kind: 'ready', profile } });
    });
    return () => controller.abort();
  }, [playerId]);

  if (player.kind === 'guest') {
    return (
      <Link to="/signin" className={styles.link}>
        {ru.nav.signIn}
      </Link>
    );
  }

  const failed = () => setMessage({ kind: 'warning', text: ru.profile.failed });

  const saveLimit = async () => {
    const amount = readAmount(limit);
    if (amount === null) {
      setMessage({ kind: 'warning', text: ru.profile.enterLimit });
      return;
    }
    const answer = await bff.request('/me/limits', { method: 'PUT', body: { daily_stake: amount } });
    if (answer.status === 200) {
      setMessage({ kind: 'info', text: ru.profile.limitSaved });
    } else {
      failed();
    }
  };

  const sendKyc = async () => {
    const answer = await bff.request<{ kyc_status?: string }>('/me/kyc', { method: 'POST', body: { document_number: documentNumber } });
    if (answer.status === 200) {
      setRead((before) => {
        if (before?.state.kind !== 'ready') {
          return before;
        }
        return { ...before, state: { kind: 'ready', profile: { ...before.state.profile, kyc_status: answer.body?.kyc_status } } };
      });
      setDocumentNumber('');
    } else {
      failed();
    }
  };

  const signOut = async () => {
    const answer = await bff.request('/session', { method: 'DELETE' });
    if (answer.status === 204) {
      player.signedOut();
      navigate('/');
    } else {
      failed();
    }
  };

  const erase = async () => {
    if (!window.confirm(ru.profile.eraseConfirm)) {
      return;
    }
    const answer = await bff.request('/me', { method: 'DELETE' });
    if (answer.status === 204) {
      await bff.request('/session', { method: 'DELETE' });
      player.signedOut();
      navigate('/');
    } else {
      failed();
    }
  };

  return (
    <>
      <h1 className={styles.title}>{ru.titles.profile}</h1>
      {message !== undefined && <Notice kind={message.kind}>{message.text}</Notice>}
      {state.kind === 'loading' && <p className={styles.muted}>{ru.profile.loading}</p>}
      {state.kind === 'failed' && <Notice kind="warning">{ru.profile.loadFailed}</Notice>}
      {state.kind === 'ready' && (
        <>
          <div className={styles.tiles}>
            <div className={styles.tile}>
              <span>{ru.profile.name}</span>
              <span>{state.profile.full_name}</span>
            </div>
            <div className={styles.tile}>
              <span>{ru.profile.email}</span>
              <span>{state.profile.email}</span>
            </div>
            <div className={styles.tile}>
              <span>{ru.profile.kycStatus}</span>
              <span>{state.profile.kyc_status}</span>
            </div>
          </div>
          <section className={styles.form} aria-label={ru.profile.limits}>
            <Field kind="amount" label={ru.profile.limitLabel(state.profile.currency ?? player.currency)} value={limit} onChange={setLimit} />
            <Button variant="primary" onClick={() => void saveLimit()}>
              {ru.profile.saveLimit}
            </Button>
          </section>
          <section className={styles.form} aria-label={ru.profile.kyc}>
            <Field label={ru.profile.document} value={documentNumber} onChange={setDocumentNumber} />
            <Button onClick={() => void sendKyc()}>{ru.profile.sendKyc}</Button>
          </section>
        </>
      )}
      <div className={styles.actions}>
        <Button onClick={() => void signOut()}>{ru.profile.signOut}</Button>
        <Button onClick={() => void erase()}>{ru.profile.erase}</Button>
      </div>
    </>
  );
}
