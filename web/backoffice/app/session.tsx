// The back-office's staff session. BFF opens it at /api/staff/callback
// and keeps it in HttpOnly cookies, so the page learns the role and the
// brand from GET /session and the brand's settings from GET /admin/brand.

import { createClient, readAgain, type Answer } from '@pocketbook/ui/bff';
import type { Brand } from '@pocketbook/ui/brand';
import { createContext, useCallback, useContext, useEffect, useState } from 'react';

const refusedListeners = new Set<() => void>();

// Every staff session comes from the callback, so any 401 is worth one
// refresh. A refused refresh ends the session on every screen at once.
export const bff = createClient(undefined, {
  mayRefresh: () => true,
  refused: () => refusedListeners.forEach((listener) => listener()),
});

// root is the staff of every brand: it picks the brand on screen.
export type Role = 'root' | 'admin' | 'finance' | 'support';

// The strongest role first, as BFF ranks them.
const ranked: Role[] = ['root', 'admin', 'finance', 'support'];

export function staffRole(roles: string[]): Role | undefined {
  return ranked.find((role) => roles.includes(role));
}

// What a role may do. BFF holds the same rights and has the last word: the
// screen only leaves out the buttons a role would get 403 for.
export const may = {
  settle: (role: Role) => role !== 'support',
  void: (role: Role) => role !== 'support',
  editBrand: (role: Role) => role === 'admin' || role === 'root',
};

export type Staff = {
  role: Role;
  brand: Brand;
  // brandChanged tells the session the brand's settings were saved or read
  // again: the staff's session keeps them, root's reads them anew.
  brandChanged: (brand: Brand) => void;
  signOut: () => Promise<boolean>;
};

export type SessionState =
  | { kind: 'loading' }
  | { kind: 'signed-out' }
  | { kind: 'not-staff' }
  | { kind: 'failed' }
  | { kind: 'staff'; role: Role; brand: Brand }
  // Root's token has no brand: the brand comes from the address.
  | { kind: 'root' };

const SessionContext = createContext<Staff | null>(null);

export function useStaff(): Staff {
  const staff = useContext(SessionContext);
  if (staff === null) {
    throw new Error('useStaff is used outside of a staff session');
  }
  return staff;
}

export const StaffProvider = SessionContext;

type SessionAnswer = { brand_id: string; roles?: string[] };

// readSession asks BFF who is signed in. The access cookie lives as long as
// a staff token, the refresh cookie far longer: a tab opened later may have
// only the refresh cookie, and one refresh brings the session back. The
// client refreshes no /session* path by itself. Only a refused refresh, 401,
// means signing in again; a realm or BFF that does not answer would refuse
// a sign-in too, so its status goes through.
async function readSession(signal: AbortSignal): Promise<Answer<SessionAnswer>> {
  const read = () => readAgain(() => bff.request<SessionAnswer>('/session', { signal }), { signal });
  const first = await read();
  if (first.status !== 401) {
    return first;
  }
  const refreshed = await bff.request('/session/refresh', { method: 'POST', signal });
  if (refreshed.status === 200) {
    return read();
  }
  return refreshed.status === 401 ? first : { status: refreshed.status, body: null };
}

export type Session = {
  state: SessionState;
  retry: () => void;
  signOut: () => Promise<boolean>;
  setBrand: (brand: Brand) => void;
};

export function useSession(): Session {
  const [state, setState] = useState<SessionState>({ kind: 'loading' });
  const [round, setRound] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    void (async () => {
      const session = await readSession(signal);
      if (signal.aborted) {
        return;
      }
      if (session.status === 401) {
        setState({ kind: 'signed-out' });
        return;
      }
      if (session.status !== 200 || session.body === null) {
        setState({ kind: 'failed' });
        return;
      }
      const role = staffRole(session.body.roles ?? []);
      if (role === undefined) {
        setState({ kind: 'not-staff' });
        return;
      }
      if (role === 'root') {
        setState({ kind: 'root' });
        return;
      }
      // Without its settings the brand still has an id; money then takes
      // two digits and the ru-RU format.
      const settings = await readAgain(() => bff.request<Brand>('/admin/brand', { signal }), { signal });
      if (!signal.aborted) {
        setState({ kind: 'staff', role, brand: settings.status === 200 && settings.body !== null ? settings.body : { brand_id: session.body.brand_id } });
      }
    })();
    return () => controller.abort();
  }, [round]);

  useEffect(() => {
    const signedOut = () => setState({ kind: 'signed-out' });
    refusedListeners.add(signedOut);
    return () => {
      refusedListeners.delete(signedOut);
    };
  }, []);

  const signOut = useCallback(async () => {
    const answer = await bff.request('/session', { method: 'DELETE' });
    if (answer.status !== 204 && answer.status !== 401) {
      return false;
    }
    setState({ kind: 'signed-out' });
    return true;
  }, []);

  const setBrand = useCallback((brand: Brand) => setState((was) => (was.kind === 'staff' ? { ...was, brand } : was)), []);
  const retry = useCallback(() => setRound((n) => n + 1), []);
  return { state, retry, signOut, setBrand };
}
