// The client of BFF in the browser (MEC-WEB, «Вход в браузере»). A page
// reaches BFF at /api of its own origin; the tokens live in HttpOnly
// cookies that BFF sets, so the script never sees one. Every request sends
// X-Pocketbook-Request: 1, which BFF asks of a request by cookie, beside its
// Origin, against CSRF. On 401 the client asks POST /api/session/refresh
// once and repeats the request; when the refresh is refused too, the answer
// is the 401, and the page shows the form of sign-in.

export const pageHeader = 'X-Pocketbook-Request';

// An answer of BFF: its status and its JSON body, or null when it has none.
// A refusal is an answer too: its body has `code`, by which the page
// branches, and `message` (MEC-BFF-REST, «Коды ответа»).
export type Answer<T = unknown> = { status: number; body: T | null };

export type Problem = { code?: string; message?: string; current_odds?: string };

export type RequestOptions = {
  method?: 'GET' | 'POST' | 'PUT' | 'DELETE';
  body?: unknown;
  // The key of a request that moves money (MEC-IDEMPOTENCY): a repeat of
  // the request sends the same key and gets the answer of the first.
  idempotencyKey?: string;
  // A screen that is left aborts its reads; an aborted request answers 0.
  signal?: AbortSignal;
};

export type Client = {
  request<T>(path: string, options?: RequestOptions): Promise<Answer<T>>;
};

// What the client asks of the page about its session: whether a session
// may be there to refresh — a page that never opened one need not ask BFF
// on every 401 of a guest — and what to do when a refresh is refused.
export type Session = { mayRefresh: () => boolean; refused: () => void };

const anySession: Session = { mayRefresh: () => true, refused: () => {} };

// createClient makes a client over a fetch: the one of the browser, or a
// fake in a test. A request that gets no answer at all — the network is
// down, the connection broke — is the answer of status 0: the client never
// throws, so a form never stays busy.
export function createClient(send: typeof fetch = (input, init) => fetch(input, init), session: Session = anySession): Client {
  // One refresh at a time: the pages ask several things at once after
  // hydration, and each would otherwise refresh the same session.
  let refreshing: Promise<boolean> | null = null;

  async function once(path: string, options: RequestOptions): Promise<Response> {
    const headers: Record<string, string> = { [pageHeader]: '1' };
    if (options.body !== undefined) {
      headers['Content-Type'] = 'application/json';
    }
    if (options.idempotencyKey !== undefined) {
      headers['Idempotency-Key'] = options.idempotencyKey;
    }
    return send(`/api${path}`, {
      method: options.method ?? 'GET',
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
      credentials: 'same-origin',
      signal: options.signal,
    });
  }

  function refresh(): Promise<boolean> {
    refreshing ??= once('/session/refresh', { method: 'POST' })
      .then((response) => {
        if (response.status === 401) {
          session.refused();
        }
        return response.ok;
      })
      .catch(() => false)
      .finally(() => {
        refreshing = null;
      });
    return refreshing;
  }

  async function answer<T>(response: Response): Promise<Answer<T>> {
    const text = await response.text();
    if (text === '') {
      return { status: response.status, body: null };
    }
    try {
      return { status: response.status, body: JSON.parse(text) as T };
    } catch {
      // 404 and 405 of the router of BFF answer plain text.
      return { status: response.status, body: null };
    }
  }

  return {
    async request<T>(path: string, options: RequestOptions = {}): Promise<Answer<T>> {
      try {
        const first = await once(path, options);
        if (first.status !== 401 || path.startsWith('/session') || !session.mayRefresh()) {
          return await answer<T>(first);
        }
        if (!(await refresh())) {
          return await answer<T>(first);
        }
        return await answer<T>(await once(path, options));
      } catch {
        return { status: 0, body: null };
      }
    },
  };
}

// readAgain repeats a read that BFF refused for load — the user's limit, an
// overloaded or late BFF — or that got no answer: four tries in all, after
// pauses of 0.5, 1 and 2 s (MEC-WEB-UI, «Клиент BFF»). Only reads: a request
// that changes something is repeated by its own rules. An aborted read is
// not tried again.
export async function readAgain<T>(read: () => Promise<Answer<T>>, { signal, pause = wait }: { signal?: AbortSignal; pause?: (ms: number, signal?: AbortSignal) => Promise<unknown> } = {}): Promise<Answer<T>> {
  const aborted = () => signal?.aborted === true;
  let answer = await read();
  for (const ms of [500, 1000, 2000]) {
    if (aborted() || ![0, 429, 503, 504].includes(answer.status)) {
      break;
    }
    await pause(ms, signal);
    if (aborted()) {
      break;
    }
    answer = await read();
  }
  return answer;
}

function wait(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resume) => {
    const timer = setTimeout(resume, ms);
    signal?.addEventListener(
      'abort',
      () => {
        clearTimeout(timer);
        resume();
      },
      { once: true },
    );
  });
}
