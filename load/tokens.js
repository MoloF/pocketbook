// When the users of load/healthz.js renew their tokens, and how long they
// wait before repeating a request BFF answered 503. Nothing here needs k6,
// so load/soak's tests run the same functions under Node.

// firstRenewal is when a token issued at issuedAt and expiring at expiresAt
// is first renewed, in milliseconds since the epoch: a point of its life up
// to renewBefore ahead of expiry, chosen by draw, a number from 0 up to 1.
// Each virtual user keeps its own copy of the tokens setup signs in at one
// moment. Renewed all at renewBefore ahead of expiry, every copy reached
// POST /token/refresh within seconds, and BFF answered hundreds of them 503:
// their Keycloak calls did not fit BFF_KEYCLOAK_TIMEOUT, the wait for one of
// BFF's two connections included, or BFF's limit on token-free routes was
// full. Drawn apart, the renewals come at a steady rate, as those of clients
// that did not sign in together do.
export function firstRenewal(issuedAt, expiresAt, renewBefore, draw) {
  return issuedAt + draw * Math.max(expiresAt - renewBefore - issuedAt, 0);
}

// retryPause is how long a client waits before its repeat-th repeat of a
// request BFF answered 503, in milliseconds: first before the first repeat,
// twice as long before each next one, at most ceiling.
export function retryPause(repeat, first, ceiling) {
  return Math.min(first * 2 ** (repeat - 1), ceiling);
}
