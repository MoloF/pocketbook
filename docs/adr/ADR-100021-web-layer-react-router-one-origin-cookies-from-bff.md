---
class: decision
id: ADR-100021
title: "Web layer: React Router SSR site and SPA back-office, one origin per brand through a proxy, sign-in in cookies set by BFF"
status: accepted
date: "2026-12-13"
scope: [edge]
canon: MEC-WEB
---

# ADR-100021. Web layer: React Router SSR site and SPA back-office, one origin per brand through a proxy, sign-in in cookies set by BFF

## Context

Stage 11 (RM-100001) brings the web layer: the public site of the brands, which search engines must read from the server with the current line, and the back-office of the staff. The owner asked for React, SSR for the site, an SPA for the back-office, and sign-in keys kept in cookies and safe. Only BFF knows users, roles and rights (RULE-BFF-ONLY, RULE-RBAC-IN-BFF, ADR-100016); realtime-service lets a connection in by a short BFF ticket (ADR-100017). BFF counted its routes without a token by the address of the connection, which behind a proxy is one for every browser. The owner decided the questions in DEC-100161, DEC-100162, DEC-100163, DEC-100164, DEC-100171, DEC-100172, DEC-100173, DEC-100177 and DEC-100178.

## Decision

**React Router 8 in two modes.** React 19, strict TypeScript, Vite, CSS Modules on the design tokens. The site uses framework mode: SSR of the line, live and the event, prerendered static pages, hydration; its server is a plain `node:http` file with `@react-router/node`, so `/healthz`, `/metrics`, limits and a watchdog live beside it. The back-office uses SPA mode (`ssr: false`), a static build the proxy serves. A pnpm workspace in `web/` holds them, the shared `web/ui` and the end-to-end tests `web/e2e`; Node is pinned in `.nvmrc` and `engines`, and `make lint` and `make test` cover `web/`.

**The site server knows no player.** It reads no sign-in cookie, holds no token and calls only the routes of BFF that take none; it renders the public line from a catalog kept in memory. The browser loads personal data after hydration, and the odds come from a snapshot of realtime-service.

**One origin per brand through a proxy.** The nginx container `web-proxy` serves `brand-a.localhost`, `brand-b.localhost` and `bo.localhost`: `/api/` goes to BFF without the prefix, `/ws` to realtime-service, the rest to the site server or to the static back-office. There is no CORS. The proxy replaces `X-Forwarded-For` with the address of its connection; BFF trusts the header only from `BFF_TRUSTED_PROXIES` and counts the right-most address not among them. The proxy logs method, host, path without the query string, and status; its error log keeps only critical lines, since nginx quotes the request line and `/ws` carries the ticket. The upstreams are processes of the host, reached through `host.docker.internal` as Prometheus reaches them, so `make` starts them on every interface; the trusted address is `127.0.0.1` on macOS with OrbStack and, on Linux, the fixed address of the proxy in a network of its own, `WEB_PROXY_ADDR`.

**Sign-in in HttpOnly cookies set by BFF.** `POST /session`, `POST /session/refresh` and `DELETE /session` put the tokens into `__Host-pb_access` and `__Secure-pb_refresh` (HttpOnly, Secure, SameSite=Strict) and never into a body. BFF takes `Authorization` first, else the cookie. SameSite=Strict is the first line against CSRF; the second is an `Origin` from `BFF_WEB_ORIGINS` with the header `X-Pocketbook-Request: 1`, required of every cookie request but GET and HEAD and of every request of the session, or 403 `CSRF` before the right and the limits. Logout ends the session in the realm; a realm that does not answer keeps the cookies, so a repeat ends it. `POST /signin` and `POST /token/refresh` with tokens in the body stay for k6 and the tests.

**The staff signs in with a code and PKCE.** The confidential client `pocketbook-bff-staff` has the standard flow only, with PKCE S256, so BFF never sees a password of the staff; its browser flow denies a player before the password. The callback checks state and nonce from a short `SameSite=Lax` cookie and lets in only `support`, `finance` and `admin`. Any refusal after the code exchange, such as 403 to a user with no role of the staff who passed the flow, first ends that session in the realm.

**Guests.** The catalog takes an optional token, and `POST /realtime/guest-ticket` gives a ticket with no player: the line and no personal event, in at most half of the connections of an instance.

## Rejected options

- **Next.js.** Server components, its own caching layers and runtime to explain in review; the back-office as a static export or a second server.
- **Own SSR on Vite without a framework.** 6-10 hours for routes, data loading and hydration that React Router gives.
- **Tailwind.** A second naming system over the tokens, and a harder lint of raw colours.
- **Separate addresses with CORS.** Preflights in BFF, cross-site cookies with SameSite=None, CSRF held by `Origin` alone.
- **Tokens in localStorage or in JavaScript memory.** Any injected script takes them.
- **Cookies set by the site server.** A second place that knows the user, against RULE-RBAC-IN-BFF, and the whole API through Node.
- **The password of the staff through BFF.** BFF would see staff passwords; no MFA or single sign-on of Keycloak, and OAuth 2.1 drops the flow.
- **SameSite=Lax on the access token.** A navigation from another site would carry it, and one header would hold CSRF.
- **The proxy in the host network.** Services stay on the loopback, but Docker Desktop on a Mac needs its host networking switched on; the owner chose the way of Prometheus.
- **A proxy that appends to `X-Forwarded-For`.** Each forged address would get a limit of its own.
- **Trusting the whole Docker network or the subnet of the proxy on Linux.** Any container could forge the counted address, and the gateway of the subnet is the host every browser comes through, so all of them would count as one.
- **Reading the address of the proxy at every run.** A Docker call in every recipe.
- **TLS on the stand.** An own certificate authority on every machine and runner for Safari alone.

## Consequences

- The stand has an eleventh container and a network of its own; the e2e tests run in Chromium through the real proxy, locally and in the CI job `web-e2e`.
- While `make load` or `make e2e` runs, the API of BFF and the WebSocket listen on every interface and are seen from the local network of the machine.
- All browsers of the tests come from one address, so the e2e profile raises the address limit of BFF.
- Safari is not supported on the stand: `Secure` cookies on `*.localhost` work in Chromium and Firefox only.
- Refresh tokens are not rotated (DEC-100151): a stolen refresh cookie lives its term.
- The site server is a long-lived Node process, held by its own soak budgets from stage 11d.
- In kind (stage 12) the rules of the proxy become the ingress routes of the cluster.
