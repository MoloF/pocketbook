# Pocketbook

A bet acceptance and settlement core in Go. The project rests on one rule: money and
events are neither lost nor duplicated, whatever fails.

Stages 1–11 are done, stage 12 is in progress, and stage 13 is next (see
[Stages](#stages)).

## Architecture

Pocketbook is seven Go services in one module, a web layer in `web/` and shared blocks in
`pkg/`. `bff`, `wallet`, `settlement`, `line`, `player` and `feed-simulator` form the
core. `realtime` is the outer contour: the core neither calls it nor waits for it. The
services share one PostgreSQL instance, and each has its own schema and role.

The guarantees come from six mechanisms that work only together: a double-entry ledger,
a transactional outbox, idempotency keys with a consumer inbox, bet status as a
projection of latches, Kafka as the log, and observability with PII isolation.

### Services and flows

```mermaid
flowchart TB
    browser(["Browser"])

    subgraph web["Web layer"]
        proxy["web-proxy<br/>one origin per brand"]
        site["Site server<br/>React SSR"]
        backoffice["Back-office<br/>React SPA"]
    end

    subgraph core["Core"]
        feed["feed-simulator"]
        line["line-service"]
        bff["BFF<br/>REST, cookies, RBAC"]
        player["player-service<br/>personal data"]
        wallet["wallet-service<br/>bets and ledger"]
        settlement["settlement-service"]
    end

    subgraph outer["Outer contour"]
        realtime["realtime-service<br/>WebSocket"]
    end

    subgraph infra["Infrastructure"]
        keycloak["Keycloak"]
        redis[("Redis")]
        pgbouncer["PgBouncer<br/>transaction mode"]
        postgres[("PostgreSQL<br/>schema per service")]
    end

    browser -->|"pages, /api, /ws"| proxy
    proxy -->|"pages"| site
    proxy -->|"static files"| backoffice
    proxy -->|"/api: REST + cookies"| bff
    site -->|"REST, open routes"| bff
    proxy -->|"/ws: WebSocket + ticket"| realtime

    bff -->|"gRPC Register, Erase, ..."| player
    bff -->|"gRPC PlaceBet, VoidBet, ..."| wallet
    bff -->|"keys, sign-in, logins"| keycloak
    bff -->|"catalog, rate limits"| redis

    player --> pgbouncer
    wallet --> pgbouncer
    settlement --> pgbouncer
    pgbouncer --> postgres

    feed -.->|"feed.odds, feed.results, feed.events"| line
    feed -.->|"feed.results"| settlement
    line -->|"catalog"| redis
    line -.->|"line.odds"| wallet
    line -.->|"line.odds"| realtime
    player -.->|"player.events"| wallet
    wallet -.->|"bet.events"| settlement
    settlement -.->|"settlement.events"| wallet
    wallet -.->|"bet.events, wallet.events"| realtime
```

Solid arrows are requests: HTTP, gRPC and connections to the stores. Dotted arrows are
Kafka topics, from the service that writes a topic to the services that read it.

- **BFF is the only door for requests.** web-proxy gives each brand and the back-office
  one origin: `/api/` goes to BFF, `/ws` to realtime-service, pages to the site server,
  and the back-office is static files. realtime-service only pushes events and takes
  subscription commands; every action goes to BFF. BFF checks the token, the role and
  the player's rate limit. It holds no business rule, no balance cache and no Kafka
  client. The browser keeps its tokens in HttpOnly cookies that BFF sets. The site server
  holds no token and calls only BFF's open routes.
- **A bet is one transaction.** BFF calls `PlaceBet` on wallet-service over gRPC, in the
  same trace as the REST request. wallet-service checks the bet against its in-memory
  line copy and its player projection. Then it writes the idempotency key, the bet, the
  stake's hold and the events `BetAccepted` and `BalanceChanged` in one transaction.
  Kafka starts after the answer: the outbox relay sends the events.
- **Domain services never call each other.** gRPC comes only from BFF; everything else
  travels as Kafka events, and each reader keeps the projection it needs.
- **The line.** feed-simulator publishes a reproducible feed: odds, results and match
  descriptions. line-service keeps the line in memory, writes every change to
  `line.odds`, and syncs the catalog to Redis, where BFF reads it.
- **Settlement.** settlement-service reads results from `feed.results` and accepted bets
  from `bet.events`, and writes `BetSettled` to `settlement.events`. wallet-service moves
  only the difference to what a bet has already paid, so a corrected result or a late
  event changes neither the status nor the money.
- **Personal data stays in player-service**, each field sealed with the player's own
  key. `PlayerUpdated` carries none of it. An erasure destroys the key; the bets and the
  ledger keep the player by its id. Keycloak holds only a login named by the
  `player_id`.
- **realtime-service** pushes the line and a player's own bet and balance events over
  WebSocket. A client enters with a ticket that BFF signs and realtime-service checks with
  the key they share (`pkg/ticket`). It has no database, no Redis and no gRPC.
- **Stores.** wallet-service, settlement-service and player-service reach PostgreSQL
  through PgBouncer in transaction mode. Every role has its own connection limits on
  every layer, and the migrations go to PostgreSQL directly. A service queries only its
  own schemas: `wallet` and `bet`, `settlement`, `player`. One Redis serves BFF and
  line-service, each as its own ACL user. BFF checks a token by Keycloak's keys held in
  memory, without a call to Keycloak.

### Layers inside a service

A service has the layers it needs and no more (ADR-100025). Its root package,
`internal/<service>`, holds the configuration and assembles the parts;
`cmd/<service>/main.go` is one call to `svc.Main`.

```mermaid
flowchart TB
    main["cmd/#lt;service#gt;<br/>main calls svc.Main"]

    subgraph service["internal/#lt;service#gt;"]
        root["Root<br/>config, wiring, Run"]
        transport["Transport<br/>grpcapi, httpapi,<br/>wsapi, events"]
        app["Scenarios<br/>app, or hub<br/>in realtime"]
        store["Store and adapters<br/>sqlc queries,<br/>Redis, Keycloak"]
        domain["Domain<br/>types and rules"]
    end

    pkg["pkg/<br/>shared blocks"]
    clients(["pgx, franz-go,<br/>grpc, net/http,<br/>go-redis"])
    database(["pgx, store,<br/>sqlc packages"])

    main --> root
    root --> transport
    transport --> app
    transport --> domain
    app --> store
    app --> domain
    store --> domain
    service -->|"any layer"| pkg

    domain --x|"domain-no-clients"| clients
    transport --x|"transport-no-database"| database
```

An arrow is an import; the root also imports every layer it wires, and the diagram
leaves those arrows out. Every arrow exists in the code, so an import against one closes
a cycle, and Go refuses to compile it. Two imports compile and still break a layer;
depguard rejects them in `make lint` (crossed arrows). `domain-no-clients` keeps pgx,
franz-go, grpc, net/http and go-redis out of a domain package. `transport-no-database`
keeps pgx and the store's queries out of the transport: it reaches the database only
through a scenario. Each rule has a fixture in `testdata/boundaries` that it must
reject. A third rule, `pkg-no-internal`, keeps `pkg/` from importing a service.

| Service | Transport | Scenarios | Domain | Store and adapters |
| --- | --- | --- | --- | --- |
| wallet-service | `grpcapi`, `events` | `app` | `betting` | `store`; `ledger`, the money module |
| player-service | `grpcapi` | `app` | `profile` | `store` |
| settlement-service | `events` | `app` | `settle` | `store` |
| line-service | `events` | `app` | `line` | `catalog`, in Redis |
| realtime-service | `wsapi`, `events` | `hub` | `line`, `personal` | none: no database |
| feed-simulator | none | none: the root runs the publisher | `scenario` | none |
| BFF | `httpapi` | none | `access` | `realm` (Keycloak), `catalog`, `ratelimit` and `redisclient` (Redis), `grpcclient` |

A package appears where there is something to separate. BFF is transport by nature: its
handlers call the adapters directly. `internal/wallet/ledger` is the money module: its
rules and its own SQL run in the caller's transaction, and it imports neither `betting`
nor `store` (`ledger-no-betting`). The hot path stays one transaction (ADR-100012): a
function is split into steps, the transaction is not.

### Shared blocks in `pkg/`

A mechanism or a piece of process plumbing is written once, here. Services keep their
configuration, their projections, the fate of a message they cannot read and their
domain rules (MEC-PACKAGES).

| Block | Contract | Used by |
| --- | --- | --- |
| `pkg/svc` | `Main` reads the config from the environment, validates it, traps SIGINT and SIGTERM and returns the exit code. `Serve` serves `/healthz` and `/metrics`, runs the servers and the background, and stops them in one order: requests, background, resources, telemetry. | All seven services. realtime-service takes `Main`, `Listen` and `AdminHandler` and runs its staged stop itself. |
| `pkg/pgpool` | A PostgreSQL pool with an explicit limit, one ping at the start, a close that a hung database cannot hold up, and the `db_pool_*` metrics. A connection string never reaches an error. | wallet-service, settlement-service, player-service, `load/soak`. Denied to BFF and realtime-service. |
| `pkg/grpcx` | A gRPC server whose interceptor gives every call its server span, a default deadline, one log line and panic recovery. Health answers `NOT_SERVING` until the service is ready and from the start of its stop. `Refusal` and `Reason` carry a refusal's reason in `ErrorInfo`. | wallet-service and player-service; BFF reads `Reason`. Denied to settlement-service and realtime-service. |
| `pkg/kafkax` | `Producer` sends a batch in order within the caller's deadline. `Consumer` hands events to typed handlers on workers that keep each key's order, with a bounded queue in front of every worker, retries in place and dead-letter topics. `Reader` reads topics in a group of its own without commits, from the start or from the ends. `Turns` lets at most n pieces of work use the database at once; the rest wait for a turn, not for a pool connection. | Producer: the five services that write events. Consumer: wallet-service, settlement-service, line-service. Reader: wallet-service, line-service, realtime-service. Turns: wallet-service, settlement-service, player-service. `bin/dlq` lists and replays dead letters. |
| `pkg/obs` | JSON logs that carry the trace and mask personal data, Prometheus metrics, OpenTelemetry traces, and a watchdog for work that hangs. `Watchdog.Every` runs a ticker loop with a deadline per pass. `obstest` checks a service's metric names against its list. | All seven services. `Watchdog.Every`: wallet-service, line-service, BFF, feed-simulator. |
| `pkg/outbox` | `Add` writes an event into `outbox_events` in the caller's transaction: the two commit together or not at all. A `Relay` sends pending events to Kafka in order under a lease and marks only what Kafka confirmed. Owns its tables and migrations; `outboxtest` is its contract as tests. | wallet-service, settlement-service, player-service |
| `pkg/inbox` | `Record`, a handler's first statement, puts the `event_id` into `inbox` in the handler's transaction; the primary key lets each event in once per consumer. Owns its table; `inboxtest` is its contract as tests. | wallet-service, settlement-service |
| `pkg/idem` | An API's idempotency keys in `idempotency_keys`: the key, its request hash and the stored answer, written in the request's transaction. A busy key waits at most `Wait`, then `ErrBusy`; the same key with another request is `ErrKeyReused`; `Cleanup` deletes expired keys in batches. Owns its table; `idemtest` is its contract as tests. | wallet-service |
| `pkg/latch` | A status as a projection of latches: `Status` takes the first set latch by priority, `Transition` sets one with a conditional `UPDATE` that changes no row when the latch, or one that forbids it, is set. | wallet-service, for the bet status |
| `pkg/pgcheck` | The start check of a package with tables: they lie in the role's schema, and that is not `public`. | `pkg/outbox`, `pkg/inbox`, `pkg/idem` |
| `pkg/pagetoken` | A page cursor as an opaque string, by time and id or by id alone. A string it did not make is `ErrToken`. | wallet-service, player-service |
| `pkg/money` | `Amount`, the exact decimal every sum of money goes through. It is never built from a float nor turned into one; `MulTrunc` is the one function that drops digits. | wallet-service, settlement-service, line-service, realtime-service, player-service, `load/soak` |
| `pkg/pii` | Keys derived from two secrets, a data key per player wrapped by the master key, fields sealed with AES-256-GCM, the email's blind index, `String`, which prints `***`, and `ReplaceAttr`, which masks personal attributes in logs. | player-service; BFF holds request bodies as `pii.String`; `pkg/obs` masks with it |
| `pkg/ticket` | The realtime-service ticket `v1.<payload>.<signature>`: player, brand, 30 s of life, HMAC-SHA256 under a shared key. A ticket without a player is a brand guest's. | BFF signs, realtime-service checks |
| `pkg/standtest` | PostgreSQL behind PgBouncer, Kafka and Redis in containers, with the stand's images and settings; a database and topics per test; `NewPool` and `Eventually`; static checks of the stand's limits. | Tests only |

### Decisions and the code style

The rules behind the diagrams are MEC-ARCH-RULES,
[`docs/spec/architecture/rules.md`](docs/spec/architecture/rules.md), in Russian. Each
fixed decision has an ADR in [`docs/adr`](docs/adr). The ones that shape the
architecture:

- [ADR-100025](docs/adr/ADR-100025-code-structure-service-layers-process-plumbing-in-pkg.md):
  layers inside a service, process plumbing in `pkg/`.
- [ADR-001](docs/adr/ADR-001-stability-soak-policy.md): stability first; soak runs, a
  robust memory slope and loop watchdogs.
- [ADR-100001](docs/adr/ADR-100001-shared-code-one-go-module.md): one Go module,
  mechanisms in `pkg/`, import boundaries held by the linter.
- [ADR-100009](docs/adr/ADR-100009-service-communication-kafka-events-only.md): services
  talk only through Kafka events.
- [ADR-100012](docs/adr/ADR-100012-hot-path-one-service-one-transaction.md): one service
  accepts a bet in one transaction.
- [ADR-100008](docs/adr/ADR-100008-event-delivery-outbox-inbox-own-relay.md): a
  transactional outbox and inbox, with a relay of our own.
- [ADR-100005](docs/adr/ADR-100005-typed-contracts-protobuf-buf.md): typed contracts in
  Protobuf, checked by buf; fields are only added.
- [ADR-100006](docs/adr/ADR-100006-money-numeric-double-entry.md): money in
  `numeric(36,18)`, double entry, entries only added.
- [ADR-100013](docs/adr/ADR-100013-bet-status-latches-status-column-projection.md): bet
  status as a projection of latches.
- [ADR-100007](docs/adr/ADR-100007-data-one-postgresql-schema-role-per-service.md) and
  [ADR-100010](docs/adr/ADR-100010-data-pgbouncer-transaction-mode-limits-per-role.md):
  one PostgreSQL with a schema and a role per service; PgBouncer in transaction mode,
  with limits per role on every layer.
- [ADR-100016](docs/adr/ADR-100016-bff-rest-keycloak-jwt-roles-grpc-redis.md): BFF takes
  REST and calls gRPC, checks Keycloak tokens in memory, and uses the shared Redis.
- [ADR-100017](docs/adr/ADR-100017-realtime-websocket-outer-contour-bff-ticket.md):
  realtime-service outside the core, entered by a BFF ticket.
- [ADR-100014](docs/adr/ADR-100014-line-in-memory-catalog-shared-redis.md): the line in
  memory, restored from `line.odds`; the catalog in Redis.
- [ADR-100019](docs/adr/ADR-100019-settlement-signed-difference-debt-retry-in-place.md):
  a new result version moves the signed difference.
- [ADR-100020](docs/adr/ADR-100020-pii-encryption-in-application-crypto-shredding-blind-index.md):
  PII encrypted in the application, erased by crypto-shredding.
- [ADR-100021](docs/adr/ADR-100021-web-layer-react-router-one-origin-cookies-from-bff.md):
  the web layer, one origin per brand, sign-in in cookies that BFF sets.
- [ADR-100003](docs/adr/ADR-100003-observability-first-collector-sampling.md): logs,
  metrics and traces from the first service.

The code style is the practice PRA-ENG-CODE-STYLE,
[`docs/spec/practices/engineering/code-style.md`](docs/spec/practices/engineering/code-style.md),
in Russian. A doc comment opens with a summary, a comment gives a reason, the code names
no task or review, and a test is named `TestX` or `TestX_condition`. `make style`, the
first step of `make lint`, checks what a machine can: complexity and length thresholds,
clones across packages, comments, test names and file length, each with a fixture.
`STYLE_EXCEPTIONS` in the `Makefile` would list a directory not yet brought to the style;
since stage 12 it is empty, and the soak program is held to the style as the services are.

### Stages

The plan is thirteen stages in [`docs/features`](docs/features), in Russian, each with
its acceptance criteria. Stage 13 keeps its old file name,
`stage-11-stand-and-proof.md`: two stages were put before it.

| Stage | Result | Status |
| --- | --- | --- |
| 1. Skeleton and observability | Local stand in one command; an empty service with health, metrics and traces; CI | Done |
| 2. Contracts | gRPC and Kafka event contracts in `proto/`; a breaking change fails CI | Done |
| 3. Ledger | Double-entry ledger with property and concurrency tests | Done |
| 4. Shared packages | Outbox, inbox and the Kafka consumer with per-key order | Done |
| 5. Bet placement | A bet, its hold and its events in one transaction | Done |
| 6. Feed and line | Feed simulator and line-service | Done |
| 7. BFF | REST, Keycloak JWT and roles; a bet travels from REST to a ledger entry | Done |
| 8. Realtime | WebSocket push of odds and personal events | Done |
| 9. Settlement | Settlement in batches, resettlement by signed differences | Done |
| 10. Player and PII | Field encryption, blind index, crypto-shredding, a canary test | Done |
| 11. Site and back-office | The brands' site with SSR and the back-office, through BFF only, sign-in in cookies | Done |
| 12. Backend structure | Layers inside every service, process plumbing in `pkg/`, the code style checked in `make lint` | In progress: parts 12a–12g bring the rules, the shared blocks, the layers of every service and the soak program split by step |
| 13. Stand and proof | Full stand in kind through Terraform, dashboards, alerts, load report, failure scenarios | Done |

## What works

- a local stand in one command: PostgreSQL with the schemas, the roles and the tables of
  `wallet-service`, `settlement-service` and `player-service`, PgBouncer in transaction
  mode, Kafka with
  the eight topics of the services and the dead-letter topics of their consumers, Redis
  with a user and a pool of its own for every program, Keycloak with the realm
  `pocketbook` and the observability stack;
- the web layer, `web/`: the brands' site with SSR and the back-office behind
  `web-proxy`, sign-in in cookies that BFF sets; `make demo` runs it for a person and
  `make e2e` tests it in Chromium (see [Try it by hand](#try-it-by-hand));
- player-service: registration, the profile, the daily limit, the stub of KYC and the
  erasure over gRPC from BFF, the fields sealed by `pkg/pii` with AES-256-GCM and a data
  key per player, the blind index of the email, the journal of every read, and
  `PlayerUpdated` without personal data through its outbox to `player.events`; BFF serves
  it as `/me`, signs a player up and in by its email, and keeps in Keycloak only an opaque
  login of its `player_id`, which it removes with the player (see
  [Player and PII](#player-and-pii));
- settlement-service: the results of the feed with their versions, the projection of the
  accepted bets from `bet.events`, a job per version that settles the bets of a market a
  page at a time, `BetSettled` through the outbox, a late bet settled on arrival;
  `bin/dlq` lists a dead-letter topic and sends its messages back (see
  [Settlement](#settlement));
- BFF: the REST API, tokens of Keycloak checked by keys held in memory, the rights of five
  roles, root among them, a limit of requests per player in Redis, the catalog from
  Redis, its calls to `wallet-service` and `player-service`, and the tickets of
  realtime-service in `pkg/ticket` (see [BFF](#bff));
- realtime-service: a WebSocket entered with a ticket of BFF, three commands, snapshots
  and deltas of the line with a `seq` per topic, a bounded queue per client in which a new
  delta of a selection replaces the waiting one, a slow client closed with 1013, the
  personal events of `bet.events` and `wallet.events` for their player and brand only,
  and a stop that closes every client with 1001; no database, no Redis, no gRPC (see
  [Realtime](#realtime));
- the ledger, `internal/wallet/ledger`: double-entry accounts in `numeric(36,18)`, seven
  operations, each idempotent by its key, a balance per player and currency, and the
  money type `pkg/money` that has no float in it;
- the bets in wallet-service: the gRPC API `PlaceBet`, `GetBet`, `ListBets`, `VoidBet`,
  `GetBalance` and `Deposit`, with the calls behind the site and the back-office; the
  rules of a bet with their six refusals, the copy of the line in memory read from
  `line.odds`, the projection of the players in `bet.player_projection` read from
  `player.events`, and the settlements of `settlement.events` applied under the lock of
  the row of a bet (see [Bets](#bets));
- the shared blocks of `pkg/`, written once (see
  [Shared blocks in `pkg/`](#shared-blocks-in-pkg)): the outbox, the inbox, the
  idempotency keys, the latches, the Kafka producer, consumer and reader, and the start,
  stop, pools and gRPC server of every service. `wallet-service` runs the relay and the
  consumer of `player.events` on a pool of connections of its own, and the consumer of
  `settlement.events` on another;
- the service checks the invariants of the ledger in the background and publishes what
  it finds as metrics, next to `/healthz`, `/metrics`, a trace for every HTTP request and
  JSON logs that carry the trace identifiers; a watchdog reports a loop that hangs;
- the line: a feed simulator whose scenario is a function of its seed, and line-service,
  which applies an update only over an older version of the feed, puts the margin on the
  odds, decides the status of a market itself, forgets a closed market with tombstones,
  reads the line back from `line.odds` at every start and keeps the catalog in Redis (see
  [Line](#line));
- the contracts the services talk through, in `proto/`: the gRPC API of
  `wallet-service` and `player-service` and the ten Kafka events, with the Go code
  generated from them and a check that rejects a breaking change;
- a smoke and a soak load profile that run the chain feed-simulator, line-service,
  wallet-service, BFF and realtime-service and place bets through BFF with the tokens of
  players it makes in Keycloak, while k6 reads the catalog through BFF and every player
  keeps a WebSocket to realtime-service: the players register through BFF with marked
  personal data and five of them erase themselves halfway, the harness reads the line,
  the feed and the events the services send, checks every
  bet in the database and the catalog in Redis at the end, waits until the line is empty
  and stops realtime-service under connected clients; the canary then searches every log,
  span, topic and table of the run for the markers; the soak run writes a report and
  fails when a recorded budget is exceeded, a key gets two answers, an event or an update
  of the feed is lost, BFF never answers 401, 403 or 429 where it must, or a probe of
  realtime-service never gets its 1013 or its 1008;
- the code style held by `make style`, the first step of `make lint`, and the layers of
  every service held by depguard (see [Layers inside a service](#layers-inside-a-service));
- the full stand in kind through Terraform, three layers checked by `infra/check.sh`;
- six failure scenarios on the kind stand, `make kind-load PROFILE=scenario
  NAME=<name>`: a consumer killed between its work and its commit, the relay of an outbox
  stopped, the broker gone, wallet-service and realtime-service down, and BFF killed in
  the middle of a bet, each under bets, pages and WebSocket clients and judged by what
  the client saw, the alert that must come in time and the money, which held in every
  run (see [Failure scenarios](#failure-scenarios));
- CI that runs all of the above on every pull request.

## What you need

- Go 1.27.5. Any Go from 1.21 on works too: it downloads the toolchain `go.mod` names.
- Docker Engine 25 or newer with the Compose plugin (Docker Desktop or OrbStack on macOS).
- `make`, `curl`, `unzip` and `git`.
- For the web layer (`web/`, stage 11): Node 26.15.0, the version of `web/.nvmrc` (`nvm use`
  in `web/`), and pnpm; pnpm runs the version `web/package.json` names. `make lint` and
  `make test` install its packages from `web/pnpm-lock.yaml`, and stop with the command
  to switch when Node is of another major version than `web/.nvmrc`. `make e2e` needs the browser
  of Playwright once: `pnpm --dir web/e2e exec playwright install chromium`.

Nothing else is installed by hand. The linters, buf with its two Go plugins, sqlc, goose,
k6, kind, tflint, dupl, Terraform and Helm are pinned in the `Makefile`; `make` puts them into `./bin`
the first time a command needs them and calls them only from there. The first run of a
command is therefore slow: the tools are built from source, sqlc alone for a few minutes,
and the images are pulled (about 4 GB for the compose stand, about 6 GB for the kind stand
with its node).

## Quick start

```bash
make up                                  # the stand, its topics and its tables; creates .env from .env.example
make proto                               # generates the Go code the service imports
(set -a; . ./.env; go run ./cmd/wallet)  # the service, on 127.0.0.1:8081
curl -i http://127.0.0.1:8081/healthz    # in another terminal
# Stop the service with Ctrl+C before the next command.
make load                                # smoke profile, about 40 seconds
make down                                # removes the stand with its data
```

Two of the lines are there because of what the repository does not hold:

- The generated Go code. The service imports the code of its SQL queries, which is not in
  git, so a fresh clone does not build until `make proto` (or `make test`, `make lint`,
  `make load`) has generated it. `make proto` generates first and then compares the
  contracts with the local branch `main`. A clone that has no such branch, one made with
  `--single-branch` of another branch for example, gets the code all the same, and then
  the line `proto: no local branch main to check the contracts against` and a failed
  command: `make: *** [proto] Error 1`, exit code 2. Go on with the next line, or create
  the branch with `git fetch origin main:main`. See
  [The generated code is not in the repository](#the-generated-code-is-not-in-the-repository).
- A password in the code. The service does not start without `WALLET_POSTGRES_DSN`, its
  connection string through PgBouncer, and
  it does not read `.env` itself. `set -a; . ./.env` puts every line of `.env` into the
  environment of the one command, in a subshell, so nothing stays behind in your shell.
  A plain `go run ./cmd/wallet` stops with `environment variable "WALLET_POSTGRES_DSN"
  should not be empty`.

`make load` starts its own instance of the service on port 8081 and refuses to run while
something already answers there, so a service started by hand has to be stopped first.

## Try it by hand

```bash
make up      # the stand
make demo    # everything else; stop it with Ctrl+C
```

`make demo` starts every service, the feed and the server of the site against the stand,
and prints where things are:

- the sites of the two brands: <http://brand-a.localhost:8000> and
  <http://brand-b.localhost:8000>;
- the back-office: <http://bo.localhost:8000>, for `support-a`, `finance-a` and `admin-a` of
  Brand A, `support-b`, `finance-b` and `admin-b` of Brand B, and `root`, who sees and does
  everything in every brand and picks the brand in the menu. Their password is
  `KEYCLOAK_TEST_USER_PASSWORD` in `.env`.

To play, sign up on a site with «Зарегистрироваться», top up with «Пополнить» (test money)
and bet from the line. A match shows up about four minutes before its start and is live
for about twelve; when it ends, its bets are settled. Sign in to the back-office as finance
to see the bet, its latches and its entries, and to void it or settle it by hand.

Chromium and Firefox open `*.localhost` without any setup; Safari does not. Nothing is kept
after `make down`. The logs are in `load/reports/demo-*`.

## Commands

| Command | What it does |
| --- | --- |
| `make up` | Starts the local stand, declares its Kafka topics, then applies the migrations and the settings of the brands of the stand with `make migrate`. Returns 0 only when all eleven containers are ready, web-proxy among them, the thirteen topics are as declared and the migrations of both services are applied. See [Topics](#topics) and [PgBouncer](#pgbouncer-and-the-limits-of-the-connections). |
| `make down` | Removes the containers of the stand, their data and its network. |
| `make test` | Generates the Go code of the contracts into `gen/` and the code of the SQL queries, then `go test -race -json ./...` through `tools/testcount`, which prints what a plain `go test` prints and fails when a package never finishes or fewer tests and subtests pass than `PASSED_TESTS_BASELINE`, then the tests of the packages of `web/` (none needs the stand). Needs Docker, Node and pnpm. See [Tests](#tests). |
| `make style` | The Go code style (PRA-ENG-CODE-STYLE): complexity and length thresholds and comment linters (`.golangci.style.yml`, `.golangci.style-tests.yml`), no directive that silences them, no clone of 150 tokens across files (dupl), no task, card or review numbers, test names `TestX` or `TestX_condition`, spec IDs only in a package doc and every Go name of the spec glossary declared where it says (`tools/codestyle`), at most 600 lines of code in a production file. Each check rejects its fixture in `testdata/`; `STYLE_EXCEPTIONS` is empty, so every Go directory is checked. |
| `make lint` | Runs `make style` first. Generates the same code; then golangci-lint with the import boundaries, a proof that every fixture breaking a boundary is rejected, a proof that every call that builds money from a float or turns it into one is rejected, a proof that every generator of `github.com/google/uuid` but `uuid.NewV7` and `uuid.NewV7FromReader` is rejected (`testdata/uuidv7`, tests included in the rule), and a check that no `*.sql` or `*.go` file of the repository outside `testdata/` (tracked or new, as `git grep --untracked` reads them) makes a UUID with `gen_random_uuid`, `uuidv4`, `uuid_generate_v*` or the `uuid-ossp` extension, with its proof in `testdata/uuidsql` (identifiers are UUID v7: `uuidv7()` in SQL); then `terraform fmt -check`, `terraform validate` and tflint for `infra/`; then the linters of `web/`: the type check of each package, ESLint and stylelint over `web/`, and a proof that each fixture of `web/lint/fixtures` is rejected exactly as often as it breaks a rule — a client of PostgreSQL, Kafka, Redis or gRPC, `parseFloat` and `Number(`, a hex or `rgb()` colour outside the tokens. |
| `make proto` | Generates the same code, then `buf lint` and `buf breaking` against the local branch `main`. See [Contracts](#contracts). |
| `make migrate` | For every `internal/<service>/migrations/`: applies with goose the migrations of the shared packages the service uses, then those of the service, each as a history of its own in the schema of the service, by the connection string of the migrations, to PostgreSQL directly. With nothing new to apply it says so, once a history, and returns 0. Then it gives Brand A and Brand B of the stand their settings, `deploy/compose/wallet/brands.sql`, keeping a brand that has them; with `MIGRATIONS_ROOT` set to another tree, such as main before a branch, it applies the migrations of that tree and no seed, which the next plain `make migrate` applies. Needs `make up`, which also calls it. See [Migrations](#migrations). |
| `make load` | Smoke profile: starts line-service, feed-simulator at 20 updates/s with 5 % of its results corrected by a second version, wallet-service, player-service, settlement-service and BFF, and makes the brand and the users of the run in Keycloak, whose players register through BFF; 30 s of `GET /catalog/events` through BFF at 20 requests/s and 10 bets a second as `POST /bets` through BFF against the line the harness reads from `line.odds`, five players erasing themselves halfway; then 6 s until the last sample, the end of the feed, the comparison of the catalog, the wait for an empty line and the canary of the personal data, about two minutes in all. Thirty-one budgets: no version of a player lost in `player.events`, no player the projection holds otherwise, no hit of the canary, zero errors of the requests and of the calls of the API, no key with two answers, no event lost or with a second effect, zero violations of the ledger invariants, a last successful check of them no older than 15 s, no stall of a watchdog, no message sent to a dead-letter topic by any consumer group, no client waiting over 100 ms for a server connection in any pool of PgBouncer, no update of the feed lost, no version of the line that goes back, no difference between the catalog and the line, the memory of Redis grown by at most 0.5 MiB over the run, at most 30 keys left in it at the end beyond the names of the history of the run, one a selection and one a match, and every one of those names readable through `GET /catalog/selections` of BFF, no 429 to a player of the scenario, no request the limit of BFF let through uncounted because Redis did not answer or no connection of its pool was free in time, no bet of a closed market left without its latest result or a void, no bet whose money differs from its target, no settlement applied over a newer one; and every rule of `PlaceBet` but `LINE_STALE` has to answer once, a bet has to be settled again by a correction and voided before and after its settlement, and BFF has to answer 401, 403 and 429 where the scenario asks for them. With the bets runs the server of the site: k6 asks 10 of its pages a second through `web-proxy`, with the hosts of both brands, and the smoke holds no 5xx, no stall of its watchdog and no delay of its event loop over 400 ms ([the budgets of the site](#the-site-in-the-soak)); the site stops with the load. 34 budgets in all. Builds the site and the back-office and generates the code first. Needs `make up`. |
| `make load PROFILE=soak` | Soak run: the same chain, 5 minutes of 100 requests/s, 50 bets and 100 updates of the feed a second, and 20 pages of the site a second ([why 20, and the budgets of the site](#the-site-in-the-soak)); `SITE=off` leaves the site out; a report in `load/reports/`, a non-zero exit code when one of the 122 budgets is exceeded, 111 with `SITE=off`. Needs `make up`. See [Soak numbers](#soak-numbers). |
| `make load PROFILE=soak-ci SITE=off` | The CI soak: the soak's load without the site, and its 111 non-site budgets. The latency budgets and BFF's Redis pool wait are measured on CI, whose runners are many times slower than the laptop and differ among themselves; the growth of Redis stays at 1.5 MiB, under the soak's 2 MiB, which was measured with the site warmed up; every other budget is the soak's ([The soak of CI](#the-soak-of-ci)). Refused without `SITE=off`. Needs `make up`. |
| `make e2e` | The end-to-end tests of the web layer in Chromium through `web-proxy` of the stand (`web/e2e`), as the profile `e2e` of the soak program, `make load PROFILE=e2e`: the harness starts the chain, the services and the server of the site (`web/site`) on the host, runs a light load beside them, starts Playwright as its child and waits for it, then checks the ledger and searches for the canary. The site shows each brand by its host without scripts and without odds, the same page with and without the cookies of a session, the odds of a guest after hydration; a player signs up, tops up, bets from the slip and sees a bet won; changed odds are refused with the money untouched; axe finds nothing serious on any screen in either palette, and every target is 44 × 44. The tests of stage 11a stay: cookies a script cannot read, CSRF, the sign-in of the staff with PKCE, the proxy that replaces `X-Forwarded-For`. The back-office (`web/backoffice`, served by `web-proxy` at `bo.localhost`): the staff signs in from its screen by a code with PKCE, the realm refuses a password to the staff client and a player gets 403; the bets of the brand filter by status and period; finance settles a bet by hand and voids one from its card, whose latches show it and whose entries add up to the bet's total; support has no such button and gets 403; the staff of one brand sees nothing of another; no response the back-office gets carries a player's name or email; axe finds nothing serious on any screen. Root signs in with PKCE, reads no brand route before it picks a brand, sees in each brand that brand's bets alone, settles and voids there, reads its entries and players and saves its settings, while `pocketbook-dev` gives it no token for a password; the staff naming a brand, its own or another, gets 403. Last, a check reads the log of the proxy: every route of BFF but `POST /signin` and `POST /token/refresh` was called (`internal/bff/testdata/routes.txt`, which a Go test holds equal to the route table). The output of Playwright is `load/reports/e2e-*-e2e.log`. Needs `make up`. |
| `make demo` | Runs the whole system for a person to try by hand (see [Try it by hand](#try-it-by-hand)): every service, the feed at 10 updates a second with matches of 16 minutes, the site and the back-office behind `web-proxy`. No load, no budgets; it runs until Ctrl+C and then stops everything it started. Needs `make up`. |
| `make dlq` | Builds `bin/dlq`, which lists a dead-letter topic and sends its messages back to their topic (see [Settlement](#settlement)). |
| `make infra-up` | Builds the full stand in kind through Terraform and returns 0 only when `infra/check.sh` passes (see [kind through Terraform](#kind-through-terraform-the-full-stand)). |
| `make infra-smoke` | A minute of k6 through `web-proxy` of the kind stand, with no failed request allowed. |
| `make infra-down` | Removes the cluster and clears the states of the layers. |
| `make kind-load PROFILE=<profile>` | Loads the kind stand through `web-proxy` with k6 as a Job of the cluster, `steady`, `limit`, `scale` or `scenario` with `NAME=<scenario>`, and judges the run against its profile of `load/kind.budgets.json` (`KIND_BUDGETS=` names another file); a report in `load/reports/kind-*`, a non-zero exit code when a budget breaks, a scenario fails or the run is void. Needs `make infra-up`. See [Load on the kind stand](#load-on-the-kind-stand) and [Failure scenarios](#failure-scenarios). |

`make up`, `make infra-up` and `make infra-down` can be run again at any time: the second
call changes nothing and returns 0. These three, `make down` and `make test` first check
that the Docker daemon answers and say so when it does not.

## Two stands

### docker-compose: the infrastructure for the fast loop

`make up` starts what a service under development needs around it: PostgreSQL with
PgBouncer in front of it, Kafka (one KRaft node), Redis, Keycloak in development mode, the
OpenTelemetry Collector, Prometheus, Grafana, Loki and Tempo. The services themselves are not in the stand: they run on the
host with `go run` and reach it through ports published on `127.0.0.1`.

The stand keeps nothing between runs. There are no named volumes, and `make down` removes
the containers together with their data.

PostgreSQL runs with `fsync=off`, the `command` of its service in `compose.yaml`: it
writes its WAL and does not ask the operating system to flush it to the disk. A commit is
still answered only after its WAL record is written, so a PostgreSQL process or a service
that is killed loses nothing it had confirmed. What the stand does not show is what
survives a power loss or a crash of the Docker VM. The reason is the disk of a laptop
under Docker: see [The laptop under the pipeline](#the-laptop-under-the-pipeline). The
containers of the tests start PostgreSQL with the same command, and a test fails when the
two differ.

Loki is up and connected to Grafana but empty: the services log to stdout and nothing
ships the lines there yet.

### PgBouncer and the limits of the connections

A service reaches PostgreSQL only through PgBouncer, in transaction mode: a server
connection is lent to a client for one transaction and taken back at its end, so a
service keeps nothing in a session; `SET LOCAL` inside a transaction is the one setting
it makes. The migrations do not go through it: `make migrate` connects to PostgreSQL
directly. A service has one role and one password; the connection strings of the role
`wallet` are five. `wallet-service` has three: `WALLET_POSTGRES_DSN` for its requests, to
the alias `wallet`, `WALLET_WORKER_POSTGRES_DSN` for its background work, to the alias
`wallet_worker`, and `WALLET_SETTLEMENT_POSTGRES_DSN` for the handlers of
`settlement.events`, to the alias `wallet_settlement`: the relay of the outbox, the check
of the ledger, the handlers of `player.events` and the cleanup of the idempotency keys
cannot take the connections bets are placed with (DEC-100110), and a burst of
settlements after a large match takes neither (DEC-100137). `WALLET_POSTGRES_MIGRATE_DSN`
goes to PostgreSQL directly. The load harness has `WALLET_LOAD_POSTGRES_DSN`, to an alias
of its own, `wallet_load`: it runs under the role of the service, and must not take the
connections of the service either. The role `settlement` has two:
`SETTLEMENT_POSTGRES_DSN`, to its alias `settlement`, and
`SETTLEMENT_POSTGRES_MIGRATE_DSN`, to PostgreSQL directly. The role `player` has two as
well: `PLAYER_POSTGRES_DSN`, to its alias `player`, and `PLAYER_POSTGRES_MIGRATE_DSN`,
to PostgreSQL directly.

Every role has limits of its own on every layer, written out and not left to a default,
so that no service can take the connections of another, and every client of a role has
its own within those of the role. There is no reserve pool: a limit is the most a client
gets. Every alias belongs to one user: `deploy/compose/pgbouncer/pg_hba.conf` lets the
user `wallet` in to its four aliases, the users `settlement` and `player` in to one each
and the account of the console in to the console, and refuses anyone else, so the limits of an alias are
those of one user. The aliases of a user fit into the limits of the user, and the users
into `max_client_conn` of PgBouncer. For the role `wallet`:

| Layer | Where | Limit |
| --- | --- | --- |
| Pool of the requests of wallet-service | `WALLET_POSTGRES_POOL_MAX_CONNS` | 10 connections a replica |
| Pool of the background of wallet-service | `WALLET_WORKER_POSTGRES_POOL_MAX_CONNS` | 4 connections a replica: the relay, the check of the ledger, two handlers of `player.events`, the cleanup of the keys and a scrape of `/metrics`, whose metrics of the outbox query its table |
| Pool of the settlements of wallet-service | `WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS` | 4 connections a replica: 3 handlers of `settlement.events` at once, one connection kept free, so that a connection held past its handler shows in the share of the pool in use |
| Alias `wallet` in PgBouncer | `deploy/compose/pgbouncer/pgbouncer.ini` | 40 clients (4 replicas of 10), 10 server connections |
| Alias `wallet_worker` in PgBouncer | same | 16 clients (4 replicas of 4), 4 server connections |
| Alias `wallet_settlement` in PgBouncer | same | 16 clients (4 replicas of 4), 4 server connections |
| Alias `wallet_load` in PgBouncer | same | 48 clients, 28 server connections |
| User `wallet` in PgBouncer | same | 120 clients, 46 server connections: its four aliases together |
| Role `wallet` in PostgreSQL | `deploy/compose/postgres/init.sh` | `CONNECTION LIMIT 48`: the 46 of PgBouncer and 2 for the migrations |

For the role `settlement`:

| Layer | Where | Limit |
| --- | --- | --- |
| Pool of settlement-service | `SETTLEMENT_POSTGRES_POOL_MAX_CONNS` | 10 connections a replica: 2 handlers of `feed.results`, 4 of `bet.events`, the relay and the cleanup of the outbox, 8 in all; a scrape of `/metrics` takes one more for the query behind `outbox_pending_rows` and `outbox_oldest_age_seconds`. The service refuses to start with handlers that do not fit |
| Alias `settlement` in PgBouncer | `deploy/compose/pgbouncer/pgbouncer.ini` | 40 clients (4 replicas of 10), 10 server connections |
| User `settlement` in PgBouncer | same | 40 clients, 10 server connections |
| Role `settlement` in PostgreSQL | `deploy/compose/postgres/init.sh` | `CONNECTION LIMIT 12`: the 10 of PgBouncer and 2 for the migrations |

For the role `player`:

| Layer | Where | Limit |
| --- | --- | --- |
| Pool of player-service | `PLAYER_POSTGRES_POOL_MAX_CONNS` | 5 connections a replica, `MinConns` 0: 2 calls at once (`PLAYER_MAX_IN_FLIGHT`, a turn each, the calls above wait for a turn within their deadline and not in the pool), the relay and the cleanup of the outbox, and 1 for a scrape of `/metrics`. The service refuses to start when the calls and the 3 do not fit |
| Alias `player` in PgBouncer | `deploy/compose/pgbouncer/pgbouncer.ini` | 20 clients (4 replicas of 5), 5 server connections |
| User `player` in PgBouncer | same | 20 clients, 5 server connections |
| Role `player` in PostgreSQL | `deploy/compose/postgres/init.sh` | `CONNECTION LIMIT 7`: the 5 of PgBouncer and 2 for the migrations |

`max_client_conn` is 186: the clients of the users, 120 + 40 + 20, 5 for the console and
one to spare. The roles hold 48 + 12 + 7 = 67 of the 97 connections PostgreSQL leaves
them. The canary of `make load` reads every schema at the end of a run as the account of
the stand, directly, with one connection of the 3 kept for it.

PostgreSQL has `max_connections` 100, 3 of them kept for the account of the stand; the
limits of all the roles leave at least 10 of the rest free. A client that waits 5 s for a
server connection gets an error (`query_wait_timeout`), and a transaction left open and
idle for 30 s loses its client.

The driver stays in its default mode, which prepares every statement under a name.
PgBouncer keeps up to 200 such statements on every server connection and prepares one
again where a transaction lands on a connection that lacks it
(`max_prepared_statements`).

The image is `ghcr.io/cloudnative-pg/pgbouncer:1.26.1-202611251233-trixie`: PgBouncer
1.26.1 from the packages of the PostgreSQL project, built by CloudNativePG; the project of
PgBouncer publishes no image of its own. PgBouncer takes the passwords of its users from
a file and nothing from its environment, so `deploy/compose/pgbouncer/start.sh` writes the
file from the environment of the container, `WALLET_POSTGRES_PASSWORD` and
`PGBOUNCER_STATS_PASSWORD`, and then starts PgBouncer. `pgbouncer_stats` is an account of
PgBouncer only: it reads the console of statistics (`SHOW POOLS` and the like), where the
load harness reads the waits of the pools.

`compose.yaml` stops PgBouncer with SIGINT: on SIGTERM, the default of Docker,
PgBouncer 1.26 waits until every client has left, and a service still connected would
hold `make down` for the whole stop timeout. SIGINT waits for the transactions in flight
only.

A test of `pkg/standtest` reads `compose.yaml`, `init.sh`, `pgbouncer.ini` and
`pg_hba.conf` and fails when a role that logs in has no limit, a user or an alias of
PgBouncer lacks one, a pool mode is not `transaction`, a reserve is set, the stand has the
alias `*`, an alias belongs to no user or to more than one, the aliases of a user do not
fit into the user, the users into `max_client_conn`, or the limits into
`max_connections`. Another starts two roles in front of a PostgreSQL that has no room to
spare, lets one take every connection it may take, and requires a second client of the
other to get a new server connection within 200 ms, and the other to be refused on an
alias of the first. A test of `internal/wallet` starts the service behind the
PgBouncer of the stand, holds the four server connections of `wallet_worker` in open
transactions and requires a bet to pass within 200 ms without a wait in the pool of the
requests, while the relay waits.

### Redis

One Redis serves every program of the stand that needs it (DEC-100116); `line-service`
is its first writer, with the catalog of the line under the keys `catalog:*`. Its limits
are written out in `deploy/compose/redis/redis.conf`: `maxclients` 32, `maxmemory` 64mb
with `noeviction`, an output buffer of a client cut at 16 MB at once or 8 MB for 30 s, no
snapshot and no append-only file. What one server does not give is isolation: a program
can take the memory or the connections of another, and that risk is accepted until one
of them becomes the bottleneck (DEC-100116). settlement-service has no user and no pool
of Redis.

A program logs in as an ACL user of its own, `deploy/compose/redis/users.acl`, with the
keys it may touch and the commands it may run; `start.sh` writes the file with the
passwords of `.env` when the container starts. Pub/sub is open to nobody.

| User | Keys | Commands | Pool |
| --- | --- | --- | --- |
| `default` | none | `PING`: the healthcheck, without a password | — |
| `line` | `catalog:*` | `PING`, `GET`, `SET`, `DEL`, `MULTI`, `EXEC`, `DISCARD` | `LINE_REDIS_POOL_SIZE` 4 |
| `line_load` | `catalog:*` | `PING`, `GET`, `MGET`, `INFO`: the load harness reads the catalog and the memory of the server; it counts the keys of the server as `admin` inside the container of Redis, with the password of the container (`load/soak/measure/rediskeys.go`) | `LINE_LOAD_REDIS_POOL_SIZE` 2 |
| `bff` | `catalog:*` to read, `ratelimit:*` | `PING`, `GET`, `MGET`, `INCR`, `PEXPIRE`, `MULTI`, `EXEC`, `DISCARD`: BFF reads the catalog and keeps the counters of its limit of requests | `BFF_REDIS_POOL_SIZE` 8 |
| `admin` | all | all: the job `stand` of CI and the tests | `ADMIN_REDIS_POOL_SIZE` 1 |

Redis limits the clients of the whole server and not those of a user, so the pools are
counted out: 4 + 2 + 8 + 1 = 15 of the 28 that `maxclients` leaves once 4 are kept for
the healthcheck and a `redis-cli`. `TestRedisConfig_limits` in `pkg/standtest` reads
`compose.yaml`, `redis.conf`, `users.acl` and `.env.example` and fails when a limit is
missing, the server keeps data, `default` may do more than `PING`, a user other than
`admin` has every key or every command, a user has no pool or no password variable, or
the pools no longer fit; each rule is proved by breaking a copy of the files. The tests
of the packages start Redis of the same image with the same files, and the job `stand`
asks the running server once more.

### Topics

`make up` declares the eight topics of the services (the table in
[Contracts](#contracts)) and the dead-letter topics of the consumers that run:
`player.events.dlq`, `line.odds.dlq` and `settlement.events.dlq` of `wallet-service`,
`feed.odds.dlq`, `feed.results.dlq` and `feed.events.dlq` of `line-service`,
`feed.results.dlq` and `bet.events.dlq` of `settlement-service`: fifteen in all. Once the broker is ready, it runs
`deploy/compose/kafka/topics.sh` inside the Kafka container.

- Every topic has 12 partitions and one replica. `line.odds`, `feed.events` and
  `player.events` are compacted (`cleanup.policy=compact`): a new consumer reads them from the start and
  needs only the last value of a key. The others are not (`delete`): a dead-letter
  topic neither, whatever its source, because every message in it is an alert of its
  own.
- `line.odds` carries its compaction on the topic itself: `segment.ms` 600000, so the
  segment written last, which is never compacted, is closed every ten minutes and the
  reading at a start does not grow with the uptime; `min.cleanable.dirty.ratio` 0.1;
  `delete.retention.ms` 3600000, so a tombstone stays an hour, longer than any reading
  from the start, and no reader misses the removal of a selection. `feed.events`, the
  descriptions of the matches, carries the same three settings: line-service reads it
  from the start too, and feed-simulator takes a match that is over out of it with a
  tombstone.
- On the stand only, the broker keeps what the runs write for six hours instead of its
  default week, and rolls a segment every hour: `KAFKA_LOG_RETENTION_MS` 21600000 and
  `KAFKA_LOG_ROLL_MS` 3600000 in `compose.yaml`. A segment's age counts from its newest
  record, so a segment that keeps taking writes expires only once it rolls. Retention
  applies to the `delete` topics, the dead-letter topics among them. `player.events` and
  the consumer offsets (`__consumer_offsets`) are compacted and keep the last value of
  every key whatever its age; with the hourly roll they now compact on the stand, which
  the default week never let them do. `line.odds` and `feed.events` keep their ten-minute
  segments. A soak report gives the change of the log over the run by Kafka's own count;
  `docker ps -s` also counts the index files the broker sizes in advance, 20 MiB a
  partition, which take almost no disk.
- The list is in the script. It creates what is missing and then checks every topic of
  the list: a topic that exists with other partitions, another policy or other settings
  fails `make up` with a line that names it. The stand keeps no data, so `make down` and
  `make up` put it right. A test of `pkg/standtest` runs the script against a broker of
  the image of the stand.
- The broker creates no topic by itself (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` in
  `compose.yaml`). A mistyped name in a client is an error, not a new topic with the
  defaults of the broker.
- A dead-letter topic comes with the first consumer that needs it. There is no retry
  topic: a temporary failure is tried again in place, and the later messages of its key
  wait, so the order of a key holds (DEC-100135). `bin/dlq` lists a dead-letter topic and
  sends its messages back to their topic (see [Settlement](#settlement)).

### kind through Terraform: the full stand

The full stand runs everything, the services included, in a local Kubernetes cluster of
one node, built by Terraform in three layers. It runs the files of the compose stand,
and one table, `infra/stand.yaml`, holds its namespaces and quotas, the requests and
limits of every container, the topics and users of Kafka and the connections of
PostgreSQL.

| Layer | What it creates |
| --- | --- |
| `infra/envs/local/01-platform/` | The kind cluster with the ports of the host on 127.0.0.1, its kubelet rotating a container's log at 50 MiB, not 10, for the failure scenarios read the whole log of k6; the namespaces `operators`, `data`, `observability` and `pocketbook`, each with a quota and a limit range; the operators Strimzi and CloudNativePG. |
| `infra/envs/local/02-data/` | Kafka in KRaft with SCRAM-SHA-512; PostgreSQL 19 with `fsync=off` and the roles of the services; PgBouncer, Redis and Keycloak with the files of `deploy/compose`; Prometheus, Alertmanager and Grafana (kube-prometheus-stack), Loki, Tempo and the Collector. |
| `infra/envs/local/03-workloads/` | The topics, a Kafka user per service with ACLs and quotas, and the seven services, the server of the site and `web-proxy`, a release each of `deploy/helm/service`, behind NetworkPolicies. |

```bash
make infra-up      # images, the three layers, the migrations, then infra/check.sh
make infra-down
```

- `make infra-up` builds the images of the `Dockerfile`, loads them into the node and
  applies the layers in order, with `make migrate` between the second and the third.
  Its last step, `infra/check.sh`, checks the running stand and names every check that
  failed: pods running and ready, none of the stand restarted, requests and limits of its
  own on every container, quotas, no API token in `pocketbook`, a pod of `observability`
  refused at the gRPC of wallet-service and one of wallet-service refused at PostgreSQL
  itself, `fsync=off` and the connection limits of PostgreSQL, the numbers of PgBouncer
  and Redis against the compose files, the topics, Kafka users and quotas of the table,
  wallet-service refused on `feed.odds`, every consumer group stable, the pages of both
  brands and the back-office and a player through the API at 127.0.0.1:8000, the outboxes
  empty after it, the five dashboards in Grafana, every alert rule loaded with the health
  ok, Prometheus connected to Alertmanager and a test alert taken by Alertmanager. An
  answer it cannot read is a failure.
- NetworkPolicies of `infra/envs/local/03-workloads/network.tf` allow in `pocketbook` and
  `data` only what is written there: a process reaches DNS, the processes it calls and
  the data it uses at their ports, PgBouncer and never PostgreSQL itself; the host
  reaches PostgreSQL and Keycloak through the published ports.
- The stand publishes on 127.0.0.1 the ports of the compose stand: `web-proxy` 8000,
  Keycloak 8080, Grafana 3000, Prometheus 9090, PostgreSQL 5432, and Alertmanager 9093.
  So **the two stands are never up together**: `make infra-up` refuses while the compose
  stand runs or one of its ports is taken.
- The smallest machine is the CI runner, 4 CPUs and 15 GiB (`node` in `infra/stand.yaml`).
  The CPU requests of the stand and of kind's own pods come to about 3.2 of the 4 CPUs,
  with one more pod rolling; `TestStand_kindFitsTheRunner` keeps them under 85 % and the
  memory limits 1 GiB below 15 GiB: the margin covers what no limit bounds, and the second
  GiB of PostgreSQL is page cache, which the kernel takes back before it kills a process.
  The requests only place the pods and share the CPU when it is busy; the limits are what
  a process may burst to.
- Memory: idle, the node takes about 5 GiB; with wallet-service at four replicas the
  limits come to about 13 GiB. Give OrbStack or Docker 13 GiB at least, 15 is better, and
  3 GB of free disk, which `make infra-up` checks. A load run, with wallet-service at four
  replicas and the job of k6, needs more than the runner: the laptop.
- The first run takes about 5 minutes with the images built; a second run changes
  nothing. `make infra-down` deletes the cluster and clears the states of the layers.
- The kubeconfig is written to `infra/envs/local/01-platform/kubeconfig`;
  `~/.kube/config` is not touched. `kubectl` is not installed by the project; it is only
  needed to look into the cluster.
- The Terraform states are local files in the layer directories, not tracked by git, and
  hold the passwords of the stand, which come from `.env`; the passwords of the Kafka
  users are generated. `.terraform.lock.hcl` of each layer is tracked, with the provider
  checksums for macOS and Linux.
- If the cluster was removed behind Terraform's back (a Docker reset, for one),
  `make infra-up` refuses; `make infra-down` clears the states, after which
  `make infra-up` works again. `make infra-down` deletes the cluster with kind before it
  clears the states, so it removes the cluster even when the states were lost.
- kind keeps its Docker network, `kind`, after the cluster is gone: all kind clusters on
  the machine share it.
- CI runs the stand in the job `kind`: `make infra-up` twice, a minute of k6 through
  `web-proxy` (`make infra-smoke`), `make infra-down` twice.

### Alerts and dashboards

The kind stand watches itself with the alerts and the five dashboards of MEC-OBSERVABILITY.
Both are files of the repository, and the third layer of Terraform loads them once the
processes run: the rules as a PrometheusRule, the dashboards as ConfigMaps that the
sidecar of Grafana reads.

| Alert | Fires when | Severity | Dashboard |
| --- | --- | --- | --- |
| `LedgerInvariantViolated` | the reconciliation of the ledger finds a broken invariant | critical | money |
| `LedgerReconcileStale` | no pass of the reconciliation has ended for three minutes, for a minute | critical | money |
| `BetErrorBudgetBurn` | more than 1.44% of `POST /bets` answer 5xx over both the last hour and the last five minutes: a burn rate of 14.4 of 99.9% over 30 days | critical | bets |
| `SlowBetPlacement` | p99 of `POST /bets` above 200 ms for 10 minutes | warning | bets |
| `OutboxNotPublishing` | the oldest unpublished event older than 30 s, for 2 minutes | critical | events |
| `DeadLetters` | a message sent to a dead-letter topic | critical | events |
| `ConsumerLagGrowing` | the lag of a group above that of a minute before, for 5 minutes | warning | events |
| `LineProjectionLagging` | the copy of the line in wallet-service more than 10 s behind, for a minute | warning | line |
| `RealtimeSkippingMessages` | realtime-service skips a message it cannot use | critical | line |
| `ServiceDown` | a process has `up` 0 or no target at all, for a minute: critical for the six of the core, warning for realtime-service and the site | critical, warning | runtime |
| `WebProxyDown` | web-proxy has no ready pod, or no Deployment, for a minute: it has no `/metrics`, so kube-state-metrics tells | critical | runtime |
| `ConnectionPoolWaiting` | each acquire of a pool waited more than 0.25 ms on average over 5 minutes, 1 s or more in all | warning | runtime |
| `WatchdogStall` | a watchdog of a Go service or of the site caught a stall | critical | runtime |
| `MemoryGrowing` | the working set of a container of `pocketbook` grows by more than 1 MiB a minute over half an hour, once it has run 40 minutes | warning | runtime |
| `GoroutinesGrowing` | the goroutines grow by more than one a minute over half an hour, counted as the soak counts them | warning | runtime |
| `ContainerNearMemoryLimit` | a container above 90% of its memory limit for 5 minutes | warning | runtime |
| `ContainerRestarted` | a container of the stand restarted, or was killed for its memory | critical | runtime |
| `SiteServerErrors` | more than 5% of the pages answer 5xx, for 2 minutes | warning | line |

- The rules live in `infra/alerts/rules.yaml`. Every alert has a severity, a `summary`, a
  `runbook_url` to its page in `runbooks/` and a `dashboard`, the UID of the dashboard to
  open first. The thresholds are start values, which the load runs of the stand settle.
- `make lint` runs `promtool check rules` and `promtool test rules` over
  `infra/alerts/rules.test.yaml`, in which every alert fires where it must and keeps
  silent before its `for`, at its threshold and on the series it does not read.
  `ServiceDown` fires for a service with no pod at all, whose `up` is gone rather than 0.
  A test of `pkg/standtest` holds every alert to its severity, its runbook, a dashboard
  that exists and a firing and a silent test.
- Alertmanager routes by severity: a critical alert goes out at once and again every hour,
  a warning twice a day. They go to Telegram when `.env` gives `TELEGRAM_BOT_TOKEN` and
  `TELEGRAM_CHAT_ID`; the token reaches Alertmanager as a file from a Secret. Without them,
  as in `.env.example`, they go to no one and are read from the API of Alertmanager.
- The dashboards are `infra/dashboards/*.json`, in the folder Pocketbook of Grafana,
  read-only there: change the file and run `make infra-up`. The compose stand's Grafana
  has the data sources and no dashboards.

| UID | Dashboard |
| --- | --- |
| `pocketbook-bets` | 1. Bet path: `POST /bets` by status, bets by result, p50/p95/p99, the burn rate of the error budget, the limits of BFF |
| `pocketbook-money` | 2. Money: the invariants of the ledger and the age of their check, the holds of accepted bets, settlements; entries by kind and the time of a hold have no metric yet |
| `pocketbook-events` | 3. Event pipeline: the outboxes, the lag by group and partition, duplicates, dead letters, the projections |
| `pocketbook-line` | 4. Line, realtime and site: the copies of the line, the feed, connections, closes and handshakes of realtime-service, the pages, 5xx and catalog of the site |
| `pocketbook-runtime` | 5. Service internals: up, restarts, memory and CPU against the limits, the Go runtime, the pools, PostgreSQL (scraped through a PodMonitor) and the Node runtime of the site |

On a running kind stand: Grafana at <http://127.0.0.1:3000> (`GRAFANA_ADMIN_USER` and
`GRAFANA_ADMIN_PASSWORD`), a dashboard at `http://127.0.0.1:3000/d/<uid>`; the rules and
what fires at <http://127.0.0.1:9090/alerts>; what Alertmanager holds at
<http://127.0.0.1:9093>.

## Configuration and ports

Local values live in `.env`, which `make` creates from `.env.example` and git does not
track. Nothing in it is a secret: the accounts are those of a stand that listens on
`127.0.0.1` only. `make` and docker compose read the file; the service does not. It reads
plain environment variables and falls back to the defaults of the table, which are the
values of `.env.example`. A connection string is the exception: it holds a password, so
the code has no default for it, and the value lives in `.env.example` and in the
environment only.

| Variable | Value in `.env.example` | Meaning |
| --- | --- | --- |
| `WALLET_HTTP_ADDR` | `127.0.0.1:8081` | Address that serves `/healthz` and `/metrics`. |
| `WALLET_GRPC_ADDR` | `127.0.0.1:9081` | Address that serves the gRPC API, `WalletService`, and the gRPC health service. |
| `WALLET_GRPC_DEFAULT_TIMEOUT` | `5s` | Deadline of a gRPC call whose caller set none: no call waits for ever, for a connection of the pool or anything else. |
| `WALLET_SHUTDOWN_TIMEOUT` | `10s` | Time the service has to finish requests and export the queued spans. |
| `WALLET_RECONCILE_INTERVAL` | `1m` | How often the service checks the invariants of the ledger. |
| `WALLET_RECONCILE_TIMEOUT` | `30s` | How long one check may take before it is given up. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | `http://localhost:4318/v1/traces` | Collector endpoint the service sends every span to. |
| `WALLET_POSTGRES_DSN` | `postgres://wallet:wallet@127.0.0.1:6432/wallet?sslmode=disable` | **Required, no default in the code.** Connection string of the role `wallet` through PgBouncer, to its alias `wallet`. The service connects by it, and `make load` gives it to the service it starts. |
| `WALLET_POSTGRES_POOL_MAX_CONNS` | `10` | Most connections the pool of the requests opens; above zero. PgBouncer lets in 40 clients of the alias `wallet`, room for 4 replicas. |
| `WALLET_WORKER_POSTGRES_DSN` | `postgres://wallet:wallet@127.0.0.1:6432/wallet_worker?sslmode=disable` | **Required, no default in the code.** Connection string of the background work of the service, to the alias `wallet_worker`. `make load` gives it to the service it starts. |
| `WALLET_WORKER_POSTGRES_POOL_MAX_CONNS` | `4` | Most connections the pool of the background opens; above zero. PgBouncer lets in 16 clients of the alias, room for 4 replicas. |
| `WALLET_SETTLEMENT_POSTGRES_DSN` | `postgres://wallet:wallet@127.0.0.1:6432/wallet_settlement?sslmode=disable` | **Required, no default in the code.** Connection string of the handlers of `settlement.events`, to the alias `wallet_settlement`. `make load` gives it to the service it starts. |
| `WALLET_SETTLEMENT_POSTGRES_POOL_MAX_CONNS` | `4` | Most connections the pool of the settlements opens; one fewer handlers of `settlement.events` work at once; at least 2. PgBouncer lets in 16 clients of the alias, room for 4 replicas. |
| `WALLET_KAFKA_BROKERS` | `localhost:9092` | The brokers of Kafka, separated by commas. |
| `WALLET_CURRENCIES` | `USD,EUR,USDT` | The currencies the service takes; a request in another one is refused with `INVALID_ARGUMENT`. |
| `WALLET_STAKE_MIN`, `WALLET_STAKE_MAX` | `1`, `1000` | The bounds of a stake, the same numbers in every currency; a stake outside them is refused with `LIMIT_EXCEEDED`. |
| `WALLET_LINE_STALE_AFTER` | `5s` | How far behind `line.odds` the copy of the line may be before a bet on a selection is refused with `LINE_STALE`. |
| `WALLET_IDEMPOTENCY_WAIT` | `100ms` | How long `PlaceBet` waits for another request with the same key before it answers `ABORTED`; at least 1 ms. |
| `WALLET_IDEMPOTENCY_TTL` | `24h` | How long the key of a `PlaceBet` is kept. |
| `WALLET_POSTGRES_MIGRATE_DSN` | `postgres://wallet:wallet@127.0.0.1:5432/pocketbook?sslmode=disable` | **Required by `make migrate`.** Connection string of the same role to PostgreSQL directly; `make migrate` gives it to goose. |
| `WALLET_LOAD_POSTGRES_DSN` | `postgres://wallet:wallet@127.0.0.1:6432/wallet_load?sslmode=disable` | **Required by `make load`.** Connection string of the same role through PgBouncer, to the alias of the load harness: it waits by it for the players of a run to reach the service, and checks the bets at the end. |
| `WALLET_POSTGRES_PASSWORD` | `wallet` | Password the stand gives the role `wallet` when it creates it, and PgBouncer knows it by. Read by the stand only; the connection strings repeat it. |
| `PGBOUNCER_STATS_PASSWORD` | `pgbouncer_stats` | Password of the account of the console of statistics of PgBouncer. Read by the stand only. |
| `PGBOUNCER_STATS_DSN` | `postgres://pgbouncer_stats:pgbouncer_stats@127.0.0.1:6432/pgbouncer?sslmode=disable` | **Required by `make load`.** Connection string of that console; the harness reads the waits of the pools there. |
| `TRACE_SAMPLING_DECISION_WAIT` | `30s` | How long the Collector waits before it decides whether to keep a trace. |
| `TRACE_SAMPLING_SLOW_THRESHOLD_MS` | `500` | Traces slower than this are always kept. |
| `TRACE_SAMPLING_REST_PERCENT` | `10` | Share of the remaining traces that is kept. Traces with an error are always kept. |

`make` creates `.env` only when it is missing. After a pull that changed `.env.example`,
an old `.env` lacks the new lines: remove it and let `make` create it again. With a stale
one `make up` stops in docker compose, before any container, with `required variable
PGBOUNCER_PORT is missing a value`; on a stand that is already up, `make migrate` stops
with `migrate: WALLET_POSTGRES_MIGRATE_DSN is not set`.

The rows down to `WALLET_IDEMPOTENCY_TTL` are the configuration of the service. It is one struct, `Config` in
`internal/wallet/service.go`: the tag `env` of a field names its variable and the tag
`envDefault` its default. The service fills the struct from its environment once, when it
starts, with [caarlos0/env](https://github.com/caarlos0/env). The rules the configuration
checks beyond the type of a field are in the method `Validate()` of the struct: the
timeouts, the interval and the sizes of the pools are above zero, there is a broker and a
currency, the bounds of a stake are decimal numbers, the least above zero and the most
not below it.

- A variable that is set but empty gives the default, like a variable that is not set.
  For the two connection strings, which have no default, both stop the service.
- A value the service cannot use stops it at start: it exits with code 1 and prints one
  JSON line that says why.
- The connection string never reaches a log line, a span or an error. A string that is
  not a connection string is reported as `WALLET_POSTGRES_DSN: not a connection string of
  PostgreSQL` and no more: the error of the driver would quote the string. A database
  that cannot be reached is reported with the user, the database and the address, without
  the password.
- The two pools of connections open up to `WALLET_POSTGRES_POOL_MAX_CONNS` and
  `WALLET_WORKER_POSTGRES_POOL_MAX_CONNS` connections, to PgBouncer. The topics are those
  of the stand, `line.odds`, `player.events`, `bet.events` and `wallet.events`, and the
  consumer group of `player.events` is `wallet-player`: no variable changes them.

`(set -a; . ./.env; WALLET_SHUTDOWN_TIMEOUT='ten seconds' go run ./cmd/wallet)` prints
this line on stdout (`go run` adds an `exit status 1` of its own on stderr):

```json
{"time":"2026-12-09T17:14:03.297463Z","level":"ERROR","msg":"wallet-service failed","error":"env: parse error on field \"ShutdownTimeout\" of type \"time.Duration\": unable to parse duration: time: invalid duration \"ten seconds\""}
```

A value that cannot be read is reported by the library: the line names the field of the
struct, `ShutdownTimeout` here, not the variable, and quotes the value. A missing
connection string is reported by the library too, by the name of the variable:
`env: environment variable "WALLET_POSTGRES_DSN" should not be empty`. A broken rule is
reported under the name of the variable: `WALLET_SHUTDOWN_TIMEOUT: must be positive`.
All three stop the service before it listens.

The address and the traces endpoint are plain strings to the configuration, which takes
any value. One the service cannot use is reported by the code that uses it, and the line
names neither the field nor the variable: its `error` starts with `listen on` for the
address and with `set up telemetry` for the endpoint. The endpoint is checked after the
service has taken its port, and the database after the endpoint: the service waits up to
10 seconds for it to answer, and the `error` of a database that does not starts with
`reach PostgreSQL`.

| Port | Who listens | Variable |
| --- | --- | --- |
| 8081 | `wallet` service, on the host | `WALLET_HTTP_ADDR`; fixed under `make load` |
| 8082 | `line` service, on the host | `LINE_HTTP_ADDR` |
| 8083 | `feed-simulator`, on the host | `FEED_HTTP_ADDR` |
| 9081 | `wallet` service, gRPC, on the host | `WALLET_GRPC_ADDR`; `make load` gives it to the harness and the service |
| 8084 | `bff`, the REST API, on the host | `BFF_HTTP_ADDR`; `0.0.0.0:8084` under `make load` and `make e2e`, for `web-proxy` |
| 8085 | `bff`, `/healthz` and `/metrics`, on the host | `BFF_ADMIN_ADDR`; `0.0.0.0:8085` under `make load`, for Prometheus |
| 8086 | `realtime`, the WebSocket `GET /ws`, on the host | `REALTIME_HTTP_ADDR`; `0.0.0.0:8086` under `make load`, for `web-proxy` |
| 8087 | `realtime`, `/healthz` and `/metrics`, on the host | `REALTIME_ADMIN_ADDR`; `0.0.0.0:8087` under `make load`, for Prometheus |
| 8088 | `settlement`, `/healthz` and `/metrics`, on the host | `SETTLEMENT_ADMIN_ADDR`; `0.0.0.0:8088` under `make load`, for Prometheus |
| 8090 | `site`, the pages of the site of the brands, on the host | `SITE_HTTP_ADDR`; `0.0.0.0:8090` under `make load` and `make e2e`, for `web-proxy` |
| 8091 | `site`, `/healthz` and `/metrics`, on the host | `SITE_ADMIN_ADDR`; `0.0.0.0:8091` under `make load` and `make e2e`, for Prometheus |
| 5432 | PostgreSQL | `POSTGRES_PORT`, and the port inside `WALLET_POSTGRES_MIGRATE_DSN` and `SETTLEMENT_POSTGRES_MIGRATE_DSN` |
| 6432 | PgBouncer | `PGBOUNCER_PORT`, and the port inside `WALLET_POSTGRES_DSN`, `WALLET_WORKER_POSTGRES_DSN`, `WALLET_SETTLEMENT_POSTGRES_DSN`, `WALLET_LOAD_POSTGRES_DSN`, `SETTLEMENT_POSTGRES_DSN` and `PGBOUNCER_STATS_DSN` |
| 9092 | Kafka | `KAFKA_PORT`; `make load` tells the harness to reach Kafka at `localhost:<KAFKA_PORT>` |
| 6379 | Redis | `REDIS_PORT` |
| 8080 | Keycloak | `KEYCLOAK_PORT` |
| 4318 | Collector, OTLP over HTTP | `OTELCOL_OTLP_HTTP_PORT` |
| 13133 | Collector, health | `OTELCOL_HEALTH_PORT` |
| 9090 | Prometheus | `PROMETHEUS_PORT` |
| 3000 | Grafana | `GRAFANA_PORT` |
| 3100 | Loki | `LOKI_PORT` |
| 3200 | Tempo | `TEMPO_PORT` |
| 8000 | `web-proxy`: `brand-a.localhost`, `brand-b.localhost` and `bo.localhost`, one origin each for the site, BFF under `/api/` and realtime-service under `/ws` | `WEB_PROXY_PORT`, fixed at 8000: an origin is its scheme, host and port, and `BFF_WEB_ORIGINS`, `REALTIME_ALLOWED_ORIGINS`, `BFF_STAFF_REDIRECT_URL` and the address of the callback of the staff in the realm all name 8000; another port takes all of them changed with it |

When another program already holds a port of the stand, change it in `.env`. The port of
PostgreSQL is written there five times: in `POSTGRES_PORT`, which the stand publishes,
inside the three migration strings, by which goose connects, and in
`CANARY_POSTGRES_DSN`, by which the canary of `make load` reads the stand. The port of PgBouncer is
in `PGBOUNCER_PORT` and inside the seven connection strings that go through it. Change them
together, or they connect to the old port. The same holds for `POSTGRES_DB`, for the
passwords of the roles, `WALLET_POSTGRES_PASSWORD`, `SETTLEMENT_POSTGRES_PASSWORD` and `PLAYER_POSTGRES_PASSWORD`,
and for that of the console, `PGBOUNCER_STATS_PASSWORD`. The accounts of the stand
(`POSTGRES_USER`, `KEYCLOAK_ADMIN_USER`, `GRAFANA_ADMIN_USER` and their passwords) are in
`.env.example` as well.

Port 8081 is not changed there. The service does not read `.env`: started by hand, it
listens where `WALLET_HTTP_ADDR` in its own environment says. `make load` always starts
the service on `0.0.0.0:8081`, whatever `.env` and the environment say, so that
Prometheus inside the stand can scrape it at `host.docker.internal:8081`. A load run
therefore needs port 8081 free.

### line-service and feed-simulator

The two programs read their configuration the same way as `wallet-service`: `Config` in
`internal/line/service.go` and in `internal/feedsim/service.go`, filled from the
environment by the tags, with the defaults of `.env.example` and a `Validate()` that names
the variable of a broken rule. Neither reads `.env` itself:

```bash
(set -a; . ./.env; go run ./cmd/line)            # needs LINE_REDIS_PASSWORD
(set -a; . ./.env; go run ./cmd/feed-simulator)  # needs FEED_SEED
```

| Variable | Value in `.env.example` | Meaning |
| --- | --- | --- |
| `LINE_HTTP_ADDR` | `127.0.0.1:8082` | `/healthz`, 200 once the line is read back, and `/metrics`. |
| `LINE_SHUTDOWN_TIMEOUT` | `10s` | Time the service has to stop. |
| `LINE_KAFKA_BROKERS` | `localhost:9092` | The brokers of Kafka. |
| `LINE_MARGIN` | `0.05` | The margin of the house: `raw / (1 + margin)`, rounded down to two places, 1.01 at the least; from 0 up to 1. |
| `LINE_SUSPEND_AFTER` | `10s` | How long the feed may be silent about a match before its open selections are suspended; 1 s at least. |
| `LINE_REMOVE_AFTER` | `30s` | How long a market with its result stays in the line before its tombstones; more than 6 s, the commit interval and the commit timeout of the consumer of the feed. |
| `LINE_FORGET_AFTER` | `10m` | How long the feed may be silent about a match before it is forgotten with its tombstones; longer than the two above, and than `FEED_SILENCE`, which a test of `cmd/line` checks in `.env.example`. |
| `LINE_CATALOG_SYNC_INTERVAL` | `1s` | How often the changes of the line are written to the catalog. |
| `LINE_NAMES_TTL` | `6h` | How long the names of a match and of its selections stay in Redis for the history of bets; at least 1 s. Thirty days in the code; six hours on the stand, whose Redis has 64 MiB (DEC-100174): a test of `internal/line/catalog` measures what a match costs and checks that the feed of `.env.example` named for this long fits half of it. |
| `LINE_REDIS_ADDR`, `LINE_REDIS_USER`, `LINE_REDIS_TIMEOUT` | `localhost:6379`, `line`, `2s` | The Redis of the stand, the ACL user of the service, the time a connection, read or write has. |
| `LINE_REDIS_PASSWORD` | `line` | **Required, no default in the code.** Password of the user `line`; the stand gives it to Redis too. |
| `LINE_REDIS_POOL_SIZE` | `4` | Most connections the service opens to Redis: its share of `maxclients`. |
| `FEED_SEED` | `1` | **Required, no default in the code.** The scenario: one number names the whole feed. |
| `FEED_RATE` | `100` | `OddsReceived` a second; the results come on top. |
| `FEED_EVENTS`, `FEED_MARKETS`, `FEED_SELECTIONS` | `50`, `5`, `2` | Matches live at a time, markets of a match, selections of a market. |
| `FEED_EVENT_LIFETIME` | `120s` | How long a match lives before its results; turned into updates by `FEED_RATE`. |
| `FEED_SILENT_SHARE`, `FEED_SILENCE` | `0.10`, `20s` | The share of matches the feed falls silent about once, and for how long. |
| `FEED_REPEAT_SHARE`, `FEED_STALE_SHARE` | `0.05`, `0.05` | Updates sent again as they were, and with the version before. |
| `FEED_RAW_ODDS_MIN`, `FEED_RAW_ODDS_MAX` | `1.10`, `8.00` | The bounds of the raw odds. |
| `FEED_RESULT_CORRECTION_SHARE`, `FEED_RESULT_CORRECTION_DELAY` | `0`, `10s` | The share of markets whose result comes again as version 2 with another winner, and how long after version 1; at least one step of `FEED_RATE`. A void market gets the winner it would have had, a market of one selection becomes void. At the stop the corrections still due go out after the last results. |
| `FEED_KAFKA_BROKERS`, `FEED_HTTP_ADDR`, `FEED_SHUTDOWN_TIMEOUT` | `localhost:9092`, `127.0.0.1:8083`, `10s` | The brokers, `/healthz` and `/metrics`, the time to stop and publish the last results. |

The topics of both are those of the stand: no variable changes them. `make load` starts
both with values of its own (see [Soak numbers](#soak-numbers)).

### settlement-service

The same way again: `Config` in `internal/settlement/service.go`, the defaults of
`.env.example`, a `Validate()` that names the variable of a broken rule.

```bash
(set -a; . ./.env; go run ./cmd/settlement)   # needs SETTLEMENT_POSTGRES_DSN
```

| Variable | Value in `.env.example` | Meaning |
| --- | --- | --- |
| `SETTLEMENT_ADMIN_ADDR` | `127.0.0.1:8088` | `/healthz`, 200 while the service runs, and `/metrics`. The service has no API. |
| `SETTLEMENT_SHUTDOWN_TIMEOUT` | `10s` | Time the service has to let its work end, commit its offsets and export its spans. |
| `SETTLEMENT_POSTGRES_DSN` | `postgres://settlement:settlement@127.0.0.1:6432/settlement?sslmode=disable` | **Required, no default in the code.** The role `settlement` through PgBouncer, to its alias. |
| `SETTLEMENT_POSTGRES_POOL_MAX_CONNS` | `10` | Most connections the pool opens. |
| `SETTLEMENT_RESULT_HANDLERS`, `SETTLEMENT_BET_HANDLERS` | `2`, `4` | How many handlers of `feed.results` and of `bet.events` work on the database at once; with the 3 connections of the outbox and of a scrape they must fit into the pool, or the service does not start. |
| `SETTLEMENT_BATCH_SIZE` | `200` | Bets one page of a job settles, in one transaction. |
| `SETTLEMENT_KAFKA_BROKERS` | `localhost:9092` | The brokers of Kafka. |
| `SETTLEMENT_POSTGRES_MIGRATE_DSN` | `postgres://settlement:settlement@127.0.0.1:5432/pocketbook?sslmode=disable` | The migrations of the service and of its two shared packages, to PostgreSQL directly; `make migrate` gives it to goose. |
| `SETTLEMENT_POSTGRES_PASSWORD` | `settlement` | The password of the role; the stand gives it to PostgreSQL and PgBouncer. |

Its topics and groups are those of the stand: `feed.results` in the group
`settlement-results`, `bet.events` in the group `settlement-bets`, `settlement.events` out.

### player-service

`Config` in `internal/player/service.go`, the defaults of `.env.example`, a `Validate()`
that names the variable of a broken rule.

```bash
(set -a; . ./.env; go run ./cmd/player)   # needs PLAYER_POSTGRES_DSN and the two keys
```

| Variable | Value in `.env.example` | Meaning |
| --- | --- | --- |
| `PLAYER_ADMIN_ADDR` | `127.0.0.1:8089` | `/healthz`, 200 while the service runs, and `/metrics`. |
| `PLAYER_GRPC_ADDR` | `127.0.0.1:9089` | `PlayerService` and the gRPC health service, `SERVING` from the start. Only BFF calls it. |
| `PLAYER_GRPC_DEFAULT_TIMEOUT` | `5s` | The deadline of a call whose caller set none. |
| `PLAYER_GRPC_MAX_CONCURRENT_STREAMS` | `64` | Calls a connection runs at once. |
| `PLAYER_GRPC_MAX_MESSAGE_BYTES` | `16384` | The largest request the server reads; a larger one is `RESOURCE_EXHAUSTED`. |
| `PLAYER_SHUTDOWN_TIMEOUT` | `10s` | Time the service has to finish its calls and export its spans. |
| `PLAYER_POSTGRES_DSN` | `postgres://player:player@127.0.0.1:6432/player?sslmode=disable` | **Required, no default in the code.** The role `player` through PgBouncer, to its alias. |
| `PLAYER_POSTGRES_POOL_MAX_CONNS`, `PLAYER_MAX_IN_FLIGHT` | `5`, `2` | The pool, and the calls that work on the database at once; with the 3 connections of the outbox and of a scrape they must fit, or the service does not start. |
| `PLAYER_KAFKA_BROKERS` | `localhost:9092` | The brokers the relay sends `player.events` to. |
| `PLAYER_CURRENCIES` | `USD,EUR,USDT` | The currencies a player registers in: those of wallet-service. |
| `PLAYER_SIGNUP_TTL` | `24h` | How long an unfinished registration, whose login BFF has not made, holds its email; the next sign-up with that email after it erases the registration and takes the email. |
| `PLAYER_MASTER_KEY`, `PLAYER_BLIND_INDEX_KEY` | placeholders of the stand | **Required, no default in the code.** The two secrets the keys are derived from, 32 bytes each at least and different. The values of `.env.example` protect nothing. |
| `PLAYER_POSTGRES_MIGRATE_DSN` | `postgres://player:player@127.0.0.1:5432/pocketbook?sslmode=disable` | The migrations of the service and of its outbox, to PostgreSQL directly. |
| `PLAYER_POSTGRES_PASSWORD` | `player` | The password of the role; the stand gives it to PostgreSQL and PgBouncer. |

BFF reaches it at `BFF_PLAYER_GRPC_ADDR` (`127.0.0.1:9089`) with a deadline of
`BFF_PLAYER_TIMEOUT` (1 s). It makes and removes the logins of the players through
`BFF_KEYCLOAK_ADMIN_URL` with a token from `BFF_KEYCLOAK_TOKEN_URL` for the client
`BFF_KEYCLOAK_ADMIN_CLIENT_ID` (`pocketbook-bff-admin`) and its secret
`KEYCLOAK_BFF_ADMIN_CLIENT_SECRET`, and signs a player in and renews its tokens at the same
endpoint through `BFF_KEYCLOAK_SIGNIN_CLIENT_ID` (`pocketbook-bff-signin`) and
`KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET`; each call within `BFF_KEYCLOAK_TIMEOUT` (750 ms), two
connections at the most. BFF refuses to start when the calls of its longest request do
not fit, one after another, each to its own deadline, into the deadline of a request.
`POST /signup` makes one call of Redis, the limit of its address (`BFF_REDIS_TIMEOUT`,
1 s); three of player-service, `Register`, `RecordLogin` and `FinishRegistration`; and
seven of Keycloak: a token and the organization of the brand, then a token, the user, its
search and its password when a repeat finds it made with no id recorded, and the
membership of the brand: 1 + 3 × 1 + 7 × 0.75 = 9.25 of 9.5 s. That is at most 7 calls
of Keycloak, and 8 in a rare recovery: a recorded user the realm no longer has (404 to its
new password), made anew, 409 because the realm has another user of its name, then its
search, its password and the membership. The budget stays 7: when every call takes its whole timeout, the deadline of
the request cuts that last call, the client gets 503 `SIGNUP_NOT_FINISHED`, and the repeat
with the same `Idempotency-Key` finishes, since the id the search found is recorded
before the membership. `POST /signin` makes three of
Redis, one of player-service and one of Keycloak. The 2 s of `BFF_PLAYER_TIMEOUT` and
`BFF_KEYCLOAK_TIMEOUT` before round 3 of the stage no longer fit: a `.env` made before
it takes the values of `.env.example`.

## Pinned versions

| What | Version | Where it is pinned |
| --- | --- | --- |
| Go | 1.27.5 | `go.mod` |
| golangci-lint | v2.15.0 | `Makefile` |
| buf | v1.76.0 | `Makefile` |
| sqlc | v1.31.1 | `Makefile`; built without cgo, so it needs no C compiler |
| protoc-gen-go | v1.36.12 | `Makefile`; the same version as `google.golang.org/protobuf` in `go.mod` |
| protoc-gen-go-grpc | v1.6.2 | `Makefile` |
| goose | v3.30.2 | `Makefile`; the same version as the library `github.com/pressly/goose/v3` in `go.mod`, which the tests apply the migrations with |
| pgx | v5.13.0 | `go.mod` |
| shopspring/decimal | v1.6.0 | `go.mod` |
| franz-go, the Kafka client | v1.22.4, with its admin package `kadm` v1.20.1 | `go.mod` |
| testcontainers-go and its `postgres` module | v0.45.0 | `go.mod` |
| k6 | v2.4.0 | `Makefile` |
| kind | v0.33.0 | `Makefile` |
| tflint | v0.66.0 | `Makefile` |
| dupl | v1.1.0 | `Makefile` |
| Terraform | 1.17.3 | `Makefile`, with the SHA-256 of the archive for macOS and Linux, arm64 and amd64 |
| Terraform provider `tehcyx/kind` | 0.13.0 | `infra/envs/local/01-platform/versions.tf` and `.terraform.lock.hcl` |
| kind node image | `kindest/node:v1.37.0`, by digest | `infra/envs/local/01-platform/variables.tf` |
| Helm (`make lint` of the chart) | v4.3.3 | `Makefile`, with the SHA-256 of the archive for macOS and Linux, arm64 and amd64 |
| promtool (`make lint` of the alert rules) | 3.17.0, the Prometheus of kube-prometheus-stack 96.8.2 | `Makefile`, with the SHA-256 of the archive of Prometheus for macOS and Linux, arm64 and amd64 |
| Terraform providers `hashicorp/kubernetes`, `hashicorp/helm`, `hashicorp/random` | 3.6.0, 3.3.0, 3.9.1 | `versions.tf` and `.terraform.lock.hcl` of each layer |
| Charts Strimzi, CloudNativePG, kube-prometheus-stack | 1.4.0, 0.30.0, 96.8.2 | `infra/envs/local/01-platform/operators.tf`, `infra/envs/local/02-data/main.tf` |
| Images of the kind stand | Go 1.27.5, Node 26.15.0, nginx 1.30.9, distroless static, PostgreSQL 19.0 of CloudNativePG, by digest | `Dockerfile`, `infra/envs/local/02-data/main.tf` |
| PostgreSQL | 19.0 | `deploy/compose/compose.yaml`; the tests take the same image, and a test fails when the two differ |
| Kafka | 4.4.0 | `deploy/compose/compose.yaml`; the tests take the same image, as with PostgreSQL |
| Redis | 8.12.2 | `deploy/compose/compose.yaml` |
| Keycloak | 26.8.2 | `deploy/compose/compose.yaml` |
| OpenTelemetry Collector (contrib) | 0.166.0 | `deploy/compose/compose.yaml` |
| Prometheus | v3.16.0 | `deploy/compose/compose.yaml` |
| Grafana | 13.4.0 | `deploy/compose/compose.yaml` |
| Loki | 3.7.11 | `deploy/compose/compose.yaml` |
| Tempo | 3.1.1 | `deploy/compose/compose.yaml` |
| GitHub Actions and the runner image | by commit; `ubuntu-26.04` | `.github/workflows/ci.yml` |

All tools but Terraform, Helm and promtool are built with `go install <package>@<version>`. Terraform cannot
be built that way, so `make` downloads the official archive from
`releases.hashicorp.com` and installs it only when its SHA-256 equals the one recorded in
the `Makefile`; Helm the same way, from `get.helm.sh`, and promtool out of the release
archive of Prometheus on GitHub. promtool follows the version of Prometheus that
kube-prometheus-stack runs: a new chart takes a new promtool with it.

To move to another version:

- A tool: change its version in the `Makefile`. For Terraform also replace the four
  checksums with the lines of `terraform_<version>_SHA256SUMS` and set the same version in
  `versions.tf`.
- protoc-gen-go: it is released together with the library the generated code calls, so
  change it together with `google.golang.org/protobuf` in `go.mod`.
- The provider: change the version in `versions.tf`, then record the checksums for all
  four platforms:

  ```bash
  bin/terraform -chdir=infra/envs/local/01-platform init -upgrade
  bin/terraform -chdir=infra/envs/local/01-platform providers lock \
    -platform=darwin_arm64 -platform=darwin_amd64 \
    -platform=linux_arm64 -platform=linux_amd64
  ```

  The provider has kind built in and kind supports only the node images of its own
  release, so take the tag and the digest of the node image from the release notes of
  that kind version.

## Contracts

What the services say to each other is written down as Protobuf files in `proto/` and
checked by buf: the gRPC API BFF calls and the events that travel through Kafka.

| File in `proto/pocketbook/` | What it holds |
| --- | --- |
| `wallet/v1/wallet_service.proto` | `WalletService`: `PlaceBet`, `GetBet`, `ListBets`, `VoidBet`, `GetBalance`, `Deposit`, `SettleBetManually`, `ListEntries`, `GetBrand`, `UpdateBrand`, `GetPublicBrand`, `ListBrands`. |
| `player/v1/player_service.proto` | `PlayerService`: `Register`, `RecordLogin`, `FinishRegistration`, `FindPlayer`, `ListPlayers`, `GetProfile`, `SetLimits`, `SubmitKyc`, `Erase`. |
| `events.proto` in `feed/v1/`, `line/v1/`, `player/v1/`, `bet/v1/`, `wallet/v1/` and `settlement/v1/` | The events of the table below: every top-level message of these files is an event. In `line/v1/` and `wallet/v1/` the file also declares the enum its event uses. |
| `common/v1/envelope.proto` | `Envelope`, the first field of every event. |
| `common/v1/outcome.proto`, `common/v1/event_state.proto`, `bet/v1/bet.proto`, `player/v1/player.proto` | What methods and events share: the outcome, the state of a match, the bet, the profile and the limits of a player. |

A proto package is `pocketbook.<domain>.v1` and lives in `proto/pocketbook/<domain>/v1/`.
Its Go package is `github.com/MoloF/pocketbook/gen/pocketbook/<domain>/v1`.

| Topic | Events | Key |
| --- | --- | --- |
| `feed.odds` | `OddsReceived` | `event_id` |
| `feed.results` | `ResultReported` | `event_id` |
| `feed.events` | `EventDescribed` | `event_id` |
| `line.odds` | `LineUpdated` | `selection_id` |
| `player.events` | `PlayerUpdated` | `player_id` |
| `bet.events` | `BetAccepted`, `BetSettlementApplied`, `BetVoided` | `player_id` |
| `wallet.events` | `BalanceChanged` | `player_id` |
| `settlement.events` | `BetSettled` | `player_id` |

The stand declares these eight topics: see [Topics](#topics).

What every contract follows:

- An event is a message of its own and starts with the `Envelope`: `event_id` (a UUID v7),
  `entity_version`, `brand_id` and `occurred_at`. The bytes of an event do not say which
  event they are. The Kafka header `event-type` does: it carries the full name of the
  message, `pocketbook.bet.v1.BetAccepted` for one. `pkg/outbox` takes the name from the
  message itself when it stores an event, and the consumer of `pkg/kafkax` finds the
  handler of a message by it.
- `entity_version` is the version of the entity the event is about. `LineUpdated` and
  `PlayerUpdated` carry the whole state of a selection and of a player, and a consumer
  applies a state only when its version is greater than the one it has.
- Amounts, odds and limits are decimal strings such as `"12.50"`. `float` and `double` are
  forbidden, and a test fails on a field of either type.
- Identifiers are UUIDs in their text form, times are `google.protobuf.Timestamp`,
  versions are `int64`.
- Every gRPC request starts with `brand_id` and `player_id`.
- `PlaceBet` answers a bet refused by a business rule with a normal response that carries
  one of six codes, not with a gRPC error.
- Personal data is in the gRPC API of `player-service` only: `full_name`, `email` and
  `document_number`. No event has a field with one of these names, and a test checks it.
- The contracts say nothing about Go: the import path of the generated code is set in
  `buf.gen.yaml`.

### The generated code is not in the repository

`gen/` is ignored by git. The repository holds the contracts, and the Go code is generated
from them by buf with the plugins `protoc-gen-go` and `protoc-gen-go-grpc`, which `make`
installs into `./bin` like every other tool.

- `make test`, `make lint`, `make proto` and `make load` generate the code first, every
  time, with one and the same step of the `Makefile`. The generation needs nothing: it
  works on a fresh clone, without a database. It empties `gen/` and writes it again, so
  the code there is always what the contracts say now. A contract that does not compile
  stops it with the error of buf, and `gen/` stays as it was.
- The same step generates the Go code of the SQL queries. sqlc reads
  `internal/wallet/sqlc.yaml`, checks every query in `internal/wallet/ledger/queries.sql`
  and `internal/wallet/store/queries.sql` against the tables the migrations create, and
  writes the packages `internal/wallet/ledger/ledgerdb` and
  `internal/wallet/store/betdb`, which git ignores like `gen/`. settlement-service and
  player-service do the same into `store/settlementdb` and `store/playerdb`. A query that
  names a column or a table the migrations do not create stops the step. The
  configuration is one file per service, and sqlc knows only the tables listed in it: a
  query into the schema of another service does not compile.
- The three shared packages that own tables get the code of their queries the same way,
  each from a configuration of its own: `pkg/outbox/sqlc.yaml` gives `pkg/outbox/outboxdb`,
  `pkg/inbox/sqlc.yaml` gives `pkg/inbox/inboxdb` and `pkg/idem/sqlc.yaml` gives
  `pkg/idem/idemdb`. All are ignored by git.
- `internal/<service>/sqlc_schema.sql` creates the schemas of a service, `wallet` and
  `bet` for wallet-service, and is read by sqlc only. The migrations create no schema
  (the stand does), and sqlc has to be told the schema exists.
- Go and an editor generate nothing. On a fresh clone `go run ./cmd/wallet`,
  `go build ./...`, `go vet ./...`, a plain `go test ./...` and the editor stop at the
  packages that import generated code: the services, `pkg/outbox`, `pkg/inbox` and
  `pkg/idem`, the load harness, and
  `proto`, the tests of the contracts. Go reports `no required module provides package
  github.com/MoloF/pocketbook/internal/wallet/ledger/ledgerdb`, or the same for
  `.../gen/pocketbook/bet/v1` at the import in `proto/contracts_test.go`, and advises
  `go get`. Do not follow the advice: the package is not missing from a module, it has
  not been generated yet. Run `make proto` once after cloning, and again after a contract
  or a query changed. It generates the code before it checks anything. On a clone without
  a local branch `main` the command therefore leaves the code in place and still fails,
  with `make: *** [proto] Error 1` and exit code 2, because it has nothing to compare the
  contracts with: the generation succeeded, the check did not run.
  `git fetch origin main:main` creates the branch.
- Run `go mod tidy` only while `gen/` and the packages of query code are there. The
  services, their tests and the tests of the contracts import the generated packages,
  and without them the command fails.

### Changing a contract

1. Edit the `.proto` file. A field, a message, an enum value or a method may be added.
   Nothing may be removed, renamed, moved to another file or given another type or
   number.
2. Run `make proto`. It generates the code, checks the contracts with `buf lint` under the
   rules `STANDARD` and compares them with the local branch `main` under the rules `FILE`.
   When all is in order it prints the command of the generation, `bin/buf generate`, and
   nothing else; while the local `main` has no contracts to compare with, two more lines
   say so (see below).
3. Run `make test`. A new method or event has to be added to the tables in
   `proto/contracts_test.go`: the test fails on a method or event the tables do not name.
4. Commit the `.proto` files. There is nothing to commit from `gen/`.

A breaking change stops `make proto` with a non-zero exit code and the line buf prints
about it: the file, the line and the column in it, and what was broken. For the field
`stake` deleted from `PlaceBetRequest`:

```text
proto/pocketbook/wallet/v1/wallet_service.proto:<line>:<column>:Previously present field "5" with name "stake" on message "PlaceBetRequest" was deleted.
```

Moving a message to another file is a breaking change too, so the layout of `proto/` is
final once it is merged. A contract that has to change incompatibly becomes a new
package, `v2`, next to the old one.

`make proto` compares with the branch `main` of your clone. It names the branch in full,
`refs/heads/main`, to git and to buf, so a tag called `main` is never taken for it:

- Without that branch it stops with `proto: no local branch main to check the contracts
  against` and prints the command that creates it. From any other branch,
  `git fetch origin main:main` creates the branch or brings it up to date.
- When git cannot read the branch, it stops after the error of git with `proto: git could
  not list the files of the local branch main, the contracts were not checked for
  breaking changes`.
- A local `main` that is behind hides nothing from CI: for a pull request the workflow
  fetches `main` anew before `make proto`. That run is the barrier.
- While the local `main` has no contracts at all, there is nothing to compare with. The
  step is skipped, and `make proto` says so in two lines: `proto: the local branch main
  has no contracts, the check for breaking changes is skipped` and `If the local branch
  is behind origin/main, bring it up to date with: git fetch origin main:main`. Once the
  contracts are merged, a skip can only mean a local `main` that is behind.

`proto/breaking_test.go`, a part of `make test`, proves that the barrier works. Every case
changes a copy of the contracts and has buf compare it with an untouched copy under the
`buf.yaml` of the repository:

- A breaking change has to be rejected with exit code 100 and the name of the rule it
  broke: a field, a method, a message or an enum value deleted; a field renamed,
  renumbered, given another type or taken out of its `oneof`; two fields that swap their
  numbers; a message moved to another file; a file moved to another package.
- An addition has to be accepted: a new field, method, message, enum value or file.
- A second test breaks every contract file in turn, so no file can be taken out of the
  check unnoticed.

## Ledger

`internal/wallet/ledger` moves money between accounts. An operation is one row of
`wallet.ledger_tx` and its entries in `wallet.ledger_entries`; a transfer is two entries
with the same amount and opposite signs, so money is never created or lost, only passed
on.

| Operation | Function | From → to |
| --- | --- | --- |
| Deposit | `Deposit` | `house:deposits` → `player:cash` |
| Hold for a bet | `Reserve` | `player:cash` → `player:hold` |
| Release of a hold | `Release` | `player:hold` → `player:cash` |
| Loss | `Lose` | `player:hold` → `house:bets` |
| Win | `Win` | `player:hold` → `house:bets` for the stake, then `house:bets` → `player:cash` for the payout |
| Resettlement | `Resettle` | the difference to what the bet has paid: `house:bets` → `player:cash`, or back |
| Void after settlement | `Void` | the difference between the stake and what the bet has paid, the same way (DEC-100136) |

- A function works in the transaction of its caller and neither commits nor rolls back.
  `PlaceBet` holds the stake with `Reserve` and `Deposit` tops up the cash, each in the
  transaction of its request; the settlements call `Lose`, `Win` and `Resettle`, and
  `VoidBet` calls `Release` for a bet that is not settled and `Void` for one that is.
- Money is `money.Amount` from `pkg/money`: a decimal with at most 18 places before and 18
  after the point, as `numeric(36,18)` holds it. The type has no way to take or give a
  float, and the linter forbids the float functions of the decimal library everywhere
  else.
- A player has a balance in every currency it has had money in, and the balances have
  nothing to do with each other: no rates, no conversion. An operation works in the one
  currency its caller names. A bet is released and settled in the currency, for the
  amount and by the player it was held with.
- Every operation is idempotent by its key: the same call again returns the first
  operation and writes nothing. A bet is held once, released once and voided once
  (`void:<bet_id>`), and settled once by one version of its result, whatever the
  outcome. The ledger does not know which version is the latest: the bets do. The unique indexes of `wallet.ledger_tx`
  keep these rules, not a lookup in the code.
- The cash and the hold of a player never go below zero: the debit and its check are one
  `UPDATE`, and the table has a `CHECK` behind it. What a resettlement or a void has to
  take back and the cash no longer holds goes to the debt account of the player
  (DEC-100066); nothing pays a debt off by itself.
- The five refusals, `ErrInsufficientFunds`, `ErrKeyReused`, `ErrNotHeld`, `ErrHoldClosed`
  and `ErrNotSettled`, are answers: nothing was written, and the transaction of the caller
  stays usable. Any other error is a failed SQL command and leaves a transaction that can
  only be rolled back.
- The house accounts have entries and no balance: every bet of a brand touches the same
  house account, and with a balance to update they would all queue up on one row.
- Every debit and credit of an account adds one to its `version`. The balance of a player
  in a currency is its cash and its hold, and its version, which `BalanceChanged`
  carries, is the sum of the versions of the two: it grows with every operation that
  changes either and never goes back. Every operation locks both accounts, the smaller id
  first, so two operations of one player never read one version; an operation tells in
  `BalanceMoved` whether it changed either, and only then is a `BalanceChanged` written:
  a resettlement that went to the debt whole writes none.

### Reconciliation

The service checks the invariants of the ledger in the background: once when it starts,
then every `WALLET_RECONCILE_INTERVAL`. The replicas take the check in turn, once an
interval in all, through the one row of `wallet.reconciliation`: a replica claims the
check when the last one, by any replica, began nine tenths of an interval ago or more,
and writes there what it found, under its claim only: a check that outlived its turn,
with its timeout above nine tenths of the interval, finds a newer claim and records
nothing over it. A replica whose check is not due publishes that row, so every replica
shows the same two metrics. A replica that stops in the middle of a check holds
nothing: the next check is due nine tenths of an interval after its claim. A check is
the most expensive read of the database, and one per replica multiplied it: see
[Load on the kind stand](#load-on-the-kind-stand). It runs in one read-only transaction
whose queries take no parallel workers, so that it takes one CPU of PostgreSQL and
leaves the others to the bets.

The turn is sticky, a limitation kept: the replica that checked last ticks an interval
after its claim and finds the check due first, so it keeps checking while it lives. If
its checks fail for a reason of its own, no other replica takes over; the time of the
last check stops growing on every replica and `LedgerReconcileStale` fires. On a
database with no check yet, a replica whose turn it is not has nothing to publish until
its next tick, which is why that alert waits two minutes.

A check reads the whole ledger with three queries and counts:

- the operations whose entries do not sum to zero, lie on accounts of more than one
  currency or of more than one brand, or are a single entry, and the operations without
  entries (a resettlement or a void that changed nothing are the kinds that may have
  none);
- the accounts of players whose balance is not the sum of their entries, and the house
  accounts whose balance is not zero;
- the currencies whose entries do not sum to zero.

| Metric | What it says |
| --- | --- |
| `ledger_invariant_violations` | The sum of the three counts of the last check that ran to its end. Anything above zero means money is wrong. |
| `ledger_reconcile_last_success_timestamp_seconds` | Unix time of the last check that ran to its end, by any replica; zero until the first one. |
| `db_pool_acquired_connections{pool}`, `db_pool_max_connections{pool}` | Connections of a pool in use at the moment of the scrape, and the size of the pool: `requests`, `worker` and `settlement`. |
| `db_pool_acquire_waits_total{pool}`, `db_pool_acquire_wait_seconds_total{pool}`, `db_pool_acquires_total{pool}` | Acquires of a connection that found no idle one and waited for one to be released or opened, how long they waited in all, and every acquire that got a connection: the wait over the acquires is what each caller waits, which starves a pool. settlement-service serves the three for its pool too. |

A check that fails, because the database is down or because it ran out of
`WALLET_RECONCILE_TIMEOUT`, does not stop the service and is not taken for "no
violations": it changes neither metric and writes one line of the level `ERROR`, `ledger
check failed` or `ledger check ran out of time`. The first metric alone could not tell a
sound ledger from a check that does not run, which is what the second one is for: it
stops growing. A check that finds violations writes `ledger invariants are broken` with
the three counts. There is no alert on either metric yet; the alerts come in stage 13.

A check that is still running 5 s after its timeout is reported by the watchdog of the
service: see [Shared packages](#shared-packages).

## Bets

`internal/wallet/app` takes a bet in `wallet-service` (MEC-BET-PLACEMENT): the BFF calls
the gRPC API, `WalletService` in `proto/pocketbook/wallet/v1/wallet_service.proto`, on
`WALLET_GRPC_ADDR`.

| Call | What it does |
| --- | --- |
| `PlaceBet` | Takes a single bet: the key of the request, the bet, the hold of its stake and the events `BetAccepted` (`bet.events`) and `BalanceChanged` (`wallet.events`) in one transaction. A refusal by a rule is an answer, stored under the key. |
| `GetBet`, `ListBets` | A bet of the player, or of the brand for a member of staff when `player_id` is empty; the bets newest first, 20 a page by default and 100 at the most, with a token for the next page. |
| `GetBalance` | The balance in the currency of the request, zero when the player never had money in it; without a currency, every balance of the player. |
| `Deposit` | A test top-up: the key of the request, the deposit of the ledger, its `BalanceChanged` and the answer in one transaction. A repeat with the key gets the answer of the first request, moves no money and writes no event; the key errors are those of `PlaceBet` below. The keys of deposits are apart from those of bets. |
| `VoidBet` | Returns a bet, for a member of staff of its brand (BFF `POST /admin/bets/{id}/void`, roles `finance`, `admin` and `root`): the latch `voided_at`, the money and the events `BetVoided` and `BalanceChanged` in one transaction. A bet that is not settled has its hold released; a settled one gets `Void`, which brings what it has paid to its stake. A repeat answers the voided bet and moves nothing; a bet of another brand or player is `NOT_FOUND`. |
| `SettleBetManually` | Settles a bet by hand (BFF `POST /admin/bets/{id}/settle` with `{"outcome": "win"}`, `lose` or `void`, roles `finance`, `admin` and `root`; DEC-100168), under the lock of its row as `VoidBet`: the money to the payout of the outcome by the signed difference to what the bet has paid, under the key of the ledger `manual:<bet_id>`; the latches `manual_settlement_at` and, for a bet without a result, `settled_at`; `BetSettlementApplied` with `manual` and `BalanceChanged`. The bet keeps the version of the last result of the feed, 0 when it had none. A repeat with the same outcome moves nothing; another outcome is 409 `ALREADY_SETTLED_MANUALLY`, a voided bet 409 `BET_VOIDED`. |
| `GetBrand`, `UpdateBrand`, `GetPublicBrand` | The settings of a brand (DEC-100166): name, domain, region, locale, theme, operator, licence, the default of the box "take the bet if the odds rose" and its currencies, each with its decimals, the bounds of a stake, at most `WALLET_STAKE_MAX`, enabled and one default. `UpdateBrand` with version 0 creates them (DEC-100175), with the version read changes them; a version that is gone is 409 `STALE_VERSION`. A brand without settings reads the configuration at version 0. `GetPublicBrand` finds a brand by its domain and gives what its site shows: no version, only the currencies it has enabled. |
| `ListEntries` | The operations of the ledger of a bet, or of a player for a member of staff, newest first, with their entries on the cash, the hold and the debt of the player, never the house (BFF `GET /entries?bet_id=` or `?player_id=`); the owner of the house is no player, `INVALID_ARGUMENT`. A page of a player reads each of its accounts backwards from the index `ledger_entries_account_tx_idx`, up to the size of the page. |
| `ListBrands` | The brands with settings, by id, a page at a time, for root to pick from (BFF `GET /admin/brands`): id, name and domain. It names no brand and no player. |

The transaction of `PlaceBet`, at READ COMMITTED:

1. The key, first: `pkg/idem` inserts it under `SET LOCAL lock_timeout` of
   `WALLET_IDEMPOTENCY_WAIT`, and sets the wait back to that of the role right after. A
   key answered before gives its answer again; with another request, `FAILED_PRECONDITION`
   (REST 422 `IDEMPOTENCY_KEY_REUSED`); taken by a request that still runs, `ABORTED`
   (REST 409) once the wait is over. A key whose bet exists while its row ran out is
   `FAILED_PRECONDITION` too: the unique index of `bet.bets` decides.
2. The currency of the brand, `wallet.brand_currencies` by its key, without a lock: a
   currency the brand has not enabled, or a stake with more digits after the point than
   the currency has, is `INVALID_ARGUMENT`, and the transaction rolls back with nothing
   stored. A brand without settings takes the currencies and the bounds of the
   configuration. `Deposit` checks the same, but not the bounds.
3. The player, from `bet.player_projection`, without a lock and without a cache: missing,
   deleted, not active or of another brand is `PLAYER_BLOCKED`. A stake outside the bounds
   of the currency of the brand, or `WALLET_STAKE_MIN`…`WALLET_STAKE_MAX` for a brand
   without settings, is `LIMIT_EXCEEDED`.
4. The line, from memory: a selection the copy does not have, or a market not open, is
   `MARKET_SUSPENDED`; a partition of `line.odds` the reader is behind for more than
   `WALLET_LINE_STALE_AFTER` is `LINE_STALE`; odds below the requested ones are
   `ODDS_CHANGED` with the odds now. Equal or higher odds take the bet at the requested
   ones; with `refuse_higher_odds` (DEC-100167) higher odds are `ODDS_CHANGED` too. The
   flag is in the hash of the key only when it is set, so the keys stored before it
   still answer their repeats.
5. Lock 1, the row of the day of the player in the currency, `bet.player_daily_stakes`
   (UTC): a stake over what the daily limit leaves is `LIMIT_EXCEEDED`.
6. Lock 2, the accounts of the player, smaller id first, inside `ledger.Reserve`: cash
   short of the stake is `INSUFFICIENT_FUNDS`.
7. The stake onto the day, under its lock and within the limit; the bet with its latch
   `accepted_at` and its selection; the two events; the answer under the key; commit.

The rows are locked in that order in every transaction that takes more than one of them:
the key, the day, the accounts. A deposit and the settlement do not lock the day.
`make migrate`, and so `make up`, gives Brand A and Brand B of the realm their settings from
`deploy/compose/wallet/brands.sql`, as the role `wallet` over a connection of its
migrations; a brand that has settings keeps them. A
request that cannot be read, a currency the service does not take included, is
`INVALID_ARGUMENT` and nothing is stored. A bet is accepted at most once a key: the
primary key of the keys and the unique index of the bets keep it, not a look in the code.

The database refuses the rows a bet must never have: a second bet of a key, a latch
earlier than the acceptance, a `status` that is not the one its latches give, a second
selection, a stake of zero or below, odds of one or below, a version of zero, a day
below zero, a second row of a day, an answer without its moment or earlier than its key,
an empty currency or status, the zero UUID as a brand, a player or a selection. The
status of a bet is a projection of its latches `accepted_at`, `settled_at`, `voided_at`
(`pkg/latch`). Two rules span two tables and are kept by the one transaction that
writes both, not by the schema: a bet has its selection, and a hold has its bet.

**The copies.** The line lives in memory: every instance reads every partition of
`line.odds` from its start, at every start, with a consumer group of its own made up for
that start, commits nothing, and keeps for every selection the state of the greatest
version. A tombstone of `line.odds`, a message with the key of a selection and no value,
takes the selection out of the copy, and nothing of it stays behind: line-service writes
it once the market has been closed for a while, as the last message of its key (see
[Line](#line)). The copy goes by the position of its reader in a partition, the offset
after the last record it was given, a control record of a transaction included
(`KeepControlRecords`), so a partition ends where the broker says it does. It is behind a
partition while it has not read up to the end the last fetch saw, by the time since the
last message it read of it was written; a quiet partition at its end is not behind.
Until it has read every partition up to the end it had at the start, the gRPC health
service says `NOT_SERVING` and `PlaceBet` answers `UNAVAILABLE`. The players are
`bet.player_projection`, which the consumer group `wallet-player` of `player.events`
writes with an `UPDATE` only over an older version; a deleted player stays as a
tombstone. A state either copy cannot keep goes to `line.odds.dlq` or
`player.events.dlq`. player-service writes them (see [Player and PII](#player-and-pii));
the tests of the module publish their own.

| Metric | What it says |
| --- | --- |
| `bets_total{result}` | Bets placed, by `accepted` or the code of the refusal; a repeat of a key is not counted again. |
| `projection_lag_seconds{projection="line"}` | How far the copy of the line is behind `line.odds`, the partition furthest behind. |
| `line_selections` | Selections the copy of the line holds: bounded by the tombstones line-service writes. |
| `settlement_skipped_total{reason}` | Settlements that moved nothing: `voided`, the bet was voided; `stale`, the bet has this version of its result or a newer one; `manual`, the bet was settled by hand, which also writes a `WARN` line and is expected, not alerted on (DEC-100168). |

**The settlements.** The consumer group `wallet-settlement` of `settlement.events`
applies a `BetSettled` on a pool of its own, three at once on its four connections, in one
transaction:
the row of the inbox, the row of the bet locked `FOR NO KEY UPDATE`, the money, the
result on the bet and its events. A bet that is voided, settled by hand or has this
version of its result or a newer one moves nothing (DEC-100089: the order of the
versions is kept here, under the lock, not in the ledger). The first settlement sets the
latch `settled_at` with `Lose` (payout 0) or `Win`; a later version is `Resettle` to its
target payout. The bet keeps the outcome, the version of the result and the payout of
the latest version applied, and its own `version`, the version of its events in
`bet.events`: 1 at `BetAccepted`, one more for every state applied after it. Then
`BetSettlementApplied` (`payout`: what the bet pays in all by that version) and, when the
cash or the hold moved, `BalanceChanged` with reason `BET_SETTLED`. A settlement of a bet
the service does not have, of another brand or player, or one the ledger refuses goes to
`settlement.events.dlq`. The database refuses a settled bet without its outcome, version
and payout, and those without the latch.

Every gRPC call is a server span named by its method, a child of the trace of the
caller when its metadata carries `traceparent`; the log lines of the call and the events
it writes carry that span on to Kafka. Every call also leaves a log line, `grpc request`,
with its method, its code and its time. A call whose caller set no deadline gets
`WALLET_GRPC_DEFAULT_TIMEOUT`.

## Line

Two programs make the line the bets are checked against (MEC-LINE): `feed-simulator`
stands in for the feed of a bookmaker, and `line-service` turns its raw odds into the
line. Neither has a database.

**feed-simulator** (`cmd/feed-simulator`, `internal/feedsim`) publishes `OddsReceived` to
`feed.odds` at `FEED_RATE` messages a second and `ResultReported` to `feed.results` when a
match ends, both under the key of the match. The scenario is a function of `FEED_SEED`
and the other `FEED_*` values alone: the matches, their markets and selections, the order,
the odds, the versions, the repeats and the older versions, the silences and the results.
Only the `event_id` of the envelope and `occurred_at` come from the clock: a second run of
the same scenario on the same stand must not be taken for a repeat by an inbox. On a stop
it publishes the results of every match still live, so the line it leaves behind empties.

It also describes every match on `feed.events` (DEC-100165): `EventDescribed` with the
sport, the league, the two teams, the start, the state (`PREMATCH`, `LIVE`, `FINISHED`),
the period, the minute, the score, and the kind and parameter of every market and
selection (`total` over and under, `handicap` home and away with their sides of the
line; `match_result` and three-way handicaps for markets of three selections). A match is
described when it comes into the feed, at its kick-off a quarter of its life later, at
the start of every later period, at every goal, and as `FINISHED` with its results, after
which a tombstone takes it out of the compacted topic; the minute is the one of the last
change. The sports, leagues and teams come from
`internal/feedsim/scenario/names.json`, every name made up, and the story of a match, its
names and goals, is drawn from a second stream of the same seed, so the odds and the
results of a seed are what they were before the descriptions. The start is the time of
the kick-off step at the rate, which the clock gives like `occurred_at`. The silent window
of a match silences its odds, not its descriptions.

**line-service** (`cmd/line`, `internal/line`) reads `feed.odds`, `feed.results` and
`feed.events` with the consumer group `line` and decides the status of a market itself
(DEC-100114):

| What happens | What the line does |
| --- | --- |
| Odds of a version of the feed greater than the one the line has | The odds with the margin, `raw / (1 + LINE_MARGIN)` rounded down to two places and 1.01 at the least; the selection is `OPEN`. |
| Odds of a version not greater, a repeat included | Nothing: no state, no message to `line.odds` (`line_stale_updates_total`). |
| The feed silent about a match for `LINE_SUSPEND_AFTER` | Every open selection of it is `SUSPENDED`; a selection opens again with its next odds. |
| `ResultReported` of a market | Its selections are `CLOSED`, for good: later odds change nothing. A result of a match the line does not have keeps its market closed, with no selection, until `LINE_REMOVE_AFTER`: odds and results travel on two topics, and first odds the result beat to the line stay out; such a match is neither offered nor named. |
| `LINE_REMOVE_AFTER` after the result | A tombstone for every selection of the market, which leaves the line and the catalog; the match leaves with its last market. |
| The feed silent about a match for `LINE_FORGET_AFTER` | The match is forgotten the same way, whatever its markets: a match the feed dropped or never got the result of would stay suspended for ever (DEC-100118). Fresh odds bring it back. |
| Odds of a selection the line does not know, sent more than `LINE_REMOVE_AFTER` ago | Nothing: the feed sends no odds of a market after its result, so they belong to a market the line has forgotten (`line_late_updates_total`). |
| Odds that can never be applied: an identifier that is no UUID, a version below 1, raw odds that are no number above 1 | `feed.odds.dlq`, as every consumer of `kafkax` does. |
| `EventDescribed` of a version greater than the one the line has | Kept beside the line, for the catalog; nothing goes to `line.odds`. One not newer is counted (`line_stale_descriptions_total`). One that can never be kept, an identifier that is no UUID, a version below 1, no `occurred_at`, no state, or a value of no bytes, goes to `feed.events.dlq`; a tombstone, a message with no value at all, is no error and changes nothing. |
| The match leaves the line, by its markets or by its silence | Its description goes with it (ADR-100015); the description of a match the line does not have is forgotten `LINE_FORGET_AFTER` after the feed wrote it, by its `occurred_at`, so the descriptions of a backlog of matches long over do not stay. |

Every state goes to `line.odds` with the key of the selection, and the version of the
line, one more than the last one, in the envelope; `feed_version` carries the version of
the feed beside it. The handler returns once Kafka has confirmed the state, and the
offset of `feed.odds` is committed after that: a failure in between brings the message
again, and the version of the feed drops it. A version handed to Kafka is never used
twice, even when Kafka did not confirm it: it may be in the topic all the same. For the
same reason a selection whose first state Kafka did not confirm stays in the line with
that state, so that the line can suspend, close and forget what the copies may have; the
update tried again writes it once more. One change of the line is decided, written and
kept at a time; the producer writes one batch at a time anyway. There are no
transactions.

The line lives in memory, bounded by the live matches and the markets closed a moment
ago (`line_selections`): no tombstone is kept. At every start the service reads
`line.odds` back from the start of every partition to the end it has then, by the
position of its reader with the control records of transactions, a tombstone taking its
selection out; a market read back closed waits `LINE_REMOVE_AFTER` from then. A match
read back counts as heard of when its last state was written, so a service that
restarts more often than `LINE_FORGET_AFTER` still forgets a match the feed dropped. A fetch of the reading brings 256 KiB at the most, so its memory does
not grow with what the topic holds. Then it reads `feed.events` back the same way: the
last description of every match the line has, and of any other one the feed wrote less
than `LINE_FORGET_AFTER` ago; a tombstone forgets the description of a match the line
does not have. Only then does it read the feed, and only then does
`/healthz` answer 200, 503 before. When the reading back or the consumer of the feed
cannot start, the service stops with the error and a code that is not zero: it does not
stand unready for ever, or ready without its feed. `line.odds`
is compacted every ten minutes or so, and a tombstone stays an hour, longer than any
reading from the start (see [Topics](#topics)). One instance runs: a second one would
read the feed of the partitions it is given with no line of them.

**The catalog** is in the Redis of the stand, under the ACL user `line`: the key
`catalog:events` lists the matches, `catalog:event:<id>` holds a match with its markets,
the status of each and its selections, as `CatalogIndex` and `CatalogEvent` of
`proto/pocketbook/line/v1/catalog.proto`, with the last description of the match, the
kind of every market and of every selection; no odds. Every
`LINE_CATALOG_SYNC_INTERVAL` the matches that changed are written, and the index with
them, in one `MULTI`. The first sync after a start writes the whole catalog and takes out
of it what the line does not have. BFF reads it.

**The names of the history** outlive the line, so that a bet still names its match after
the match has left the catalog (DEC-100165, DEC-100174): `catalog:event-name:<event_id>`
holds `CatalogEventName`, the sport, the league, the teams and the start, once for a
match; `catalog:selection:<selection_id>` holds `CatalogSelectionName`, the match by its
id and the kinds and parameters of the market and of the selection. They are written in
the same `MULTI` as the catalog, once a selection of the line is described, with the
time to live `LINE_NAMES_TTL`; the first sync after a start writes them all again.
Nothing else deletes them. A match with its ten selections costs about 2.5 KB of Redis,
228 bytes a name; the feed of `.env.example` names 1500 matches an hour, 21.6 MiB in six
hours of the 64 MiB of the stand.

| Metric | What it says |
| --- | --- |
| `line_selections` | Selections the line holds in memory. |
| `line_stale_updates_total` | Updates of the feed that changed nothing: not newer than the line, or of a closed market. |
| `line_late_updates_total` | Updates refused by their age: a run of them shows that the service was away, or behind the feed, for longer than `LINE_REMOVE_AFTER`. |
| `line_stale_descriptions_total` | Descriptions of matches that changed nothing: not newer than the one the line has. |
| `catalog_synced_timestamp_seconds` | When the catalog was last found or made up to date. |
| `feed_published_total{topic}` | Messages feed-simulator has published, by topic. |

The watchdog of `pkg/obs` watches the reading back (`line-restore`), every attempt of the
handlers (`kafka-consumer`), the pass over the line that suspends and forgets
(`line-pass`, once a second), the syncs of the catalog (`catalog-sync`) and every batch
of feed-simulator (`feed-publisher`).

## BFF

BFF is the one entry of the clients (MEC-BFF). It checks who asks and whether the role
may, takes the player and the brand from the token and passes the request to the service
that answers it. It holds no business rule, no balance and no Kafka client; the linter
holds the last two (`bff-no-kafka`, `bff-no-postgres` in `.golangci.yml`).

| Route | Who | What |
| --- | --- | --- |
| `GET /catalog/events`, `GET /catalog/events/{id}` | any valid token, or none | The catalog line-service keeps in Redis; without a token under the limits of the routes without one (DEC-100172) |
| `GET /catalog/selections?ids=` | any valid token, or none | The names of up to 100 selections, UUIDs separated by commas, for the history of bets: `{"selections": {id: name}, "events": {id: name}}` from two `MGET`, a selection or a match whose name is gone left out; 400 with more ids, none, or one that is no UUID. Like the catalog, under the limits of the routes without a token when it has none, and `no-store` |
| `POST /bets` | player | `PlaceBet`; the header `Idempotency-Key` is required; `"refuse_higher_odds": true` refuses odds that rose (DEC-100167) |
| `GET /bets`, `GET /bets/{id}` | player its own; support, finance and admin any of its brand (DEC-100173); root any of `?brand_id=` | `ListBets`, `GetBet`; `?status=accepted`, `settled` or `voided`, `?from=` and `?to=` as RFC 3339 times (DEC-100169) |
| `GET /entries?bet_id=`, `?player_id=` | player by `bet_id` of its own bet, `player_id` is 400; support, finance and admin either in its brand; root in `?brand_id=` | `ListEntries`: the operations of the ledger with the entries on the accounts of the player |
| `POST /admin/bets/{id}/settle` | finance, admin, root | `SettleBetManually`: `{"outcome": "win"}`, `lose` or `void`; 409 `BET_VOIDED` or `ALREADY_SETTLED_MANUALLY` |
| `GET /admin/brand`, `PUT /admin/brand` | support, finance and admin read; admin changes; root both | `GetBrand`, `UpdateBrand` of the brand of the token, root's of `?brand_id=`; the body of `PUT` is the settings with the `version` read, 0 for a brand without them; 409 `STALE_VERSION` or `DOMAIN_TAKEN` |
| `GET /admin/brands` | root | `ListBrands`: `{"brands": [{"brand_id", "name", "domain"}], "next_page_token"}`, the brands with settings by id, `?page_size=` up to 100; `no-store` |
| `GET /admin/players`, `POST /admin/players/search` | support, finance, admin, root | `ListPlayers` of player-service, without personal data: `masked_id`, status, currency, KYC, limits; the search `{"email"}` by `FindPlayer`, written to the journal of player-service with the member of staff and its role, root too |
| `GET /brands/by-domain/{domain}` | anybody, no token | `GetPublicBrand`, passed on as it is: at most `BFF_OPEN_WALLET_MAX_IN_FLIGHT` (2) calls of wallet-service at once, 503 above them, counted by `bff_open_wallet_overloaded_total` (DEC-100172); 404 for a domain of no brand |
| `GET /balance` | player | `GetBalance` |
| `POST /deposits` | player, `BFF_PROFILE=dev` only | `Deposit`, the test top-up of the stand |
| `POST /realtime/ticket` | player | A ticket of realtime-service for 30 s |
| `POST /realtime/guest-ticket` | anybody, no token | `{"brand_id"}`: a ticket of a guest of the brand, no player, its session `BFF_GUEST_SESSION` (30 min); realtime-service shows it the line and no personal event |
| `POST /session`, `POST /session/refresh`, `DELETE /session` | the browser, from a page of the site | The sign-in of `POST /signin`, the renewal and the end of the session, with the tokens in cookies; the end closes the session in the realm |
| `GET /session` | any valid token | `{"brand_id", "roles", "expires_at"}`, for a page that cannot read its token |
| `GET /staff/login`, `GET /staff/callback` | the staff, in the browser | A code of `pocketbook-bff-staff` with PKCE S256, then the cookies on the host of the back-office; 403 without a role of the staff |

| `POST /signup` | anybody, no token, `Idempotency-Key` | `{"brand_id", "full_name", "email", "currency", "password"}`: the brand in the realm, a new `player_id`, a UUID v7, `Register` in player-service, the login in Keycloak, `RecordLogin` with the link to its user, `FinishRegistration`; 201 with the profile |
| `POST /signin` | anybody, no token | `{"brand_id", "email", "password"}`: `FindPlayer` by the blind index, then the realm signs the `player_id` in; 200 with `access_token` and `refresh_token` |
| `POST /token/refresh` | anybody, no token | `{"refresh_token"}`: the realm renews both tokens; 200 as `POST /signin` |
| `GET /me` | player | `GetProfile`, written to the journal of player-service |
| `PUT /me/limits` | player | `SetLimits`: `{"daily_stake": "150"}`, an empty string for no limit |
| `POST /me/kyc` | player | `SubmitKyc`, the stub: `{"document_number"}` |
| `DELETE /me` | player | `Erase`, then the user is removed from Keycloak by the link `Erase` answers; 204 |

**Root** is the staff of every brand (DEC-100192, DEC-100193). A token is root when `root`
is its only role BFF knows and it names no organization; any other token loses the role.
Root names its brand in `?brand_id=` on every route of a brand above, the void included:
no `brand_id` or no UUID is 400, a brand without settings in wallet-service 404. A token
that is not root and names a brand gets 403 there, its own brand too, before its limit
counts the request. Root has no route of a player. Every request root makes in a brand
leaves an INFO line `root request` with the route, the operation, `brand_id`, `sub` and
the status. `GET /session` answers root an empty `brand_id` and `["root"]`.

The void of a bet came with settlement, `/me`, `/signup`, `/signin` and
`/token/refresh` with player-service, the routes of the browser with the site (stage 11).

**The browser keeps its tokens in cookies only BFF sets** (MEC-WEB): `__Host-pb_access`
for every path, `__Secure-pb_refresh` for `/api/session` alone, both HttpOnly, Secure and
SameSite=Strict, each for the lifetime of its token; no body of these routes carries a
token. BFF takes the token from `Authorization`, else from the cookie. A request by the
cookie, but GET and HEAD, and every request of `/session`, passes only with an `Origin` of
`BFF_WEB_ORIGINS` and the header `X-Pocketbook-Request: 1`: else 403 `CSRF`, before any
service. `Authorization`, as k6 and the tests send it, needs neither. The staff signs in
through the realm's own page: `GET /staff/login` keeps the state, the nonce and the
verifier in `__Host-pb_pkce` (SameSite=Lax, 5 minutes) and BFF trades the code with the
secret `KEYCLOAK_BFF_STAFF_CLIENT_SECRET`. No cookie and no `Set-Cookie` reaches a log or a
span. **Keycloak keeps no personal data of a player**
(PR-100303): its login is the `player_id` as the user name, with the password, the role
and the brand, and no email, no name and no attribute; the email lives in player-service,
encrypted.

**The sign-up writes the database first** (PR-100308). `POST /signup` takes an
`Idempotency-Key` header of 1 to 128 bytes and a password of 8 characters at least. It
checks that the realm has the organization of the brand, 400 before anything is written
otherwise; registers the player in player-service, its registration unfinished; makes its
login as the service account `pocketbook-bff-admin`; and finishes the registration. A
login that cannot be made, or a registration that is not finished, loses nothing and
blocks nobody: the answer is 503 `SIGNUP_NOT_FINISHED`, the player stays registered and
cannot sign in, and a repeat with the same `Idempotency-Key` and email gets the player of
the registration it started, makes its login — a login made before takes the password of
the repeat — and finishes it. player-service keeps only the SHA-256 of the key, so that
nobody without it finishes another's sign-up: another key gets 409 `EMAIL_TAKEN`. An
unfinished registration older than `PLAYER_SIGNUP_TTL` (24 h) gives its email up to the
next sign-up, which erases it as `DELETE /me` erases a player. A login that cannot be made
a member of its brand stays, and the sign-up answers 503: it cannot sign in, because
player-service finds a player by its email only once its registration is finished, and
the repeat makes it a member and finishes it. BFF never removes a login it made: two
repeats of one sign-up may run at once, and a removal by one of them would take the login
the other has just finished the registration with.

**BFF reaches a login by its id, not by a search.** As soon as Keycloak answers the
`Location` of a new user, before its membership, BFF records the link of the player to
that user in player-service (`RecordLogin`): the table `player.player_logins`, the
`player_id`, the `issuer` (the realm, `BFF_OIDC_ISSUER`) and the `user_id`, unique by
issuer and user, and no personal data. The link is player-service's, not the realm's,
because Keycloak is infrastructure that may be replaced. A repeat of the sign-up gets
the link with its registration and sets the password of that user; `Erase` answers it,
an erased player keeps it, and `DELETE /me` deletes that user. A link to another realm
than the one of BFF is not used. Keycloak cannot be given the id: 26.8.2 answers 201 to
a `POST /users` with an `id` and makes the user with an id of its own, and the partial
import that keeps a given id needs rights the account of BFF does not have (403). The search of
users by their name is the one call of the admin API the fine-grained permissions make
slow: about 70 ms on a laptop whatever the number of players (120, 600 and 1200 alike),
against 4–5 ms with `view-users`, and it timed out at 750 ms on a runner of CI. A thread
dump during a burst of searches shows why: each search evaluates the permissions anew
(`AdminPermissionsSchema.applyAuthorizationFilters`, then `findDependentPolicies` of the
user and role policies, each a query of the store), whatever the user searched for; a
`GET` or a `DELETE` of a user by its id takes 6–11 ms. The search stays only for a login
whose link a failure between its making and `RecordLogin` left unrecorded; BFF logs it at
WARN with the `player_id`. A linked user the realm no longer has is a login to make
anew. The account keeps its narrow rights: `view-users` would make the search fast and
let it read the staff.

**The sign-in gives a token pair.** `POST /signin` asks player-service for the player of
the email in the brand, among the finished registrations, and signs that `player_id` in
through the confidential client `pocketbook-bff-signin`: a short `access_token`
(`expires_in`, 300 s) and a long `refresh_token` (`refresh_expires_in`, 7 days from the
last renewal, 30 days at the most), which `POST /token/refresh` renews through the same
client. A refresh token the realm does not take is 401, and the player signs in again.
The realm does not rotate the refresh tokens (`revokeRefreshToken` is off): k6 signs its
users in once in `setup` and every virtual user renews its own copy of the same token,
which rotation refuses after the first. The
lifetimes are `KEYCLOAK_PLAYER_ACCESS_TOKEN_LIFESPAN`, `KEYCLOAK_PLAYER_REFRESH_IDLE` and
`KEYCLOAK_PLAYER_REFRESH_MAX` of `.env`, which the realm takes at its import. A reset of
the password by email is not in this stage.

**Every protection of these routes is BFF's** (PR-100308): Keycloak is internal and gets
none.
- The routes without a token, and the catalog read without one, have
  `BFF_OPEN_MAX_IN_FLIGHT` (32) places of their own apart from `BFF_MAX_IN_FLIGHT`: a flood
  of them is answered 503 at once and never takes the place of a bet.
- One address makes `BFF_IP_RATE_LIMIT_PER_SECOND` (10) of them a second, counted in the
  shared Redis under `ratelimit:ip:<address>:<second>`; the next ones get 429. The address
  is the one the connection comes from, unless that is a proxy of `BFF_TRUSTED_PROXIES`:
  then the right-most address of `X-Forwarded-For` that is no trusted proxy. `web-proxy`
  of the stand replaces the header with the address it sees, so a browser cannot name
  another one. The stand trusts 127.0.0.1 on macOS, where OrbStack hands
  `host.docker.internal` to the loopback, and the fixed address of the proxy,
  `WEB_PROXY_ADDR`, on Linux.
- `BFF_SIGNIN_FAILURES_MAX` (5) wrong passwords of a player lock its sign-in for
  `BFF_SIGNIN_LOCKOUT` (15 min) from the first of them, counted under
  `ratelimit:signin:<player_id>` once the email has resolved to a player. Redis holds no
  email and no hash of one, which is personal data too (MEC-PII). A sign-in that takes
  clears the count. Anybody who knows an email can lock its player out for 15 minutes;
  the lock only slows a guess down.
- Every refusal of the sign-in is the same 401 `UNAUTHENTICATED`, byte for byte, and takes
  the same steps: an email of nobody and a locked player read the lock of a login that
  never exists and send that login, with the password given, to the realm, whose answer
  is not read.
- A realm that refuses the client of BFF, `invalid_client` or `unauthorized_client` — a
  wrong secret — is 503 and an error in the log, never a wrong password.
- Redis that does not answer lets the requests through and locks nobody, as the limit of
  the players does.

A refusal of player-service keeps its reason as the code: 409 `EMAIL_TAKEN`, 404
`NOT_FOUND` for a player with no profile. `POST /signup` tells whether an email has a
player in the brand by its 409, as any sign-up without a confirmation of the email does.
`DELETE /me` erases the player first and removes its login after, by the link `Erase`
answers, or by a search of its user name when none was recorded: a failure leaves a
login that can still sign in and repeat the request, never an account that cannot. A realm that fails answers 503 `ACCOUNT_NOT_REMOVED`, the repeat
erases again without an event and takes a user that is not there for success, while a
realm that is not there, a wrong `BFF_KEYCLOAK_ADMIN_URL`, is a failure. The answers of
`/me`, `/signup`, `/signin` and `/token/refresh`, the refusals of the guard and of the
limits among them, carry `Cache-Control: no-store`. The bodies are held as `pii.String` from the moment they are read, the password
too, and no log line or span of BFF carries them. The routes without a token have no limit
of a player, who has no token yet: their limits are the ones above.

**Access.** BFF reads the keys of the realm (`BFF_JWKS_URL`) when it starts and again every
`BFF_JWKS_REFRESH_INTERVAL`, under the watchdog (`jwks-refresh`); a realm it cannot read
stops the start. A token is checked by the keys in memory: its signature (RS256), its
issuer, its audience `pocketbook-bff` and its expiry. A token signed with a key BFF does
not hold is refused, and BFF does not ask Keycloak on the way of a request. The player is
the `sub` of the token, and a token without one gets 401; the brand is the id of its one
organization, and a token with none or two gets 403 on every route but the catalog, which
any valid token reads. The checks run in a fixed order: no valid token 401, a role
without the right 403, the 21st request of a player in one second 429.

**Answers.** An accepted bet is 201 with the bet and the balance; a refusal by a rule 422
with its code (`ODDS_CHANGED` with `current_odds` as well). The errors of the service:
`FAILED_PRECONDITION` 422 `IDEMPOTENCY_KEY_REUSED`, `ABORTED` 409, `INVALID_ARGUMENT` 400,
`NOT_FOUND` 404, `UNAVAILABLE` 503, `DEADLINE_EXCEEDED` 504, anything else 500. The message
of each is fixed: the text of the status may be that of the transport, with an address
inside the cluster, and goes to the log only. Amounts and odds are strings in both
directions: a number in a body is 400, and so is a body without `Idempotency-Key` where it
is needed. An error BFF answers has a body `{"code", "message"}`; three come from Go and
are plain text: 404 for a path that is no route, 405 for a method a route does not take,
and 431 for headers above 16 KiB.

**Limits.** Each is written out in `.env.example` and a zero is refused at the start: the
HTTP server has 2 s for the headers, 5 s for the request, 10 s for the answer, headers and
body of 16 KiB each (larger headers are 431, a larger body 413), and serves 256 requests
at once (`BFF_MAX_IN_FLIGHT`; one more is 503 at once). A request runs under a deadline
500 ms shorter than the answer has: the limit in Redis, the body and the call of the
wallet all end within it, so an answer, a 504 too, is written before the server cuts it
off. Every call of the wallet has 5 s at the most (`BFF_WALLET_TIMEOUT`, which must be
shorter than that deadline); the server of the wallet runs 64 calls of a connection at once
(`WALLET_GRPC_MAX_CONCURRENT_STREAMS`). BFF reaches Redis as the user `bff`, which may
read `catalog:*` and nothing else of it, and count under `ratelimit:*`
(`deploy/compose/redis/users.acl`), with a pool of 8 and 1 s for every use. Redis away
lets every request through the limit, counted in `bff_rate_limit_failures_total`, and
the catalog answers 503; bets still pass, because taking money does not depend on Redis.
A request that finds no connection of the pool within its second is counted in
`bff_redis_pool_timeouts_total`. The soak holds both counters at zero. A request that
waited for a pool turn and got it is counted in `bff_redis_pool_waits_total`, and its
wait in `bff_redis_pool_wait_seconds_total`: the soak judges the pool by that wait, not
by its share in use ([The soak of CI](#the-soak-of-ci)). BFF calls Keycloak
through two connections at the most, each call within `BFF_KEYCLOAK_TIMEOUT`, the wait for
a connection included: `bff_keycloak_connection_wait_seconds` times that wait, so a call
that ran out of time tells a busy pair of connections from a slow Keycloak.

**Logs and traces.** The token, the header `Authorization` and the bodies never reach a
log line. A request starts a trace of its own: BFF faces the clients and drops a
`traceparent` one sends, which would let it choose the trace_id of BFF and of the services
behind it. A request is a server span; a call of the wallet a client span whose
`traceparent` the interceptor of the wallet continues, down to the span of the operation
in the ledger (`ledger.hold` and the others), so `POST /bets` is one trace
(`e2e/trace_test.go`).

**The realm of the stand** is `deploy/compose/keycloak/pocketbook-realm.json`, which
Keycloak imports when it starts: the client `pocketbook-bff` (the audience, nobody signs in
with it), `pocketbook-dev` (a public client of the stand, the sign-in of the staff by
password), and `pocketbook-load`, the service account of the load harness, and the two
clients of BFF, `pocketbook-bff-admin` and `pocketbook-bff-signin`. A player signs in
through BFF alone (PR-100308): the direct grant of `pocketbook-dev` runs the flow `direct
grant of the staff`, whose condition on the role `player` denies a player with 401 (an
HTML page of Keycloak, no token) right after its user name and before its password is
checked, so that the client confirms no password of a player (the CI step of the realm
holds that the right and a wrong password get the same status and Content-Type). It still
tells the login of a player, 401 HTML, from a login it does not know, 400 JSON: it reveals
that a `player_id` exists, which is not personal data. `pocketbook-bff-signin`, a
confidential client whose secret only BFF holds, is the one client that gives a player a
token by its password. The tokens of a player live `KEYCLOAK_PLAYER_ACCESS_TOKEN_LIFESPAN` (300 s), and
its refresh token `KEYCLOAK_PLAYER_REFRESH_IDLE` (7 days) from its last use and
`KEYCLOAK_PLAYER_REFRESH_MAX` (30 days) at the most: the realm sessions and the client
`pocketbook-bff-signin` take those three at the import. The staff of `pocketbook-dev`
keep the defaults of Keycloak, a refresh token of 30 minutes and a session of 10 hours. The organizations `brand-a`
(`aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa`) and `brand-b` (`bbbbbbbb-…`) have a user of every
role each: the player, whose login is a UUID v7 with no email —
`019b2400-0000-7000-8000-00000000000a` in `brand-a`, `…-00000000000b` in `brand-b` — and
`support-a`, `finance-a`, `admin-a` and the same of `b`, staff whose logins are names of
a role and hold no email either; nobody signs in by an email (`loginWithEmailAllowed` is
off). `root` has the role `root` alone, no group, no organization and no email; it signs in
with a code and PKCE only: the direct grants of `pocketbook-dev` and
`pocketbook-bff-signin` deny it before its password, as `pocketbook-dev` denies a player. The file
holds no password and no secret, only `${KEYCLOAK_TEST_USER_PASSWORD}`,
`${KEYCLOAK_LOAD_CLIENT_SECRET}`, `${KEYCLOAK_BFF_ADMIN_CLIENT_SECRET}` and
`${KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET}` and the three lifetimes, whose values are in `.env`;
a test of `pkg/standtest` holds that. The user profile of the realm has the login and an
optional email, which no user of the file has. The `sub` of a token is the user name, not the internal id of
Keycloak, which BFF cannot choose: for a player that is its `player_id`. A token carries
`sub`, the roles, the audience and the organization with its id, and no name or email.

Started by hand, with the stand up and wallet-service running:

```bash
(set -a; . ./.env; go run ./cmd/bff)    # the API on 127.0.0.1:8084, /healthz on 127.0.0.1:8085
curl -s -H "Idempotency-Key: $(uuidgen)" -d '{"brand_id":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
  "full_name":"Ann Example","email":"ann@example.test","currency":"USD","password":"a password"}' \
  http://127.0.0.1:8084/signup
tokens=$(curl -s -d '{"brand_id":"aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa","email":"ann@example.test",
  "password":"a password"}' http://127.0.0.1:8084/signin)
token=$(printf '%s' "$tokens" | jq -r .access_token)
curl -s -d "{\"refresh_token\":\"$(printf '%s' "$tokens" | jq -r .refresh_token)\"}" \
  http://127.0.0.1:8084/token/refresh    # a new pair, before the access token expires
curl -s -H "Authorization: Bearer $token" -H 'Idempotency-Key: 1f2e…' \
  -d '{"amount":"300","currency":"USD"}' http://127.0.0.1:8084/deposits
```

wallet-service knows a player only from `player.events`, which player-service writes once
the player signs up: the player of the realm file never did, and its bets are refused with
`PLAYER_BLOCKED`.

### Keycloak, verified for this stage

- The image is `quay.io/keycloak/keycloak:26.8.2`. Its organization mapper puts the id
  into the token, as `organization: {"brand-a": {"id": "…"}}`, when `addOrganizationId`
  is set and the scope `organization` is in the token. A user of no organization signs in
  through `pocketbook-bff-staff` without a page that asks for one, and its token has no
  `organization` claim at all: `root`, checked by hand on 26.8.2. A realm that names its client
  scopes gets no default ones, so the realm writes the three it needs: `basic` (`sub`),
  `roles` and `organization`.
- The admin API of 26.8 takes a token only with the scope `kc-admin-api` in it, and the
  realm writes that scope too: Keycloak makes it after the clients of an import, and a
  client of the file could not name it otherwise. The service account of the load harness
  has `manage-users`, `view-users` and `manage-organizations` of `realm-management`, and
  no more: it gives a role by the groups `players`, `supports`, `finances` and `admins`,
  because naming a role takes `view-realm`. The admin of a run, in `admins`, gives the brand
  of the run its settings through `PUT /admin/brand`.
- **The service account of BFF is narrowed by the fine-grained admin permissions of
  26.8** (v2, `adminPermissionsEnabled`; PR-100308). It has no `manage-users`: one
  permission of the client `admin-permissions` lets it `view`, `view-members`,
  `manage-members` and `manage-membership` of the group `/players`, whose id the realm
  file fixes, and the role `query-users` lets it search — the search finds only what it
  may view, and is slow for it (about 70 ms), so BFF reaches a login by the link
  player-service recorded and searches only when none was. It makes a user only straight into `/players`, finds, gives a password to and
  removes only members of `/players`, and cannot map a role, impersonate, move a user to
  another group or touch the staff: a probe of the stand answered 403 to each of those
  and 2xx to the calls of BFF. `GET` of the realm itself answers its name and three
  flags, as to any admin of the realm. **What stays broad** is `manage-organizations`: the
  permissions of an organization in 26.8 are `view` and `manage` only, and `manage` also
  renames and deletes it, while the brands of a run are made at run time and have no id
  the realm file could name. The account may so create, change and delete any
  organization of the realm and its memberships — of the members of `/players`, since a
  membership also needs `manage` of the user. A leaked secret of the account lets one
  delete or rename brands and add or remove players from them, not touch the staff or
  give a role. Its secret lives in `.env` and BFF alone.
- The direct grant of `pocketbook-dev` denies a player with the Keycloak authenticator
  `deny-access-authenticator` behind a condition on the role `player`: the answer is 401
  with an HTML page, not the JSON of a grant, and no token.
- On this laptop Keycloak answers `/health/ready` about 11 s after its start and holds
  about 790 MiB idle; 100 users with their membership take about 4 s to make, and 100
  sign-ins about 3 s.

## Realtime

realtime-service is the one service of the outer contour (MEC-CONTOURS, MEC-REALTIME): it
shows a client the line and the client's own events over WebSocket, and takes the three
commands of a subscription and nothing else. Every action still goes to BFF as REST. The
core neither calls it nor waits for it, and a bet is taken while it is down (see
[When realtime-service is down](#when-realtime-service-is-down)). It has no database, no
Redis and no gRPC, and writes nowhere; the linter holds it (`realtime-own-internal-only`
and `realtime-no-redis-postgres-grpc` in `.golangci.yml`, with a fixture in
`testdata/boundaries/internal/realtime`). Its packages are in
[Layers inside a service](#layers-inside-a-service); its scenarios are one hub per
instance, under the hub's lock.

**Address.** `GET ws://127.0.0.1:8086/ws?ticket=<ticket>`, and `/healthz` and `/metrics`
apart on `127.0.0.1:8087`. A client takes its ticket from BFF, `POST /realtime/ticket`,
good for 30 s and signed with `REALTIME_TICKET_KEY`, which the two services share
(`pkg/ticket`). The handshake is refused before the upgrade: a ticket of another key or
of another version, an expired one, or one whose session is over gets 401; an `Origin`
that is not in `REALTIME_ALLOWED_ORIGINS` 403 (a handshake without `Origin` comes from no
browser and is let in); a handshake before the instance is ready, by the same check as
`/healthz` (its line read back and the start of its personal events known), or beyond
its `REALTIME_MAX_CONNECTIONS`, 503. A handshake is the one request of its
connection: the server keeps no connection alive after a refusal.
The session is the token the ticket was issued for: when it expires, the service closes
the connection with 1000, and the client takes a new ticket through BFF. A ticket is not
single-use: the service keeps nothing to remember it by, and its 30 s are the guard.

**Commands.** One JSON object in one text frame each way.

| Client sends | Server answers |
| --- | --- |
| `{"id":7,"op":"subscribe","topics":["event:8841","market:9120","live"]}` | `{"id":7,"type":"ack"}`, then a `snapshot` of every topic the connection did not have |
| `{"id":8,"op":"unsubscribe","topics":["market:9120"]}` | `{"id":8,"type":"ack"}` |
| `{"id":9,"op":"ping"}` | `{"id":9,"type":"pong"}` |

- `event:<id>` carries every market of a match, `market:<id>` one market, `live` the
  matches with a market open or suspended. The personal events of the player of the
  ticket come by themselves, with no subscription.
- `{"type":"snapshot","topic":"event:8841","seq":120,"data":{"event_id":"8841","markets":[{"market_id":"9120","selections":[{"selection_id":"…","odds":"1.85","status":"open","version":3}]}]}}`;
  `live` has `{"events":[…]}`. A topic the line does not know gets an empty snapshot
  with `seq` 0.
- `{"type":"delta","topic":"event:8841","seq":121,"data":{"selections":[{"selection_id":"…","market_id":"9120","odds":"1.90","status":"open","version":4}]}}`;
  a selection that left the line comes with `"removed":true`, and `live` gets
  `{"added":[…]}` or `{"removed":[…]}`.
- `{"type":"event","data":{"kind":"bet","bet_id":"…","status":"accepted"}}` (or `settled`,
  `voided`) and `{"type":"event","data":{"kind":"balance","currency":"USD","available":"290","held":"10","version":7}}`,
  only to the connections whose ticket has the player and the brand of the event. An
  event is a hint to read the state again through BFF, not a record: a player who is not
  connected at the moment does not get it.
- `seq` counts the deltas of a topic in the instance. A delta carries the whole state of
  the selections it names, with their version. While a client is busy, a new delta of a
  selection replaces the one still waiting in its queue and moves to its end (DEC-100090),
  so the `seq` of a topic may jump: the client takes any delta whose `seq` is above the
  last one it had, and never gets a smaller one. Every delta is encoded once and the same
  bytes go to every subscriber.
- `{"id":7,"type":"error","code":"TOO_MANY_TOPICS"}` refuses a subscription that would
  take the connection beyond 200 topics, and `BAD_TOPIC` one that names something else
  than the three kinds of topics; the command changes nothing and the connection stays.

| Close code | When | What the client does |
| --- | --- | --- |
| 1000 | The session of the ticket is over | Takes a new ticket and connects again |
| 1001 | The instance stops | Connects again after a random pause, with a new ticket, and subscribes again: every topic gets a fresh snapshot |
| 1008 | A message that is not one of the three commands, a binary frame, a message above 4 KB, or more than 10 commands a second (20 at once) | Nothing: it is a bug of the client |
| 1013 | The client did not keep up with what it subscribed to: its queue of 256 messages was full | Connects again, to fewer topics |

**Kafka.** The service reads and writes nothing else. Every instance reads `line.odds`
from its start at every start, with a consumer group of its own made up then
(`realtime-line-<uuid>`) that commits nothing, in fetches of 256 KiB at the most, and
`/healthz` answers 200 once it has read up to the ends the partitions had at its start.
It reads `bet.events` and `wallet.events` with another such group
(`realtime-events-<uuid>`) from where they ended at its start (DEC-100132): it takes the
ends of their partitions by offset before it reads any, its group starts every partition
it gets exactly there, and a partition made later from its first message. Every message
written after the ends were taken is read, however long the group takes to join and
whatever clock its producer has, and `/healthz` waits for the ends too. A group that
loses its membership and gets its partitions again goes on where it stopped
(DEC-100133): the reader keeps, for every partition, the offset after the last message
it handed on, and starts there when that is past the end at the start. The player then
gets what was written during and after the outage, and nothing from before it again, but
the messages of the last fetch before the loss may come twice. A message it cannot use
is skipped and counted in `realtime_messages_skipped_total{topic,reason}`
(`no_event_type`, `undecodable`, `invalid`), with a log line that names where it was and
not what it held; there is no dead-letter topic, which every instance would write again.
An event of a type it does not know is passed by uncounted.

**Limits**, each of its own and written out in `.env.example`:

| Layer | Limit |
| --- | --- |
| WebSocket, per instance | `REALTIME_MAX_CONNECTIONS` 1000, of them guests `REALTIME_MAX_GUEST_CONNECTIONS` 500; one more gets 503 |
| A connection | 200 topics, a message of 4 KB, 10 commands a second and 20 at once, a queue of 256 messages, 5 s to write one, a ping every 30 s; two goroutines, one that reads and one that writes |
| Kafka | two clients, 256 KiB a fetch of a request and of a partition, 500 ms of wait, no producer and no commit |
| Redis, PostgreSQL | none: no user, no role, no pool; the pools of the shared Redis still add up to 15 of its 28 clients |
| Stop | `REALTIME_SHUTDOWN_TIMEOUT` 10 s |

**Stop.** On SIGTERM the service takes no new connection and closes every one with 1001
at once (DEC-100090), while its server stops beside it: a handshake still sending its
headers does not hold the 1001 of the others. The clients have eight tenths of
`REALTIME_SHUTDOWN_TIMEOUT` to answer the close, and the readers of Kafka the shorter of
that and 5 s to leave their groups; a connection, a handshake or a scrape still open then
is cut. The process exits with 0 within the timeout, however many clients it had. The
timeout is 3 s at least: the client of Kafka pauses about a second twice on its way out
when the brokers are gone.

**Logs, metrics and traces.** The ticket and the address that carries it never reach a log
line or a span: the span of a handshake has its route and its status only. Amounts and
balances go to the client and nowhere else. A connection closed with 1008 or 1013 leaves
a line with the code. The metrics are `realtime_connections{kind}`, of the guests and of the players, `realtime_closes_total{code}`,
`realtime_handshakes_refused_total{status}`, `realtime_messages_skipped_total{topic,reason}`,
`line_selections` and `projection_lag_seconds{projection="line"}` of its copy of the line,
and `watchdog_stalls_total` of its three loops: `realtime-restore` while it reads the line
back, `realtime-hub` for one message of the line applied and sent, `realtime-events` for
one fetch of the personal events.

| Variable | Value in `.env.example` | Meaning |
| --- | --- | --- |
| `REALTIME_HTTP_ADDR` | `127.0.0.1:8086` | Address of `GET /ws`. |
| `REALTIME_ADMIN_ADDR` | `127.0.0.1:8087` | Address of `/healthz` and `/metrics`. |
| `REALTIME_SHUTDOWN_TIMEOUT` | `10s` | Time the service has to close every connection with 1001 and exit; 3 s at least. |
| `REALTIME_KAFKA_BROKERS` | `localhost:9092` | The brokers of Kafka, separated by commas. |
| `REALTIME_TICKET_KEY` | `pocketbook-realtime-ticket-key-of-the-stand` | **Required, no default in the code.** The key BFF signs the tickets with, 32 bytes at least. |
| `REALTIME_ALLOWED_ORIGINS` | `http://brand-a.localhost:8000,http://brand-b.localhost:8000,http://bo.localhost:8000` | **Required, no default in the code.** The origins a browser page may connect from, separated by commas: the pages behind `web-proxy`. The harness and the tests send no `Origin`. |
| `REALTIME_MAX_CONNECTIONS` | `1000` | Connections of the instance. |
| `REALTIME_MAX_GUEST_CONNECTIONS` | `500` | Connections of guests among them, with a ticket of no player (DEC-100172); a guest has no personal event. One more guest gets 503. |
| `REALTIME_MAX_TOPICS` | `200` | Topics of a connection. |
| `REALTIME_MAX_FRAME_BYTES` | `4096` | The largest message of a client. |
| `REALTIME_COMMANDS_PER_SECOND`, `REALTIME_COMMAND_BURST` | `10`, `20` | Commands of a client a second, and at once. |
| `REALTIME_QUEUE_FRAMES` | `256` | Messages waiting for a client. |
| `REALTIME_WRITE_TIMEOUT` | `5s` | Time one message, or a ping and its pong, has to reach the client. |
| `REALTIME_PING_INTERVAL` | `30s` | How often a connection is pinged. |
| `REALTIME_READ_HEADER_TIMEOUT`, `REALTIME_MAX_HEADER_BYTES` | `2s`, `8192` | Time a handshake has for its whole request, a body it declares included, and the size of its headers. |

Started by hand, with the stand up, line-service running and BFF on its port, and any
WebSocket client, `websocat` here:

```bash
(set -a; . ./.env; go run ./cmd/realtime)   # GET /ws on 127.0.0.1:8086, /healthz on 127.0.0.1:8087
ticket=$(curl -s -X POST -H "Authorization: Bearer $token" http://127.0.0.1:8084/realtime/ticket | jq -r .ticket)
echo '{"id":1,"op":"subscribe","topics":["live"]}' | websocat "ws://127.0.0.1:8086/ws?ticket=$ticket"
```

### When realtime-service is down

The odds on the screens of its clients stop changing and grow old; nothing else does. A
bet goes to BFF and wallet-service as before: one whose odds have left the line is
refused with `ODDS_CHANGED`, and the answer carries the odds of now. Acceptance and
settlement do not know the service, and its personal events are hints, so nothing is lost
with it: once it is back, a client takes a new ticket, subscribes again, gets a fresh
snapshot of every topic and reads its bets and its balance through BFF. A killed instance
reads the line back from `line.odds` when it starts again. `e2e/realtime_test.go` kills
the service under a connected client, takes a bet through BFF with a 201, reads its
`BetAccepted` from `bet.events`, where the relay of the outbox of wallet-service carries
it, starts the service again and gets a snapshot (RM-0008 AC-04).

## Settlement

`internal/settlement` is settlement-service (MEC-SETTLEMENT). It calls nobody and serves
no API: it reads `feed.results` and `bet.events`, keeps what it needs in its schema
`settlement`, and writes `BetSettled` to `settlement.events` through its outbox, where
wallet-service moves the money (see [Bets](#bets)). No Redis, no gRPC, no part of another
service: the linter holds it (`settlement-own-internal-only` and
`settlement-no-redis-grpc` in `.golangci.yml`, with a fixture in `testdata/boundaries`).

| Table | What it keeps |
| --- | --- |
| `settlement.results` | A version of the result of a market, one row a version, and the job of settling the bets of the market by it: the last bet it settled and `done_at` |
| `settlement.selections` | A selection and the latest version of the result that names it, with its outcome: where a bet meets its result |
| `settlement.bets` | The accepted bets from `BetAccepted`, and `voided_at` from `BetVoided` |
| `settlement.settlements` | A bet settled by a version, with its outcome and payout: the primary key `(bet_id, result_version)` lets a bet be settled once by a version |

**A result.** The group `settlement-results` reads `feed.results`. A version of a market
older than the one kept changes nothing. A new one is kept, in one transaction with its
inbox row, on its row of `results` and on the rows of its selections, and its job runs: a
page of 200 bets of the selections that carry this version, in the order of
`(selection_id, bet_id)`, a transaction a page, with the settlements, their `BetSettled`
and the place the job has reached. A job cut off goes on from the last page that
committed when the result comes again: the offset is committed only once the job has
ended. The same version again carries on with its job; with other outcomes it goes to
`feed.results.dlq`, which line-service writes to as well.

**A bet.** The group `settlement-bets` reads `bet.events`. `BetAccepted` keeps the bet,
makes the row of its selection when it is missing and reads it `FOR SHARE`: a result
that writes the row at that moment waits for the bet, and its job then finds it; a bet
whose result is there already, because its event came late, is settled at once, by the
latest version (DEC-100136). `BetVoided` marks the bet: no later version settles it.
`BetSettlementApplied` is not read.

**The payout** is the stake times the odds for a win, with the digits after the 18th
dropped in favour of the house (`money.MulTrunc`), nothing for a loss, the stake for a
void. `BetSettled` carries the target payout, what the bet pays in all by that version,
and the version of the result, which is also its `entity_version`. A new version gives a
new `BetSettled`: there is no command that cancels a settlement, and wallet-service
moves the signed difference.

| Metric | What it says |
| --- | --- |
| `settlement_bets_settled_total` | `BetSettled` written, by the jobs and for the late bets. |
| `settlement_bets_left_out_total{reason="overflow"}` | Bets a version of their result left unsettled because their payout has more than 18 digits before the point, each with a `WARN` line that names the bet and the version and no amount; the other bets of the market are settled. Left out by its first version, a bet keeps its hold, which `VoidBet` returns. Left out by a later version, it stays settled by the version before: when that one was a loss and the correction a win that overflows, the bet has no hold, and `VoidBet` returns its stake, not the win. None can come today: `WALLET_STAKE_MAX` × `FEED_RAW_ODDS_MAX` is 8000. The series is there from the start, at zero. |
| `kafka_consumer_lag{group}`, `dlq_messages_total{group}` | Of `settlement-results` and `settlement-bets`. |
| `outbox_pending_rows`, `outbox_oldest_age_seconds` | The outbox of the service. |
| `db_pool_acquired_connections{pool="settlement"}`, `db_pool_max_connections{pool="settlement"}` | Its pool. |
| `inbox_duplicates_total{consumer}` | Events delivered again and dropped by the inbox of a group. |
| `watchdog_stalls_total{loop}` | `kafka-consumer`, `outbox-relay`, `outbox-cleanup` and `settlement-batch`, a page of a job that outlives its 10 s. |

### Dead letters and `bin/dlq`

A temporary failure is tried again in place, with no limit, and the later messages of
its key wait: there is no retry topic, because one would break the order of a key
(DEC-100135). A message that can never be processed goes to `<topic>.dlq` with
`dlq-reason`, `dlq-group`, `dlq-partition` and `dlq-offset` and the headers it came with.
`make dlq` builds `bin/dlq`, which reads a dead-letter topic from its start to the end
it has when it is called, without a group:

```bash
make dlq
bin/dlq list -topic settlement.events.dlq            # partition, offset, key, event-type, group, reason; no body
bin/dlq replay -topic settlement.events.dlq -partition 3 -offset 17
bin/dlq replay -topic feed.results.dlq -all
```

`replay` sends a message back to its topic with its key, its body and its headers, the
`dlq-*` ones taken out and `dlq-replayed-from` added. Every group of the topic reads the
copy: the one whose handler failed has no inbox row for it and processes it, the others
drop it by their inbox or by a version. A compacted topic is refused, `line.odds` and
`player.events`: an old state would become the latest of its key.

### When settlement-service is down

Bets are taken as before, and the results wait in `feed.results`: nothing is settled
and no money moves until it is back. Then it goes on from its committed offsets: a job
cut off goes on from its last page, a result that came meanwhile settles every bet it
finds, and a bet whose `BetAccepted` it reads after its result is settled on arrival.
`e2e/settlement_test.go` settles a bet through BFF and a result of the feed, kills the
service with SIGKILL, takes a second bet with a 201 and sends a correction of the result,
starts the service again and sees both bets settled by the correction, the balance
through BFF and `BetSettlementApplied` in `bet.events`. A killed process holds its
partitions until the broker lets its member go, 45 s by default: the restart settles
after that.

## Player and PII

`internal/player` is player-service (MEC-PII): the only place of the personal data of the
players, and only encrypted. Other services, the events, the logs and the traces know a
player by its random `player_id`. It serves `PlayerService` to BFF and writes
`PlayerUpdated`, without personal data, through its outbox to `player.events`, where
wallet-service keeps its projection. It reads no topic and calls nobody; no Redis and no
part of another service (`player-own-internal-only` and `player-no-redis` in
`.golangci.yml`, with a fixture in `testdata/boundaries`). Its packages are in
[Layers inside a service](#layers-inside-a-service).

| Table | What it keeps |
| --- | --- |
| `player.players` | A player: status, KYC status, currency, daily limit, version, and its name, email and document as ciphertexts; an erased player keeps its row as a tombstone without a ciphertext |
| `player.player_keys` | The data key of a live player, wrapped by the master key: 61 bytes |
| `player.player_index` | The blind index of the email, `UNIQUE (brand_id, email_hmac)`: one address a brand |
| `player.player_logins` | The link of a player to its user in the identity provider: `issuer`, the realm, and `user_id`, `UNIQUE (issuer, user_id)`; no personal data, kept after the erasure |
| `player.access_audit` | Every read of personal data: whose, who, the role, the purpose, the trace and when |

**The keys** (`pkg/pii`, DEC-100141). Two secrets of the environment, `PLAYER_MASTER_KEY`
and `PLAYER_BLIND_INDEX_KEY`, each give a key of 32 bytes by HKDF-SHA256 under a label of
its own. Every player has a data key of 32 random bytes, wrapped by the master key with
AES-256-GCM and the player as its additional data, and never cached. A field is a byte of
version 1, a nonce of 12 bytes and the AES-256-GCM ciphertext with its tag, sealed with
the data key and the player and the name of the field as its additional data: moved into
the row of another player or into another column, it does not open. The fields are sealed
before a connection is taken and opened after it is back.

**The methods.** Each is one transaction, with its event in the outbox when it changes what
other services know.

- `Register` (`POST /signup`, with the `player_id` BFF gives and the `Idempotency-Key` of
  the sign-up, 1 to 128 bytes): the player active at version 1, its name and email sealed
  by a new data key, the blind index — HMAC-SHA256 of the brand and the email trimmed and
  in lower case — and `PlayerUpdated`, its registration unfinished: `login_made_at` is
  empty and `signup_key_hash` holds the SHA-256 of the key, never the key. The email of
  the brand decides the rest (PR-100308): held by an unfinished registration of the same
  key, the call is a repeat and answers the profile of that registration, read with its
  row in the journal; held by an unfinished one of another key older than
  `PLAYER_SIGNUP_TTL`, that one is erased as `Erase` does and the email registered anew;
  held otherwise, `ALREADY_EXISTS` `EMAIL_TAKEN`. A `player_id` that is registered gets
  `ALREADY_EXISTS` `PLAYER_EXISTS`, an erased one `FAILED_PRECONDITION` `PLAYER_ERASED`.
- `RecordLogin` (`POST /signup`, as soon as BFF has made the user, before its
  membership): the `Login` of the player, `issuer` and `user_id`, a row of
  `player_logins` and no personal data; another link of the player replaces it. A repeat
  of an unfinished registration answers it with its profile (`login` of
  `RegisterResponse`). An erased player, or one that is not there, `NOT_FOUND`; a user
  linked to another player, `ALREADY_EXISTS`; an issuer that is not a URL or an empty
  user, `INVALID_ARGUMENT`.
- `FinishRegistration` (`POST /signup`, once BFF has made the login): `login_made_at` set
  and the hash of the key cleared; from then on the player is found by its email. A
  finished registration gets the same empty answer; an erased player, or one that is not
  there, `NOT_FOUND`.
- `FindPlayer` (`POST /signin`): the player of an email in a brand whose registration is
  finished, by the blind index alone: nothing is decrypted, and the email does not leave
  the service. An email of nobody, of an unfinished registration, of an erased player, or
  a brand or an email that cannot be one get the same `NOT_FOUND`.
- `GetProfile` (`GET /me`): the row of the player and its row of the journal in one
  transaction; a read whose row is not written gets no answer.
- `SetLimits` (`PUT /me/limits`): the limit in force again changes nothing, no version and
  no event, 150 and 150.00 alike; another one is the next version and its event.
- `SubmitKyc` (`POST /me/kyc`): the stub, the document sealed and the status `SUBMITTED`,
  no event: other services do not know the status.
- `Erase` (`DELETE /me`): the key and the index deleted, the ciphertexts cleared, the row
  kept as a tombstone, the next version and `PlayerUpdated` with `deleted`
  (DEC-100142). It answers the `login` of the player, kept after the erasure, whose user
  BFF removes from the realm; none when none was recorded. Again: the same answer, no event. A player that never registered
  gets a tombstone of version 1 and its event, so that a later `Register` is refused.
  `BLOCKED` is never set: no method of the contract sets it.

`FindPlayer` is `Players.FindByEmail` of `internal/player/app`, on a turn: nothing is
decrypted, and an erased player is not found.

**Erasure, and the limit of it.** After `Erase` the personal data cannot be read in the
database: its key is gone, and so is its index. A backup taken before still holds the
wrapped key, and with the master key it opens: the promise holds for backups only once the
data keys live outside the backups of the database, in a key store, which is not in this
stage (DEC-100141). The stand has no backups. Bets and the ledger keep the player by its
id, and nothing of them changes (T-0015 AC-07).

**Logs and traces.** A personal value is a `pii.String` from the moment it is read: slog,
fmt with any verb and JSON print `***`. The logger of every service masks an attribute
whose name ends, after its last dot and in any case, with one of `pii.SensitiveKeys`
(`email`, `full_name`, `document_number` and the like), in a group too. The Collector
deletes the attributes of those names from every span with the processor `attributes/pii`
before anything else sees it; a test holds its list equal to `SensitiveKeys`. A status of
player-service never quotes what the request carried.

| Metric | What it says |
| --- | --- |
| `db_pool_acquired_connections{pool="player"}`, `db_pool_max_connections{pool="player"}`, `db_pool_acquire_waits_total{pool="player"}`, `db_pool_acquire_wait_seconds_total{pool="player"}`, `db_pool_acquires_total{pool="player"}` | Its pool, the acquires that waited and all its acquires. |
| `outbox_pending_rows`, `outbox_oldest_age_seconds` | Its outbox. |
| `watchdog_stalls_total{loop}` | `outbox-relay` and `outbox-cleanup`. |

### When player-service is down

Bets are taken as before: wallet-service checks a bet against its projection, not against
player-service. `/me` answers 503 and `DELETE /me` removes nobody from the realm, since the
erasure comes first. Once it is back, the events in its outbox go out.
`e2e/player_test.go` kills it with SIGKILL, takes a bet with a 201, gets 503 from `GET /me`
and `DELETE /me`, starts it again and sees the player registered just before the kill
reach the projection; its other test registers a player through BFF, settles its bet,
erases it with a realm that fails first, and finds the bet, its operations of the ledger
and the tombstone whole and a new bet refused `PLAYER_BLOCKED`.

## Shared packages

The contract of every block is in [Shared blocks in `pkg/`](#shared-blocks-in-pkg).
This section shows how the delivery packages keep theirs: three carry an event from the
service that writes it to the service that processes it, and two more keep the answers
of an API and the status of an entity. `wallet-service` runs a relay and the consumers of
`player.events` and `settlement.events`, settlement-service a relay and the consumers of
`feed.results` and `bet.events`. The inbox drops the repeats of `settlement.events` and
`bet.events` in the transaction of their handlers. A result is recorded in the inbox too,
but a repeat of it is not dropped: it carries on the job of its version, which the first
delivery may have left unfinished.

What they guarantee, and how:

- **No event is lost.** An event is marked `sent` only after Kafka has confirmed it. A
  relay that dies between the send and the mark leaves the event `pending`, and the next
  relay sends it again, under the same `event_id`.
- **An event can arrive twice and is processed once.** A handler works in one
  transaction and starts it with `inbox.Record`. For an event that was processed before,
  `Record` says so and counts it in `inbox_duplicates_total`, and the handler changes
  nothing.
- **The events of one key arrive in the order they were written.** The relay sends the
  head of the queue in the order of `seq`, a counter the database gives an event at its
  insert, and never an event while an earlier one is not confirmed. The caller has its
  part: the transactions that write events of one key take the same row lock before `Add`
  and hold it until they commit. The consumer hands the messages of one key to one worker
  of the partition, `hash(key) % workers`: they are processed one after another while the
  other keys go on.
- **One relay sends at a time.** Any number may run on one table, one in every instance
  of a service. The one that holds the single row of `outbox_relay_lease` sends. It
  remembers until when the lease is its own and writes the row again only when less of
  the lease is left than an iteration and its mark may take: every 3 s with the
  defaults, whether it has events to send or not. It counts that time from before it
  asked the database, so it stops sending no later than the clock of the database, which
  decides, lets another relay in, for as long as its own clock runs as fast. A machine
  that was paused, a frozen VM or a laptop that slept, can wake up and send beside the
  relay that took the lease, for three seconds at the most with the defaults: the price
  is events sent twice, none lost. The others only read the row, every 100 ms, until the
  lease has run out, 15 s after its holder last extended it, or was given up by a relay
  that stopped. Nothing is kept in a database session, no advisory lock, no `LISTEN`, no
  `SET`, no temporary table: the packages work through a connection pooler that gives
  every transaction another connection.
- **A slow handler stops the reading, not the consumer.** A full queue of a worker pauses
  its partition until the queues are half empty; the other partitions go on. The offset
  that is committed is that of the first message not processed yet, whatever the other
  workers have finished after it. A stop and a rebalance wait for the workers, commit and
  only then give the partition up.
- **A handler that fails.** An error wrapped with `kafkax.Permanent`, a message without
  the `event-type` header and a payload that does not decode go to the topic
  `<topic>.dlq`, with the reason in the header `dlq-reason`, and count in
  `dlq_messages_total`. Any other error is tried again in place, without a limit, and the
  later messages of the same key wait. An event no handler is registered for is skipped.
  A write to a dead-letter topic has 10 s of its own, not the time of a handler: a
  write that is cut off with its request on the way is tried again and lands in the
  topic twice, and there every message is an alert. A copy is left to the case that
  cannot be helped, an answer of the broker that was lost.
- **A relay that fails.** After a failed iteration it pauses, from 200 ms doubling to
  10 s, and then sends the head of the queue alone, one event, until an iteration
  succeeds: the events behind a head that cannot be sent are not written to Kafka again
  at every attempt. The mark of what Kafka confirmed has 2 s of its own after the
  iteration, so a send that used up its time, or was cut off by a stop, still gets its
  confirmed events marked.
- **A batch stops at its first failure.** `Send` hands the Kafka client the whole batch
  before any of it is sent, and one `Send` works at a time. Left to send by itself, the
  client sends what it has after a few milliseconds, a part of a batch included; when
  the broker refuses that part, the rest of the batch is written all the same, a later
  event of a key without the earlier one. When `Send` returns, with a confirmation, a
  refusal or its deadline, the client holds nothing of the batch: what was not confirmed
  is failed and taken out of the client, so no later send writes it. `Send` tells how
  many of the first messages are confirmed, and the relay marks those and no other. The
  consumer writes to a dead-letter topic the same way, one message at a time.
- **A send is over by its deadline.** `Send` keeps the last tenth of the time it was
  given, a second at the most, to take out of the client what was not confirmed; a
  client that does not let go in that time has the records taken from it by force. An
  iteration of the relay is therefore never longer than its 10 s and the 2 s of the
  mark, which is what the lease and the watchdog count on. A `Send` that waits for
  another one, and a worker of the consumer that waits to write to a dead-letter topic,
  give up when their own context ends.
- **A message has a largest size**, `kafkax.MaxMessageBytes`: 512 KiB for its key, its
  payload and its headers together. `Send` refuses a whole batch for one message over it,
  and `outbox.Add` refuses such an event before it is stored. Left to itself, the Kafka
  client refuses a record that is too large for a batch alone and writes the rest of its
  partition: a later event of the same key would lie in Kafka ahead of it.
- **Work that hangs is reported.** A watchdog watches every iteration of the relay, every
  pass of its cleanup, every attempt of a handler and every check of the ledger in
  `wallet-service`. Work that is still running 5 s after its own deadline gets one
  `ERROR` line and counts in `watchdog_stalls_total{loop}`; the stacks of all goroutines
  are saved to a file in the directory for temporary files, at most once a minute.

`outbox.Check`, `inbox.Check` and `idem.Check` tell whether the tables and the indexes are
where the queries of the package look for them. `wallet-service` calls those of the
outbox and of the keys before it starts. Each package with a table brings a set of
tests, `outboxtest`, `inboxtest` and `idemtest`, which the service runs on its own schema.

| Metric | What it says |
| --- | --- |
| `outbox_pending_rows`, `outbox_oldest_age_seconds` | The events not sent yet, and how long the oldest of them has waited. Read from the table at every scrape, so a relay that hangs still shows its queue. |
| `kafka_consumer_lag{group,topic,partition}` | Messages of a partition that are written and not processed yet. |
| `dlq_messages_total{group,topic}` | Messages sent to a dead-letter topic. |
| `inbox_duplicates_total{consumer}` | Deliveries of an event that had been processed before. |
| `watchdog_stalls_total{loop}` | Pieces of work that outlived their deadline and the grace. |

### Defaults

The values are in the configuration structs of the packages. `wallet-service` takes
those of the relay and the consumer as they are; the keys of `PlaceBet` have two
variables, `WALLET_IDEMPOTENCY_WAIT` and `WALLET_IDEMPOTENCY_TTL`.

| Where | Values |
| --- | --- |
| `outbox.DefaultRelayConfig()` | A batch of 100 events. A pause of 100 ms on an empty queue, and between two looks of a relay that waits for the lease. 10 s for an iteration. A lease of 15 s, extended when less than 12 s of it are left. After a failure a pause from 200 ms, doubling to 10 s, ±20 %, with no limit on the attempts. A sent event is kept 24 h; the cleanup runs once a minute and deletes 1000 rows a statement. |
| Constants of `pkg/outbox` | 2 s for the mark of the confirmed events, on top of the iteration; the lease has to be longer than both together. 1 s to give up the lease at a stop. |
| Constants of `pkg/kafkax` | The last tenth of a send, 1 s at the most, for the client to let go of the records that were not confirmed, before they are taken from it by force. 10 s for a write to a dead-letter topic. |
| `kafkax.DefaultConsumerConfig()` | 4 workers a partition, 64 messages in the queue of a worker. 10 s for an attempt of a handler. A retry in place from 100 ms, doubling to 10 s, ±20 %, with no limit. Offsets are committed every second, at a stop and when a partition is taken away; a commit has 5 s. A fetch with nothing to return is held 500 ms. A fetch takes 256 KiB at the most, and as much of one partition (DEC-100137). |
| `kafkax.MaxMessageBytes` | 512 KiB. |
| `idem.DefaultConfig()` | A key lives 24 h; a request waits 100 ms for another one with the same key. |
| `obs.DefaultWatchdogConfig()` | A grace of 5 s past the deadline of the work. A constant next to it: one goroutine dump a minute at the most. |
| `deploy/compose/kafka/topics.sh` | 12 partitions for each of the eight topics and the seven dead-letter topics; `line.odds`, `feed.events` and `player.events` compacted, `line.odds` and `feed.events` with their own settings of compaction. |
| `load/healthz.budgets.json`, `load/soak/load/bets.go` | The bets of the load: 50 a second in the soak and 10 in the smoke, on 500 selections, by 100 players in USD, EUR and USDT. |
| `deploy/compose/compose.yaml`, `pkg/standtest` | PostgreSQL with `fsync=off`, on the stand and in the tests. |

### Not built yet

- A retry topic with a delayed second attempt: not built at all, it would break the
  order of a key (DEC-100135). The command that sends messages back from a dead-letter
  topic is `bin/dlq` (see [Settlement](#settlement)).
- Shards of the relay: one relay sends for the whole table.
- The cleanup of the inbox: nothing deletes its rows yet.
- Kafka in the kind cluster: stage 13.

One known limit of the consumer is written down in the package comment of `pkg/kafkax`: a
message that is retried for ever, on a worker that gets no other message of its
partition, lets the window of uncommitted offsets grow by 16 bytes a message while no
commit moves. `kafka_consumer_lag` of the partition shows it.

## Tests

`make test` needs Docker and says so before it runs anything. Twenty-two packages test against
the real thing, in containers they start through `pkg/standtest` and remove when their
tests end:

| Package | PostgreSQL | Kafka |
| --- | --- | --- |
| `internal/wallet/ledger`, `internal/wallet/app`, `internal/player/app` | yes | |
| `pkg/idem`, `pkg/inbox`, `pkg/latch`, `load/soak/load`, `load/soak/measure` | yes | |
| `internal/wallet`, `internal/wallet/events`, `cmd/wallet`, `pkg/outbox`, `load/soak`, `load/soak/measure/canary` | yes | yes |
| `internal/player` | yes | yes |
| `pkg/kafkax` | | yes |

The criteria of stage 10 (T-0015) are tests: AC-01 `TestRegister_sealed`
(and `TestSeal` in `pkg/pii`), AC-02
`TestFindByEmail_blindIndex`, AC-03 `TestErase_dataUnreadable`, AC-05
`TestNew_masksPersonalData` (`pkg/obs`), `TestString` and
`TestSensitiveKeys_collector`, AC-06 `TestGetProfile_journaled`, AC-07
`TestErase_keepsMoney` and `TestDeleteMeErasesThenRemovesTheUser`; AC-04 is the
canary of every load run, whose scanner has tests of its own in `load/soak/measure/canary`.

- the images are those of the stand, and PostgreSQL is started with the command of the
  stand, with `fsync=off` and the limits of the connections; a test fails when
  `compose.yaml` names another image or another command;
- PostgreSQL is built the way `make up` builds the stand: the script
  `deploy/compose/postgres/init.sh` creates the role and the schema, then the migrations
  are applied with the goose library, under the role of the service and in the order of
  `make migrate`: the shared packages, then the service;
- a PgBouncer of the image of the stand stands in front of PostgreSQL, started by
  `start.sh` with `pgbouncer.ini` of the stand and one alias more, `*`, for the databases
  of the tests, which have no alias of their own: up to 42 server connections and 104
  clients each, what the user `wallet` has; `pg_hba.conf` of the stand gets one line
  more, which lets the user `wallet` in to them; a test fails when the tests start
  PgBouncer otherwise than `compose.yaml` does;
- every test gets a database of its own, a copy of that template, and connects under the
  role `wallet`, not as an administrator, through PgBouncer, as the service does; the
  migrations of the template go to PostgreSQL directly, as `make migrate` does. A test
  that calls the ledger from 50 clients at once has 38 of them in a transaction when the
  calls start, as many as PgBouncer lends a database; the others wait in PgBouncer for a
  server connection. A test that has to see a limit of an alias at work starts a
  PgBouncer of its own with the configuration of the stand, whose aliases lead to its
  database (`NewStandPgBouncer`);
- Kafka runs with the settings of the stand, and every test gets topics of its own;
- the passwords are made up when the container starts.

The tests of the packages do not sleep in the hope that something has happened. A relay
is "killed" by a producer of the test that sends and then never returns; a rebalance, a
paused partition and a full queue are told by signals of the consumer; what a relay does
to the database is looked for there until it is so.

That no event is lost on the way to Kafka takes two tests of `pkg/outbox`, both in
`relay_killed_test.go`. `TestRelay_killedAfterPublish` kills a relay between the send and
the mark: its lease runs out, another relay finds the event still `pending` and sends it
again, under the same `event_id`. `TestRelay_failedSendKeepsPending` is the other
half: an event whose send failed stays `pending`, however often the send fails, and is
sent once Kafka is back.

`pkg/outbox/outboxtest`, `pkg/inbox/inboxtest` and `pkg/idem/idemtest` are the contracts
of the three packages written as tests. A service runs them against its own schema, the
one its whole history of migrations builds: `internal/wallet` does.

The criteria of stage 5 are tests of `internal/wallet/app`, over gRPC on an in-memory
connection and PgBouncer: `TestPlaceBet_oneKeyOneBet` sends 50 `PlaceBet` with one key at once and
requires one bet, one hold, one key and one `BetAccepted`, and turns red without the
unique keys; `TestPlaceBet_refusalsStored` gets every code of refusal and its
stored answer; `TestPlaceBet_oneTransaction` cuts the transaction after every step
that writes, by an error and by its context, and finds nothing of it after the rollback;
`TestInsertBet_wrongRows` inserts every wrong row of the schema.

Without Docker the tests fail; they are never skipped. After the tests of a package its
containers are removed, and the package then fails if a goroutine is left: an open pool,
a relay or a consumer that did not stop, a check of the ledger that did not stop.

`LEDGER_SEED=<seed> go test -race -run TestOperation_invariants ./internal/wallet/ledger`
repeats one random sequence of the property test; a failure prints the seed.

## Migrations

The first migration is `internal/wallet/migrations/20261209222016_ledger.sql`: the three
tables of the ledger, `wallet.accounts`, `wallet.ledger_tx` and `wallet.ledger_entries`.
Stage 4 adds the migrations of the two shared packages that own tables, the outbox and
the inbox; stage 5 that of the keys, `pkg/idem`, the version of an account and the
tables of the bets in the schema `bet`. `make up` applies the migrations once the stand
is ready; `make migrate` applies them to a stand that is already up. Both can be run
again: with nothing new to apply goose says so, once for each of the four histories,
and the command returns 0.

- The tool is goose. A migration is one `.sql` file with plain SQL after a `-- +goose Up`
  line.
- One directory per service, `internal/<service>/migrations/`, next to the code that uses
  the tables. There is no top-level `migrations/` directory.
- The migrations in that directory are one history, also when the service owns several
  schemas: they are applied in one order and recorded in `<service>.goose_db_version`, a
  table in the schema named after the service.
- A shared package that owns tables keeps their migrations in itself:
  `pkg/outbox/migrations/` has the tables `outbox_events` and `outbox_relay_lease`,
  `pkg/inbox/migrations/` the table `inbox`. They are applied into the schema of every
  service that uses the package, as a history of their own, recorded in
  `<service>.goose_db_version_<package>`. The schema `wallet` therefore holds three
  tables of versions: `goose_db_version_inbox`, `goose_db_version_outbox` and
  `goose_db_version`.
- The order is fixed: the packages of a service first, by alphabet, then the service
  itself. A migration of a service may rely on a table of a package, never the other way
  round. The recipe of `make migrate` names the packages of every service.
- The SQL of a package names no schema, because the same files serve every service. The
  tables land in the schema of the service all the same: goose connects under the role
  of the service, and the stand has set the search path of that role to its schema, with
  `ALTER ROLE wallet SET search_path = wallet` in `deploy/compose/postgres/init.sh`. The
  setting belongs to the role and not to a connection, so it holds through a connection
  pooler too. For a role whose path leads to `public`, `outbox.Check` and `inbox.Check`
  return an error.
- A version is a UTC timestamp. A migration with an earlier timestamp that is merged later
  is still applied on the next run (`-allow-missing`); files are not renamed.
- A migration merged into `main` is never edited. A fix is a new migration.
- A service does not migrate when it starts.
- A migration creates neither a schema nor a role. goose creates its table of versions in
  the schema before the first migration runs, so the schema has to be there already: the
  stand creates it, together with the role of the service, in
  `deploy/compose/postgres/init.sh`, when it creates the database.
- A service has one PostgreSQL role, and the role owns the schema of the service. The
  migrations run under it, by a connection string of their own that goes to PostgreSQL
  directly, not through PgBouncer: `make migrate` gives goose
  `WALLET_POSTGRES_MIGRATE_DSN` for `internal/wallet/migrations/`, in the environment
  variable `GOOSE_DBSTRING` and not on the command line, where `ps` would show the
  password. `make load` hands its connection strings to the harness the same way, the
  harness passes the one of the service on to the service, and k6 gets none of them. Outside its schema the
  role has no rights. The account of the stand (`POSTGRES_USER`) creates the roles and
  the schemas and is used for nothing else.
- Operations and entries of the ledger are only added. The database does not enforce it:
  the role that owns the tables may change them. The queries of the ledger enforce it,
  and a test reads them to make sure none updates or deletes an operation or an entry.

`make migrate MIGRATIONS_ROOT=<directory>` takes the migrations from another tree, a
checkout of `main` for one; without the variable they come from this one. `make up` passes
the variable on. A package that has no migrations in that tree, because it got its tables
after the tree was made, is skipped with a line that says so. CI uses the variable to
apply the migrations twice: to an empty database, and on top of the migrations of `main`
(see [CI](#ci)).

## Seeing a trace by hand

The check that a request to the service ends up as a trace in Tempo is manual. Do it on a
fresh stand and before any `make load`: a load run leaves its own traces in Tempo, some
three thousand after a soak run, and the log lines they match are in `load/reports/`, not
in your terminal.

1. Start a clean stand: `make down`, then `make up`.
2. Start the service and keep its output: `(set -a; . ./.env; go run ./cmd/wallet)`,
   after a `make proto` on a fresh clone.
3. In another terminal send 50 requests:

   ```bash
   for i in $(seq 1 50); do curl -s -o /dev/null http://127.0.0.1:8081/healthz; done
   ```

4. Wait 40 seconds. The Collector decides 30 seconds after a trace began, and of fast
   successful traces it keeps one in ten; the chance that none of 50 is kept is below 1%.
5. Open Grafana at `http://127.0.0.1:3000` (`admin` / `admin`), go to Explore, choose the
   Tempo data source and search for the service name `wallet`. If the search finds
   nothing, wait another 10 to 20 seconds and search again: in the runs measured the
   traces appeared between 31 and 40 seconds after the last request, so 40 seconds leave
   little margin.
6. Open any trace found. It has one span, `GET /healthz`. Its Trace ID is the `trace_id`
   of one of the lines the service printed in step 2. The identifier may be shown without
   its leading zeros, so compare without them: what Tempo gives is then the end of the
   `trace_id` in the log. The search API of Tempo, for one, returns
   `8347075eeb66e07a1a62539b9355a36` for the trace the log calls
   `08347075eeb66e07a1a62539b9355a36`.

## Soak numbers

The soak program, `load/soak`, is a package per step of a run, each importing only
those before it: `profile` reads `load/healthz.budgets.json`; `measure` scrapes every
process and turns the samples into the outcome, with `measure/canary` searching for the
players' personal data; `chain` starts and stops the processes and checks the stand;
`load` drives them; `verdict` judges the outcome against the budgets; `report` writes
the Markdown and the JSON. `harness` holds the waits and the HTTP client they all share,
and the command itself, `load/soak`, runs the steps in order and stops what it started.

`make load PROFILE=soak` runs the chain feed-simulator, line-service, wallet-service,
player-service, BFF, settlement-service and realtime-service for 5 minutes and samples
them, the Redis of the stand and the pools of PgBouncer every 5 seconds. Every request
goes through BFF as a client sends it (RM-0007); since stage 10 the players register in
player-service, and the harness writes nothing to `player.events` (DEC-100143):

- the harness starts line-service and waits for its `/healthz`, notes where `feed.odds`
  and `line.odds` end and reads both from there, starts feed-simulator at 100 updates a
  second with a new seed, which the report names, then wallet-service, and BFF once
  wallet-service takes bets, player-service after it and BFF once both run; it makes an
  organization of the run in Keycloak with two players who never register, a support user
  and a member of finance, each an opaque login of a UUID v7 and nothing personal, and
  removes them all at the end. A player signs in through BFF alone (PR-100308): the staff
  sign in and renew their tokens through `pocketbook-dev`, which denies a player, and the
  two players who never register through `pocketbook-bff-signin` with its secret, the one
  client that grants a player by password; their refresh tokens, as every player's, are
  renewed through `POST /token/refresh` of BFF before the access token expires: each the
  first time at a point of its period, 300 s less 90, drawn from the seed of the run, then
  every period, so that the renewals come at a steady rate over the run rather than all
  together 210 s after the sign-ins;
- 100 players, five more who erase themselves, the noisy player, the probe of
  realtime-service and the users of k6 sign up through BFF, `POST /signup` with an
  `Idempotency-Key`, with a name, an email and a document that hold the marker of the run,
  a random token the harness never prints, and a password of 32 characters, and sign in
  by their emails through `POST /signin`. A sign-up, an erasure, a sign-in or a renewal
  BFF answers 503 is repeated as a client repeats it: five tries at the most, 250 ms
  after the first and twice as long each time up to 4 s, the sign-up with its
  Idempotency-Key. BFF answers 503 to a sign-in or a renewal when its Keycloak call does
  not fit `BFF_KEYCLOAK_TIMEOUT`, the wait for one of its two connections included, or
  when its limit on token-free routes, `BFF_OPEN_MAX_IN_FLIGHT`, is full. The report
  counts the repeats apart, and only a last answer that fails is an error of the run. The
  repeats have budgets of their own in the soak, `player_signup_retries`,
  `player_erase_retries`, `signin_retries` and `refresh_retries`, 3 each a run, the last
  two counting the harness's and k6's repeats together. For sign-ups and erasures the
  worst run measured repeated none. For sign-ins and renewals the floor of 3 is chosen by
  analogy, before any run measured them; the first CI soaks with the repeats confirm or
  revise it. A floor of 3 lets a slow CI runner's rare transient pass, and a stand that
  answers 503 to many requests still fails, though every one of them ends in a success. Each must then have in the realm a login of
  its `player_id` with no email, no name and no attribute (the admin API), sign in by its
  email through `POST /signin` to a token of its `player_id`, and submit its document
  (`POST /me/kyc`). A wrong password and an email of nobody must get the same refusal.
  The harness waits for wallet-service to know all of them from `player.events`;
- k6 reads the catalog through BFF at 100 requests/s, half of them the list and half one
  event of it, as ten users in turn, so that none of them comes near its limit; it signs
  them in through `POST /signin` (`CATALOG_BRAND`, and `CATALOG_USERS` of `email:password`)
  and renews their tokens through `POST /token/refresh`, repeating a 503 as the harness
  does (`RETRY_TRIES`, `RETRY_FIRST_MS`, `RETRY_CEILING_MS`, `load/tokens.js`). Each of
  its 50 virtual users keeps its own copy of the tokens setup signs in at one moment, and
  renews its copy the first time at a point of the token's life it draws itself, up to
  60 s before the expiry, then every 240 s. Renewed all 60 s before the expiry, the 500
  copies reached BFF within seconds and hundreds got 503, and the copies that failed
  signed in again by password (card C-0026). BFF of a run takes 1000 requests
  of an address a second (`BFF_IP_RATE_LIMIT_PER_SECOND`): the harness, its players and
  k6 all come from 127.0.0.1;
- the harness places 50 bets a second as `POST /bets` through BFF, with the token of the
  player, for the brand of the run: 100 players in USD, EUR and USDT, 300 each to start with and 5 for one player
  in ten, a top-up of 300 whenever a bet is refused for its money. A bet takes a
  selection of the line as the harness reads it from `line.odds`, with its odds and
  version, whatever its status: suspended, closed and forgotten selections answer
  `MARKET_SUSPENDED`. Once a second a player sets its daily limit through
  `PUT /me/limits`: three in ten to 150, one in twenty to the limit in force, which
  writes no version, the rest to none; a player reads its profile through `GET /me`,
  which must be the one it registered; and a player signs in again by its email through
  `POST /signin`, whose latency the report gives apart from that of `/me` and judges at
  its 99th percentile, and whose failures, and those of a renewal, are errors of the
  run. An eraser places a bet, erases itself with
  `DELETE /me` (204), is gone from the realm (the admin API finds no user by its
  login), waits for the tombstone in the projection of wallet-service, and then gets
  `PLAYER_BLOCKED` for a bet, 404 for `GET /me` and 401 for a sign-in by its email.
  Five erasers do so halfway through the load; `PLAYER_BLOCKED` comes from them and from
  the two players who never registered, and no player is blocked otherwise. The harness
  reads `player.events` from its ends: every version a registration, a change of a limit
  or an erasure caused must come (`player_events_lost`), and at the end the projection of
  wallet-service must hold every player at its version, limit and tombstone
  (`player_projection_mismatches`). It reads 20 balances and bets a second beside the
  bets, a bet as the support user of the brand;
- once a second a request without a token must get 401 and one of the support user to a
  route of players 403, `GET /balance` and `GET /me`, and every 5 s the noisy player sends 30 requests, four at a time, of
  which the ones over 20 in that second must get 429. A run in which one of the three
  never came fails; a 429 to anyone else counts against `rate_limited_unexpected`;
- the scenario makes every rule answer: a bet in twenty asks for odds 0.05 above the
  line, a bet in fifty has a stake out of the bounds, one in a hundred names a selection
  the service does not know and one in a hundred comes from a player of the run the
  service was never told of. A run in which a rule never answered fails, but
  `LINE_STALE`: a stand that works never falls five seconds behind its line, and the
  tests of the module get that code. One key in ten is sent again, half of them after
  the answer and half at the same time as the first request: it must get the same
  answer, or `ABORTED` while the first one runs;
- the harness reads `bet.events` and `wallet.events` too. When the bets have ended it
  waits, 30 s at the most, for every bet to have its `BetAccepted` and every hold and
  deposit its `BalanceChanged`: an effect that did not come is lost, a second `event_id`
  for a bet or for an operation of the ledger is a duplicate effect. At the end it reads
  the bets of its brand from the database through `wallet_load`;
- the line is judged from what the harness read of the two topics. The latency runs from
  the Kafka time of an `OddsReceived` of a new version of the feed to that of the first
  `LineUpdated` carrying that version (`feed_version`). An update of a new version with
  no such state within 30 s is lost, unless the market of its selection closed less than
  5 s after it was sent: the line drops the odds of a closed market, and odds and results
  travel on two topics. The close is a `CLOSED` state of the selection or the first
  result of its market in `feed.results`: a first update that lost the race to its
  result leaves its selection with no state at all. A state whose version of the line is
  not above the one before it is a regression; a tombstone forgets the selection;
- at the end the harness stops feed-simulator, which publishes the results of every
  match still live, waits until no selection it read is open or suspended, and compares
  the catalog in Redis, read as `line_load`, with the line, match by match and market by
  market; a match it has just read a message about is left to settle, one sync at the
  most. Then it waits until `line_selections` of line-service, wallet-service and
  realtime-service are all zero: the tombstones are what bounds the memory of the line,
  and the next run starts on an empty line. A line that does not empty fails the run;
- realtime-service starts once BFF runs, and every one of the 100 players connects to it
  with a ticket of BFF before the load starts (RM-0008, PR-100256): subscribed to `live`,
  five events and five markets of the line; every 20 s a player swaps one topic for
  another, and once a minute it connects again with a new ticket and closes its old
  connection a second after the new one is subscribed. Every message is checked against
  what was asked: a snapshot first, then deltas with a growing `seq`. Two probes run as a
  user of their own: every 5 s a client sends an unknown command and must be closed with
  1008, and every 30 s a client subscribes to the events of the line and, for 2.5 s
  without reading, asks for them again and again, 18 commands at once and 20 more at 8 a
  second, some 1.5 MB of snapshots, and must be closed with 1013; a run in which either
  never got its close fails. The slow client has a receive buffer of 4 KB and, on Linux,
  segments of 1 KB: Linux sizes the send buffer of the service by the segment of the
  peer, and on the loopback, with segments of 64 KB, it held 1.6 MB before a write of
  the service waited, so on the runner of CI the queue of 256 messages never filled and
  the probe never got its close. With segments of 1 KB it holds about 50 KB, and macOS
  about 600 KB; `TestSmallSocket_holdsLittle` holds it under 1 MB. A delta
  is timed from the Kafka time of its `LineUpdated` to the client, the event of a bet
  from the answer to `POST /bets` to a connection of its player, which has to get it
  unless it had no connection within 5 s after the bet. After the line has emptied every
  client closes, and the service must come back to no connection and to the goroutines
  it had before them; then 20 clients connect, the service gets SIGTERM, and each of
  them must get 1001.

The two runs below were made on one build to set the budgets of the chain, on
darwin/arm64 with 14 CPUs and the stand in Docker (OrbStack), PostgreSQL with
`fsync=off`; the acceptance runs of the stage are the tester's. Both passed all fifty
budgets. Neither lost an event or an update of the feed, gave a key two answers, left a
wrong row or a difference in the catalog, and no watchdog of the three services reported
a stall. The SSD of the laptop took 1.1 GB and 0.8 GB during the two runs.

| Measure | Run of 2026-12-11 03:53 UTC | Run of 2026-12-11 03:59 UTC | Budget |
| --- | --- | --- | --- |
| Seed of the feed | 6243055665442386542 | 14375250001144783107 | |
| Requests, rate % of the target | 30000, 100 | 30001, 100 | at least 95 |
| Request latency p50 / p95 / p99 / worst, ms | 0.35 / 0.57 / 0.98 / 16.1 | 0.30 / 0.43 / 0.63 / 7.2 | 5 / 20 / 50 / 1000 |
| RSS of wallet-service: slope MiB/min, peak MiB | 0.26, 45.3 | 0.20, 47.3 | 1, 200 |
| Goroutines of wallet-service: slope per minute, peak | 0, 145 | 0, 143 | 1, 400 |
| Bets, rate % of the target | 14999, 100 | 15000, 100 | at least 95 |
| Accepted / INSUFFICIENT_FUNDS / LIMIT_EXCEEDED / MARKET_SUSPENDED / ODDS_CHANGED / PLAYER_BLOCKED | 7509 / 220 / 1982 / 2704 / 516 / 2068 | 7684 / 225 / 2065 / 2777 / 541 / 1708 | each at least once |
| PlaceBet latency p50 / p95 / p99 / worst, ms | 5.6 / 11.5 / 13.6 / 40.8 | 5.3 / 10.7 / 12.7 / 33.3 | 20 / 50 / 100 / 2000 |
| Errors of the calls, idempotency violations, events lost, duplicate effects | 0, 0, 0, 0 | 0, 0, 0, 0 | 0, 0, 0, 0 |
| BetAccepted latency p50 / p99, ms | 51.5 / 100.9 | 51.8 / 100.6 | 150 / 500 |
| Updates of the feed, rate % of the target | 29988, 99.96 | 29998, 99.99 | at least 95 |
| Line latency p50 / p99, ms | 1 / 3 | 1 / 2 | 3 / 9 |
| Updates lost, excused by a close; regressions | 0, 0; 0 | 0, 1; 0 | 0; 0 |
| Lag of the consumer of line-service, messages | 1 | 0 | 10 |
| Selections, peak: line-service / wallet-service | 615 / 615 | 618 / 618 | 1500 |
| Reading the line back at the start, s: line-service / wallet-service | 0.11 / 0.11 | 0.10 / 0.10 | 1 |
| Catalog: oldest sync, s; mismatches | 0.66; 0 | 0.62; 0 | 3; 0 |
| Memory of Redis, peak MiB | 1.6 | 1.6 | 5 |
| line-service: RSS slope MiB/min, peak MiB; goroutines slope, peak | 0.37, 38.5; 0, 126 | 0.07, 42.1; 0, 123 | 1, 100; 1, 300 |
| feed-simulator: RSS slope MiB/min, peak MiB; goroutines slope, peak | 0.43, 32.9; 0, 17 | 0.12, 32.8; 0, 18 | 1, 80; 1, 40 |
| Ledger invariant violations; oldest ledger check, s | 0; 1.4 | 0; 1.4 | 0; 15 |
| Pools of the service in use, peak: requests / worker | 30 % / 50 % | 20 % / 50 % | 90 % |
| Oldest event in the outbox, s; lag of its consumer; lag of its line, s | 0.10; 1; 0 | 0.10; 1; 0 | 1; 100; 5 |
| PgBouncer, longest wait, ms; wait per transaction, ms | 0; at most 0.11 | 0; at most 0.11 | 100; 5 |
| Watchdog stalls, the three services | 0 | 0 | 0 |

- The line holds about 500 live selections and those of the markets closed in the last
  30 s; it does not grow over the run, and both copies were empty a minute after the
  feed stopped.
- line-service runs about 120 goroutines whatever the load: four workers for each of
  the 24 partitions of `feed.odds` and `feed.results`.
- The budgets of the chain are the worst of six soaks on the laptop and of the first
  soak of the runner of CI, times two to three (DEC-100104); the plan had started them
  far above it. Three of the plan were below twice the worst: the peaks of the
  selections (800), of the goroutines of line-service (150) and of the memory of
  feed-simulator (64 MiB) are 1500, 300 and 80. Seven were far above it, and are now:
  - the latency of the line, p50 3 ms and p99 9 ms, from 50 and 200: the worst was
    1 ms and 3 ms; Kafka counts its timestamps in whole milliseconds;
  - the lag of the consumer of line-service, 10 messages, from 100: the worst was 1,
    and three times that would fail on one pause of the consumer, because a sample is
    an instant and at 100 updates a second a tenth of a second of pause leaves 10
    behind;
  - reading the line back at the start, 1 s, from 10: the worst was 0.106 s, but the
    stand can hold ten minutes of feed that is not compacted yet, 60 000 states, and
    32 596 of them took 65 ms to read, with a consumer group to join first;
  - the oldest sync of the catalog, 3 s, from 5: the worst was 0.9 s on the runner, and
    the age runs up to one interval of sync, 1 s, between two syncs, so 3 s lets one
    sync come late and not two;
  - the memory of Redis, 5 MiB, from 32: the worst was 1.65 MiB, 1.5 of it an empty
    server, the catalog a few tens of KiB;
  - the goroutines of feed-simulator, 40, from 50: the worst was 18.

  The empty line at the end, not the peak, is the proof that the memory of the line is
  bounded.

- A dead letter of any consumer fails a run, under its group: `wallet-line` and
  `wallet-player` of wallet-service, `line` of line-service (`dlq_messages`, the
  fifty-first budget, added after these runs).
- Both copies of the line read `line.odds` from its start at every start. With the
  defaults of the Kafka client, 50 MB a fetch, the reading of 32 596 records of earlier
  runs, not compacted yet, left line-service at 64 MiB of RSS after the reading instead
  of 29: the heap the line keeps was about nothing, the rest was the garbage of the
  reading, which the process kept. A fetch of both readers now brings 256 KiB at the
  most; the same reading leaves 32 MiB and takes as long, 65 ms, and its memory no longer
  grows with what the topic holds, which compaction bounds anyway.
- A third run, on a stand whose `line.odds` held those 32 596 records, started
  wallet-service at 36 MiB instead of 71. It failed one budget, the lag of the consumer
  of line-service, 12 087 messages in the first sample: `feed.odds` held 24 000 updates
  a feed-simulator had written alone while no line-service ran, and line-service read
  them in its first seconds, refusing them as late. Its memory rose to 73 MiB over that
  catch-up: its consumer of the feed fetches with the defaults of the client, which
  bound a fetch at 50 MB.
- The memory of feed-simulator grows once, when the runtime takes a new piece of heap,
  and then creeps to a plateau: its live heap stays at 1 to 2 MB after every collection
  over a run of four minutes, and the scenario keeps a fixed number of matches.

The budgets are in `load/healthz.budgets.json`; a soak profile without any one of the
108 is refused before it starts. Stage 11b added the last two and judged the memory of
Redis anew. `redis_used_memory_growth_mib` replaces the peak: the highest `used_memory`
of a sample minus the one at the start of the chain, 0.5 MiB in the smoke, 2 MiB in the
soak and 1.5 MiB in soak-ci, because the names of earlier runs live six hours on top of
the 1.5 MiB of an empty server and would fail repeated runs; whether the names of the
stand fit its Redis is a test of `internal/line/catalog`. `line_names_keys_end` is the
keys a run leaves in Redis beside the catalog once its line is empty, beyond one for
every selection and every match of the run: 30 in the smoke, 40 in the soak, where two
keys a selection would leave hundreds. `INFO keyspace` counts an expired counter of BFF
until the server reclaims it, so the number moves by about a dozen either way and may be
below zero. And `line_names_missing`, 0 in both, is the selections and matches of the run
whose names `GET /catalog/selections` of BFF does not give at the end, asked a hundred at
a time without a token: line-service and BFF each keep the prefixes of the keys, and a
slip in either fails the run. `make load` and the harness both refuse to start without
`LINE_NAMES_TTL`, which an `.env` older than it lacks: line-service would keep the names
thirty days.

Stage 11b set its budgets from four soaks on the laptop, the branch and `main` twice
each, all of them passing, the worst run times two to three (PRA-ENG-SOAK-BUDGETS):

- `line_names_keys_end`: the smokes and soaks of the branch came to −13 to +1, the noise
  of the counters of BFF above, so 30 in the smoke and 40 in the soak;
- `line_goroutines_peak`, 300 to 400: line-service peaked at 171 and 175 goroutines,
  48 more than on `main`, the four handlers of each of the 12 partitions of
  `feed.events`;
- `line_consumer_lag_worst`, 10 to 15: the worst was 6 messages, in one sample;
- `redis_used_memory_growth_mib` stays at 1.5 MiB: the worst growth was 0.636 MiB,
  1.5 is 2.36 times it. The soak's later went to 2 MiB: in five soaks with the 3-minute
  warm-up of the site the worst growth was 0.898 MiB, 2.0 is 2.23 times it; soak-ci,
  without the site, keeps 1.5 MiB.

The descriptions cost the catalog: `GET /catalog/events` through BFF answered at a p50 of
1.51 to 1.63 ms, against 1.07 ms on `main`, and an answer carries about 2 KiB a match
against about 0.9, the teams, the league, the state and score, and the kind of every
market and selection.

Stage 11a added `realtime_guest_personal_events` before it: the twenty guests of a
run, with tickets of no player, get no personal event, at zero in both profiles. RM-0010 added ten before it, those of
player-service and the canary (see below). RM-0007 added seven: the slope and the peak of
the memory and of the goroutines of BFF, 1 MiB/min, 150 MiB, 1 a minute and 300
goroutines, `rate_limited_unexpected` 0, and two counters of BFF at zero,
`bff_rate_limit_failures` and `bff_redis_pool_timeouts`: a request its limit let through
uncounted, because Redis did not answer or no connection of the pool was free in time; `watchdog_stalls` counts the watchdog of BFF with the
others, and `pool_in_use_share` judged its pool of Redis with the pools of the service
until the pool's wait replaced it ([The soak of CI](#the-soak-of-ci)).
The latencies and the errors of the requests are now those of the catalog through BFF,
and those of the bets the time of `POST /bets`. The numbers of BFF follow the rule "the
worst measured, times two to three" (DEC-100104) over the two soaks of the stage on the
laptop: a peak of 54.6 MiB and 118 goroutines, so the 100 MiB of the plan, less than
twice the worst, became 150, and 300 goroutines stayed; the slopes stay at 1, as for
every process. Through BFF the catalog answered in 1.6 ms at the median and 5.8 ms at
p99 at worst, `POST /bets` in 7.1 and 16.2 ms, so the budgets of the requests and of the
bets kept their numbers. In the first of the two soaks the noisy player sent its thirty
requests all at once, and in the samples that met a burst all eight connections of BFF
to Redis were in use; it now sends them four at a time, which is a client over its
rate and not one that opens thirty connections, and the pool stayed at a quarter. Reports go to `load/reports/`, which git
does not track, with the logs of the five services next to them; CI attaches them to the run as
the artifact `load-reports`.

RM-0008 added fifteen budgets of realtime-service (PR-100256), and three earlier ones
judge it with the other services: `line_selections_peak` its copy of the line,
`line_restore_worst_s` its reading of the line back, and `watchdog_stalls` its three
loops. The two soaks below are the acceptance runs of stage 8 with the final harness and
the personal events started at the ends of their partitions and resumed after a lost
membership (DEC-100132, DEC-100133), back to back on the laptop above
(`soak-20261211T203621Z` and `soak-20261211T204205Z`, after the smoke
`smoke-20261211T203506Z`), and passed all seventy-three budgets; every slow probe got
its 1013, ten in each soak and one in the smoke. The budgets were set from the five
soaks of the stage made before them on its first build: the worst of those times two to
three (DEC-100104), rounded up to a whole unit. One of the five failed, on one sample in
which the pool of the background of wallet-service had 4 of its 4 connections in use
(`pool_in_use_share`, which no stage before had seen above 3), with no wait in
PgBouncer; every soak of the stage since has passed. The budgets were set on the laptop,
and CI stays within them: its run 48844024595, on the build before DEC-100132, passed
the soak, all 85 checks of the seventy-three budgets, with realtime-service at an RSS
peak of 36.6 MiB and a slope of 0.02 MiB/min, 245 goroutines at the peak and none more
at the end, deltas at 1.41 and 3.64 ms (p50, p99), the event of a bet at 100.8 ms (p99)
and a stop of 0.008 s; its probes got 10 closes with 1013 and 61 with 1008, and those of
the smoke before it 1 and 7. The delta p99 is the one budget set from CI: on the runner
it came to 3.64 ms in run 48844024595, 5.25 ms in the run on main after PR #14 and 6.00
ms in run 48875238209 of PR #16, the last far above the worst of the laptop, 3.65 ms, so
its budget is 15 ms, 6.0 times 2.5 (DEC-100104), and no longer 10. The delta p50 stays
at 5 ms, 2.8 times the worst of those runs, 1.78 ms.

| Measure of realtime-service | Acceptance run of 2026-12-11 20:36 UTC | Acceptance run of 2026-12-11 20:42 UTC | Worst of the five that set the budgets | Budget |
| --- | --- | --- | --- | --- |
| RSS: slope MiB/min, peak MiB | 0.06, 42.6 | 0.30, 43.7 | 0.45, 43.6 | 1, 100 |
| Goroutines: slope per minute, peak | 0, 241 | 0, 238 | 0, 243 | 1, 600 |
| Goroutines before the clients, once they had gone; excess | 29, 30; 1 | 29, 29; 0 | 1; 2 in CI | 4 |
| Connections, peak and once the clients had gone | 106, 0 | 104, 0 | 0 at the end | 0 |
| Delta latency p50 / p99, ms | 1.48 / 3.65 | 1.34 / 3.31 | 1.45 / 3.01 | 5 / 15 |
| Bet event latency p99, ms | 100.5 | 100.5 | 101.0 | 300 |
| Bet events: came, missed | 7124, 0 | 7706, 0 | 0 missed | 0 |
| Seq and protocol violations, unexpected closes, messages skipped | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |
| Probes closed: slow client 1013, unknown command 1008 | 10, 61 | 10, 61 | | each at least once |
| Lag of its line, s; reading it back, s; selections, peak | 0; 0.10; 616 | 0; 0.10; 617 | 0; 0.10; 616 | 5; 1; 1500 |
| Stop with 20 clients, SIGTERM to exit, s | 0.020 | 0.018 | 0.024 | 1 |

- A connection costs two goroutines, the one that reads and the one that writes: about
  240 with the 100 players, the probes and the reconnections that overlap, and 30 with
  none. In the five soaks that set the budgets the service had one goroutine more once
  the clients had gone than before them: the connection Prometheus of the stand kept
  open to `/metrics` between two scrapes, which came after the count before the clients
  was taken. `/healthz` and `/metrics` now close the connection after every request, and
  the acceptance runs ended with the goroutines they started with, or one more. The
  budget was 1; the first acceptance run ended with one more, the budget itself, so by
  the worst times two to three (DEC-100104) it was 2. The soak of CI run 49044022416 of
  PR #20 ended with 2 more, the budget itself, so it is 4, the worst of the laptop and of
  CI times two. A connection whose goroutines do not end leaves two of them, which this
  budget alone would let pass, but the connection stays counted until both have ended,
  and `realtime_connections_end`, 0, fails the run.
- A delta reaches its client 1.4 ms after line-service wrote its state, at the median,
  and 3.3 to 3.7 ms at p99. Kafka counts its timestamps in whole milliseconds. The event
  of a bet comes 50 ms after the answer at the median and 100 ms at p99, which is the
  relay of the outbox of wallet-service, as for `BetAccepted` read from `bet.events` by
  the harness.
- The stop takes some 20 ms: every client answers 1001 at once. Its budget, 1 s, is far
  above three times the worst, 0.07 s: a stop that waits for a client that does not
  answer, or for Kafka to let its groups go, takes 5 s or more, and 1 s still catches
  it; below it the budget would judge the scheduler.
- The projection lag stays at the budget of the line of wallet-service, 5 s: no sample
  of either has shown a lag.

### Settlement in the soak

Since stage 9 the chain has settlement-service, started after wallet-service, and the
feed corrects 5 % of its results with a second version 10 s after the first. One bet in a
hundred is voided by a member of staff with the role `finance` of the brand of the run,
through `POST /admin/bets/{id}/void`, before it is settled, and one more in a hundred
after its settlement is applied. The harness reads `feed.results` itself. When the feed
has stopped and the markets have closed, it gives the chain 30 s and then reads every bet
of the run through `wallet_load`: a bet of a closed market has to carry the latest
version of the result of its market or be voided, and what the operations of the bet but
its hold have moved on the cash and the debt of the player has to be its target, the
payout of that version or, for a voided bet, its stake. A settlement applied over a newer
one is counted from the `BetSettlementApplied` of `bet.events`. A run without a bet
settled again, or without a void before or after a settlement, fails.

The acceptance runs of the stage, two soaks back to back on one build and a smoke after
them, all three PASS (85 of 85 budgets in the soaks, 23 of 23 in the smoke):
`soak-20261212T005724Z`, `soak-20261212T010320Z` and `smoke-20261212T010913Z`; and the
soak of CI on pull request #18, run 48912176380, which passed 107 of 107 checks. A dash
is a number not taken from the run of CI. Two more runs of CI, below the table, set the
budgets of the latency.

| Measure | Soak 1 | Soak 2 | CI, run 48912176380 | Budget |
| --- | --- | --- | --- | --- |
| Versions of results read; corrections | 933; 38 | 936; 41 | — | |
| Bets settled by the latest version; settled again by a correction | 6879; 352 | 7448; 306 | 7154; 317 | |
| Bets voided before and after their settlement | 70, 70 | 76, 75 | 73, 72 | |
| Bets left unsettled at the end; money mismatches; settlements over a newer one | 0; 0; 0 | 0; 0; 0 | 0; 0; 0 | 0; 0; 0 |
| Result to `BetSettlementApplied` p50 / p99 / worst, ms | 174 / 1522 / 1627 | 178 / 1465 / 1976 | 210 / 2005 / 2122 | p50 750, p99 8000 |
| settlement-service: RSS peak MiB, slope MiB/min; goroutines peak | 41.3, 0.64; 134 | 40.1, 0.17; 134 | 37.5, 0.54; 134 | 100, 1; 300 |
| Oldest event in the outbox of settlement-service, s | 0.097 | 0.067 | — | 1 |
| Lag, messages: `settlement-results`, `settlement-bets`, `wallet-settlement` | 0, 3, 25 | 0, 4, 51 | 0, 3, 19 | 150 each (100 for the two soaks) |
| Pools in use, peak: settlement-service / the settlements of wallet-service | 40 % / 75 % | 30 % / 75 % | — | 90 % |
| Pool of the background of wallet-service: acquires that waited, time waited | 0, 0 s | 0, 0 s | 0, 0 s | 1 s (0, 0 s in the smoke) |
| PgBouncer, longest wait on `settlement` and `wallet_settlement`, ms | 0, 0 | 0, 0 | — | 100 |
| Dead letters of the three new groups; watchdog stalls | 0; 0 | 0; 0 | — | 0; 0 |

- The budgets of the settlement were set before the acceptance runs, from the worst of
  two soaks and one calibration run on the laptop, times two to three (DEC-100104): RSS
  41.5 MiB → 100, goroutines 134 → 300, p50 185 ms → 500, p99 1588 ms → 3200, the lag of
  `wallet-settlement` 37 → 100. The plan had the p99 at 2000 ms, below twice the worst.
  The acceptance runs stayed within them, but the lag of `wallet-settlement` reached 51,
  and a budget of 100 is less than twice that: after them the budget of the lag of the
  three groups became 150, three times 51, the top of the range, because the runner of
  CI ran worse than the laptop in stage 8.
- The latency follows the runs of CI, which run slower than the laptop: p50 / p99 of
  210 / 2005 ms in 48912176380, a p99 of 1909 ms in 48914328183, and 251 / 2817 ms in
  48915634225 on main, with a p95 of 2259 and a worst of 3242 ms. The p99 budget is
  8000 ms, 2.84 times the worst p99 of 2817 ms, and the p50 budget 750 ms, 3 times the
  worst p50 of 251 ms (DEC-100104); 3200 and then 5000 ms had fallen below twice the
  worst of CI as its runs came in.
- The settlements of wallet-service run three handlers on a pool of four. With four,
  the calibration run filled the pool in a burst, 100 % against the 90 % of the budget;
  the fourth connection is kept free so that a connection held past its handler shows.
- settlement-service runs about 130 goroutines whatever the load: four workers for each
  of the 24 partitions of `feed.results` and `bet.events`.

**The pool of the background is judged by its wait (C-0011).** Its relay, its check of
the ledger, its two handlers of `player.events`, its cleanup of the keys and a scrape of
`/metrics`, whose metrics of the outbox query its table, each take a connection of the
four, and a sample can find all four in use with none of them waiting: a soak of this
stage failed once on that, 4 of 4 against the 90 % of `pool_in_use_share`, with no wait
in PgBouncer, an outbox 0.103 s old and a lag of 1. The share of the pool stays in the
report and has no budget; `worker_pool_acquire_wait_s` judges what starves a pool, the
time its acquires waited for a connection over the run, from
`db_pool_acquire_wait_seconds_total`, the last sample less the first. The metric counts
only the acquires that got a connection: one given up at its deadline is not in it, and
the soak sees that case through `outbox_age_worst_s` and `watchdog_stalls`. Its budget
is 1 s: no run had measured it before the budget was set, and the smoke that first did
saw 0 s; a starved pool waits on most acquires of its relay, about ten a second, and so
seconds to tens of seconds over five minutes, while the opening of a connection waits a
few milliseconds. The acceptance soaks of the stage measured 0 waits and 0 s, and so did
their smoke, so the budget stays a floor; the run of CI will add its number. The other
pools keep their share budget (PR-100280).

### player-service and the canary in the soak

Since stage 10 the soak judges player-service like the other services, and ends with the
canary (T-0015, DEC-100143). Two runs back to back on the laptop, on the code of the pull
request after `make down && make up`, `load/reports/soak-20261212T084724Z` and
`soak-20261212T085318Z`, both PASS on all 127 checks of the 103 budgets:

| What | Run 1 | Run 2 | Budget |
| --- | --- | --- | --- |
| Players registered / erased | 117 / 5 | 117 / 5 | — |
| Limits set, of them changed; profiles read | 300, 101; 300 | 299, 100; 299 | — |
| Versions of the players caused / lost in `player.events` | 223 / 0 | 222 / 0 | lost 0 |
| Players the projection of wallet-service holds otherwise | 0 | 0 | 0 |
| `/me` p50 / p95 / p99 / worst, ms | 1.7 / 3.1 / 5.3 / 116.4 | 1.7 / 2.7 / 4.7 / 85.2 | p99 200 |
| Sign-ins by email through BFF; p50 / p95 / p99 / worst, ms | 424; 24.4 / 34.9 / 40.1 / 45.0 | 423; 23.5 / 34.5 / 37.5 / 46.5 | p99 1000 |
| Footprint of player-service: peak, MiB; slope, MiB/min | 23.9; -0.03 | 24.2; 0.66 | 100; 1 |
| RSS of player-service: peak, MiB; slope, MiB/min | 43.2; 0.19 | 43.9; 1.18 | no budget on macOS |
| Heap in use of player-service: peak, MiB; slope, MiB/min | 16.8; -0.67 | 15.3; 0.37 | —; 1 |
| Goroutines of player-service: peak; slope | 22; 0 | 23; 0 | 300; 1 |
| Outbox of player-service, oldest, s | 0.006 | 0 | 1 |
| Pool `player`: peak share; acquires waited, s | 40%; 0 | 40%; 0 | wait 1 |
| PgBouncer `player/player`, worst wait, ms | 0 | 0 | 100 |
| Canary: hits of the marker in 6 forms, in 44 sources | 0 | 0 | 0 |

**Memory is the footprint on macOS and the RSS on Linux** (PR-100308). Every process the
soak judges — wallet-service, line-service, feed-simulator, BFF, realtime-service,
settlement-service and player-service — is judged on the peak and the slope of its
memory, `*memory_peak_mib` and `*memory_slope_mib_per_min` in the budgets. On macOS the
harness reads the physical footprint of each, `footprint -f bytes --noCategories -p PID`,
every 5 s in a goroutine of its own outside the samples, which take the latest value; on
Linux, and so in CI, the memory is the RSS of `/metrics`, as before. On macOS the report
shows the RSS too, without a budget. Every process has a budget on the slope of its Go
heap in use as well, `go_memstats_heap_inuse_bytes`, 1 MiB/min on both systems
(`*heap_slope_mib_per_min`, in the soak: ADR-001 judges memory on runs of five minutes
or more, and the smoke has no memory budget). The reason is the investigation of stage 10:
the RSS of player-service climbed on the laptop at 0.29 to 2.06 MiB/min over the last two
thirds of a soak, above the budget of 1 in nine of seventeen runs, without a leak — its
live heap in heap profiles stood at 5.9 to 8.6 MiB, `TestServe_noMemoryPerCall`
holds it at 2.4 to 2.7 MiB after 6200 calls, and its footprint stood after the first two
minutes of the load while its RSS rose. The Go runtime returns pages with
`madvise(MADV_FREE_REUSABLE)`, which macOS takes out of the footprint at once and keeps in
`resident_size`, the RSS of client_golang, until it needs the memory. The second run above
shows it again: an RSS slope of 1.18 against a footprint slope of 0.66 and a heap slope
of 0.37. A warm-up of player-service before the load was tried in nine runs and did not
help, and is not in the harness. In the two runs the footprints peaked at 17.0 to
25.3 MiB and sloped at -0.03 to 0.66 MiB/min, the heaps peaked at 5.6 to 16.8 MiB and
sloped at -0.67 to 0.37 MiB/min. In each run one sample of realtime-service and one of
settlement-service had no footprint yet when it was taken, which the report counts.

**The memory slope of a Go process is taken less its runtime's reserve** (DEC-100217).
Every sample reads the reserve from the same `/metrics` as the RSS: the free heap the Go
runtime keeps without giving it back to the OS, `go_memstats_heap_idle_bytes` less
`go_memstats_heap_released_bytes`, and the stacks of its goroutines,
`go_memstats_stack_inuse_bytes`. The budget, 1 MiB/min as before, judges the slope of the
memory less that reserve. When the load arrives the runtime grows its stacks and keeps the
heap it freed for the next allocations, a step of a few MiB that then stands, and one step
inside the last two thirds of a five-minute run reads as growth with no leak. A leak of the
heap or of native memory still lifts what is left; a leak of goroutines is judged by their
own slope. The peak stays on the memory itself, the report shows the raw slope beside the
judged one without a budget, and every sample carries the reserve, so a later step can be
placed in it or outside it. The site, which is not Go, is judged on its memory as before.
In reports from before this change, `memory_slope_mib_per_min` of a Go process is the raw
slope, now `raw_memory_slope_mib_per_min`: old and new reports are not compared on that
field.

**The sign-in is measured under the load.** Every player-type user of a run signs up and
in through BFF, as above, and at the rate of the players one signs in again by its email;
its latency is judged at its 99th percentile, 1000 ms at the most until runs of CI set
it, and a failure of a sign-in or of a renewal is an error of the run.

**The goroutines of BFF are the connections open to it.** BFF runs about 25 goroutines of
its own — the gRPC clients, the transports to Keycloak, the listeners — and one for every
connection a client keeps open, `net/http.(*conn).serve` waiting for its next request. In a
soak that is 50 connections of k6, one a virtual user, and those of the harness. The soak
of CI of the pull request failed once on the slope of the goroutines of BFF, 1.091 a minute
against 1, peak 176; goroutine profiles of BFF on the laptop, taken every 30 s through a
build with `net/http/pprof` added by `go build -overlay`, showed no stack of BFF growing:
only the idle server connections moved, 103 at the start of the load, 145 at 30 s, 59 to
61 later, and with them the total, 81 to 85. The harness held them: its one client for BFF
kept every connection a burst had opened — the sign-ups just before the load, 94 — until
BFF closed it after `BFF_IDLE_TIMEOUT`, a minute, and opened more for the renewals of the
tokens late in the run, 7 to 10, so the goroutines of BFF followed the busiest minute of
the harness. Since round 4 the harness closes a connection to BFF that no request has used
for 2 s (`bffIdleConnTimeout`, `load/soak/load/bffclient.go`), and the renewals go through the same
client: in the same profile the harness holds 6 to 7 connections from 30 s on, and BFF 80
to 85 goroutines, with no step. The renewals of the tokens of the players, who all sign in
just before the load, came in one wave at 210 to 300 s, inside the window of the slopes;
they are spread over the run since (`firstRenewal`, `load/soak/load/tokens.go`).

**The slope of the goroutines is taken of their floor.** Every sample of the goroutines of
a process in the last two thirds of the run, before its end, is lowered to the lowest of
the last three samples, itself and the two before it, and the budget, 1 a minute, judges
the Theil–Sen slope of all of them, 40 points in a soak of five minutes. The three are the
samples of the 12.5 s up to it: a sample is taken a few milliseconds after its tick, and
15 s took in a fourth one, the sample three steps back whenever it was later than the one
judged, at 28 to 43 % of the points of the 39 soaks of CI, as the scheduler had it. A
request in flight lifts a sample, never the floor; a goroutine left behind lifts the floor
from then on. BFF counts its requests in flight in `bff_requests_in_flight`, and
realtime-service its connections in `realtime_connections`, two goroutines each, the one
that reads and the one that writes; the soak takes both from the goroutines before the
floor, and the peaks stay judged on the samples themselves. The slope was first taken of
the minimum of every whole 30 s, six points from 100 to 280 s, and one step of two
goroutines with a dip beside it read as 1.33 a minute: once for BFF in a soak of CI, minima
79, 79, 81, 81, 79, 83, and once for realtime-service, 269, 267, 269, 269, 270, 271.
Goroutine profiles of BFF taken every second in two soaks of CI on the laptop, the second
beside its TCP connections read by `lsof`, showed where the steps of BFF come from, and no
stack of BFF growing. The transport of the realm opens a second connection to Keycloak when
two calls meet (`MaxConnsPerHost` 2) and closes it after its idle minute, 61 to 78 s later:
two goroutines, `persistConn.readLoop` and `writeLoop`. The keys of the realm are read on
`http.DefaultTransport` when BFF starts and every 5 minutes, about 10 s before a soak ends,
on a connection kept 90 s. The connections of the load program to BFF move by one or two.
The report shows the floor of BFF and of realtime-service at the start and at the end of
the last two thirds. Over the 39 soaks of CI before the floor it keeps every process within
the budget, BFF at 0.77 at the most and the others at 0, while a leak of 1.25 goroutines a
minute added to their samples fails 34 of the 39 for BFF and all 39 for the others, and one
goroutine left for every 50 requests, about 205 a minute, fails every one. A run whose
samples stopped, 30 s of the last two thirds without one, fails: the samples left would
tell a slope of 0. The smoke of 30 s has no slope; no budget of it judges the goroutines.

**`/metrics` is never compressed** (`pkg/obs`, `DisableCompression`): its scrapes are local,
Prometheus of the stand and the soak, and the gzip writer of a scrape, about 1.5 MiB, was
the largest spike of the heap of a small service, whose footprint the soak judges on
macOS.

**An email of nobody takes as long as a wrong password.** On the stand, one BFF and one
player-service against the Keycloak of the stand, 50 sign-ins with an email of nobody and
50 with a wrong password of 50 players, one after the other in turn, four a second: the
medians are 52.8 and 54.3 ms, the 90th percentiles 56.2 and 56.7 ms and the means 50.3
and 49.3 ms, and all 100 answers have one body. Both paths read the lock in Redis and ask
the realm once with the password given; only a wrong password counts towards its lock, one
more write to Redis.

The canary searched, in each run, the 7 logs of the services; every span the Collector
wrote during the run; every topic of Kafka from its start; every table of every schema;
the database of Keycloak, the files of its H2 in its container, read through `docker
compose exec` (PR-100303), 11.0 to 11.5 MB a run, which must hold at least one login of
the run, a `player_id` the run made, or the canary fails; and the log of the Keycloak
container, `docker compose logs keycloak`, 0.6 to 1.0 MB. Put an email with the marker
into the login of each player, and a smoke run finds it 1809 times in Keycloak and fails.
The marker is the run token as it is, in lower-case hex and in the stable core of base64,
standard and URL, at each of its three places in a group of three bytes. The Collector
wrote 4.8 MiB of compressed spans a run to `load/reports/spans/spans.json`; it renames a
file of 100 MB and keeps ten such, and the harness deletes those at the start of a run.

### The site in the soak

Since stage 11 the server of the site runs with the bets unless `SITE=off`, and k6 asks
its pages through `web-proxy` beside the load of the chain (MEC-WEB, «Выдержка»). The soak asks 20
pages a second. The first CI run of the site asked 50 and failed, on the budgets of BFF,
not of the site.

The harness starts the site as `pnpm --dir web/site start` does: Node with
`NODE_ENV=production`, so React renders with its production build, and an old space of at
most 256 MiB. The numbers below were measured before it set `NODE_ENV`, on React's development
build.

**What a page costs.** Two runs of two minutes at the rates of the soak on the laptop (14
CPUs), the CPU time of every process read with `ps` every 5 seconds: the site used 0.175 of
a CPU at 50 pages a second and 0.061 at 10, so about 2.9 ms of CPU a page and 0.03 of a CPU
for its catalog and its timers. `web-proxy` used 0.3 % of a CPU at 10 pages a second. The
services of the chain and k6 used about 1.3 CPUs beside it.

**What it does to the others.** On the 4 CPUs of a runner of CI the catalog through BFF
had p95 4.8 to 5.8 ms and p99 7.7 to 10.8 ms in the three green runs before the site, and
24.7 and 84.8 ms with the site at 50 pages a second, over the budgets of 20 and 50. The
site itself had a time to the first byte of 68.8 ms at p95, 273.6 ms at p99 and 2.6 s at
worst there. The laptop with 10 of its 14 CPUs kept busy by `yes`, two runs of two
minutes for each rate:

| Pages a second | Catalog p95, ms | Catalog p99, ms | Site TTFB p95 / p99, ms | Delay of the loop p99 / worst, ms |
| --- | --- | --- | --- | --- |
| 50 | 10.0 and 9.7 | 18.5 and 20.0 | 17.3 / 34.9 and 16.9 / 38.4 | 25 / 63.6 and 25 / 137.7 |
| 10 | 8.1 and 8.6 | 14.4 and 15.8 | 17.5 / 25.1 and 15.5 / 22.1 | 10 / 70.4 and 10 / 26.4 |

**Why 20.** The rate is chosen for CPU. By the cost above, 20 pages a second take about
0.09 of a CPU of the laptop, less than half of the 0.175 that 50 took, the rate that held
the catalog of the CI runner over its budgets. 20 also asks twice the pages of 10, 6,000
in five minutes, so a smaller leak per page shows in the slope: a leak of 0.9 KiB a page
grows the memory by 1 MiB a minute and fails it. Three soak runs at 20 on the laptop had
the catalog at p95 2.6, 2.6 and 2.5 ms and p99 4.0, 3.7 and 3.6 ms.

**The soak of CI runs without the site.** On a CI runner the site and its page load share
4 CPUs with the chain. Over the CI runs of the site's pull request, the median catalog p99
was about 11 ms without the site and about 29 ms with it. Running the site under
`nice -n 10` did not help: run 49801300756, on an AMD EPYC 9V74, had a catalog p99 of
61.7 ms. So CI runs its soak without the site, `make load PROFILE=soak-ci SITE=off` ([The
soak of CI](#the-soak-of-ci)): no site, no page load, no site budgets, and the report says
so. The soak on the laptop still runs the site and judges its budgets, and the smoke and
`make e2e` on CI still run the site. The same CI run also showed
the site's RSS climbing in steps, 214, 216, 221 and 224 MiB, with a flat live heap and
flat external memory: a memory slope of 2.41 MiB a minute, tracked on card C-0019.

**The budgets of the site.** They follow PRA-BUDGETS-RULE: the worst measured times 2 to
3, never under twice the worst. The worst came from CI runs 2, 3 and 4 of the site's pull
request, the rerun of 4 and run 5 (49759790896, 49769660692, 49780637929, 49787490648), on
4-CPU runners: an AMD EPYC 9V45 for run 4 and its rerun, an Intel Xeon 6975P-C for run 5.
The laptop runs were all lower. The slopes stay at 1 MiB a minute, the 5xx and the
watchdog at 0. The CI soak no longer runs the site, but its soak budgets stay: they hold
the laptop to at least twice its worst.

| Profile | Budget | Worst measured | Where | Budget now | Multiple |
| --- | --- | --- | --- | --- | --- |
| soak | Time to the first byte p50 | 9.0 ms | run 3, 49769660692 | 25 ms | 2.8 |
| soak | Time to the first byte p95 | 28.7 ms | rerun of run 4, 49780637929 | 75 ms | 2.6 |
| soak | Time to the first byte p99 | 65.6 ms | rerun of run 4, 49780637929 | 175 ms | 2.7 |
| soak | Delay of the loop p99 | 50 ms, the bound of a bucket | run 3 and the rerun of run 4 | 100 ms | 2 |
| soak | Delay of the loop, worst | 247.5 ms | run 4, 49780637929 | 700 ms | 2.8 |
| soak | Memory peak, RSS on Linux | 221.2 MiB | rerun of run 4, 49780637929 | 500 MiB | 2.3 |
| smoke | Delay of the loop, worst | 161.2 ms | run 5, 49787490648 | 400 ms | 2.5 |

**What the memory verdict depends on.** The footprint of the site sometimes falls in a
run, and the slope over the last two thirds depends on when. At 10 pages a second it fell
by some 55 MiB in both soak runs, at the 100th and at the 135th second, grew back within
half a minute and crept up by 4 to 5 MiB after it: the slopes were 2.2 and 1.0 MiB a
minute against a budget of 1, and both runs failed. At 20 it fell by 11 MiB at the 215th
second of one run and stayed down: the slope was -3.8 MiB a minute, and the run passed.
The fall is not tied to the rate, and 20 does not avoid it. This is tracked on card
C-0019.

**The warm-up.** The site's footprint takes minutes to settle: it jumps to about 159 MiB
while Node compiles the modules, falls back between the 75th and the 215th second of the
site's life, then climbs again. A five-minute soak judges the slope from its 100th second,
on that climb: six of ten clean runs on the laptop failed the budget of 1 MiB a minute with
a flat live heap, while a 60-minute run levelled off at 161 MiB with a slope of 0.14. So
the soak has `site_warmup`, 3 minutes: once the site answers its `/healthz`, k6 asks its
pages at the soak's rate for that long, and only then does the load start. The judged
window opens at about 280 s of the site's life, past the early falls; over four 20-minute
runs its worst slope was 0.65 MiB a minute, against 0.91 without a warm-up, and no
longer warm-up brought it under 0.6. The warm-up's pages count neither in the time to the
first byte nor in the pages, but a failed k6, a 5xx among them or a site that exits ends
the run with an error. The rest of the chain runs through the warm-up too, and whether a
number covers it depends on where it is counted from:

- From the load's start: the samples, and so every slope and peak; the site's pages and
  their time to the first byte; the latency of the line, for the updates `feed.odds` got
  during the load; the latency of realtime-service's deltas, for the states `line.odds`
  got from the load's start until the clients go; the delay of the site's event loop;
  BFF's waits for its Redis pool.
- From the start of a process or of the chain, the warm-up included: the watchdog stalls
  of every process, `site_watchdog_stalls` among them; BFF's rate-limit failures and Redis
  pool timeouts; realtime-service's seq violations and unexpected closes, which its
  clients count from their start; the updates the line lost; the growth of Redis's used
  memory and the keys left at the end, against what Redis held when the chain started.

The report gives the warm-up and the site's age when the load started.

**The heap slope.** The heap of V8 in use at a sample is a sawtooth of its young
generation, 16 to 47 MiB under the soak, and samples 5 s apart fall in a random phase of
it. Its slope lay between -2.2 and 1.77 MiB a minute in eleven clean runs on the laptop,
and a CI run failed at 2.77 against the budget of 1 while the troughs of its sawtooth
stayed flat from start to end. The budget therefore judges the live heap,
`site_heap_used_after_major_gc_bytes`: the heap right after the last major GC. At 20
pages a second the site made a minor GC every 0.8 s and a major one every 4.6 s, so the
last two thirds hold 36 to 40 fresh readings. The report counts them, and a run that
judges the heap fails with fewer than 10: a gauge that stopped would give a flat series
that passes. The heap after any GC is no better: the old generation fills between two
major GCs, and its slope was 1.03. Two clean soak runs had a live heap slope of 0.088 and
0.091 MiB a minute, while their sawtooth had 1.77 and 1.28; a site that keeps 1 KiB of
the heap for every page had 1.33 and failed. The sawtooth stays in the report without a
budget.

**Where a step of the memory lies.** The site's memory can grow in steps while its live
heap stays flat, and the report tells whether V8 or the allocator took them. `/metrics`
gives the heap V8 allocated, in use or not, `site_heap_total_bytes`
(`process.memoryUsage().heapTotal`); the pages of it the process touched,
`site_heap_physical_bytes` (`total_physical_size` of `v8.getHeapStatistics()`); and the
heap allocated by space, `site_heap_space_size_bytes{space}` (`space_size` of
`v8.getHeapSpaceStatistics()`; V8 names the spaces, so a scrape adds no series). The
report shows, with no budget, the slope and peak of the allocated heap, the peak of its
young generation, `new_space`, and the slope and peak of the memory outside the heap: the
memory judged, the footprint on macOS and the RSS on Linux, less the touched pages of the
heap. A step outside the heap while the allocated heap stays flat is the allocator's; a
step of the allocated heap is V8's, and `new_space` shows whether its young generation
grew. The table "Site over time" has a row for every sample: footprint, RSS, allocated
heap, live heap, `new_space`, external and malloced memory, which before were only in
the JSON, `chain_samples[].site`.

**The worst delay of the loop.** The histogram of the delay of the event loop bounds a
delay only within up to three times: its buckets go 0.5 s, 1 s, 2.5 s. The site also gives
the greatest delay since its start, `site_event_loop_delay_max_seconds`, and the report
takes the lesser of the two, so a worst delay of 734 ms reads 734 ms, not 1000.

### The soak of CI

CI runs its own profile, `soak-ci`, with `SITE=off`: the soak's load without the site, and
the soak's budgets except the site's, 111 in all. Only the latency budgets, BFF's Redis
pool wait and the growth of Redis differ: soak-ci holds the growth of Redis at 1.5 MiB,
under the soak's 2 MiB, which was measured with the site warmed up. Every CI
runner has 4 CPUs, but the processors differ, and chain latency differs tenfold and more
between them: the catalog through BFF had p99 154 to 263 ms on an AMD EPYC 7763 and 7 to
8 ms on an Intel Xeon 6973P-C or 6975P-C. All four soaks on an AMD EPYC 7763 failed the
laptop's latency budgets, three of them, one on `main`, with no errors at all. The laptop
keeps `soak` and its strict budgets.

The latency budgets follow PRA-BUDGETS-RULE: the worst on CI times 2 to 3, never under
twice the worst; close to 3 here, because only four runs landed on the slowest processor.
A soak budget already at twice the CI worst or more stays as it is. The worst is taken
over every CI soak since CI dropped the site: runs 49808210275, 49867174114, 49880146905,
49990211064, 50006407410, 50019691451, 50030815829 and 50033455104, with their second
attempts, on an AMD EPYC 7763, 9V45 or 9V74 and an Intel Xeon 6973P-C, 6975P-C or
Platinum 8573C. The second attempt of 50033455104, `soak-20261217T110501Z` on an Intel
Xeon Platinum 8573C, changes no worst value: catalog p99 46.1 ms, bet p50 8.3 ms, delta
p99 11.7 ms, event p99 101.2 ms. The first attempt of 49990211064 is left out: Keycloak
answered 503 to sign-ins and 3,290 requests failed, so it measured a failing stand (card
C-0026). `soak-ci` would still pass every latency that run measured; the closest is its
`/signin` p99, 862 ms.

| Budget | Worst on CI | Run | Processor | `soak` | `soak-ci` | Multiple |
| --- | --- | --- | --- | --- | --- | --- |
| `latency_p50_ms`, the catalog | 5.28 ms | 50019691451, attempt 1 | AMD EPYC 7763 | 5 | 15 | 2.84 |
| `latency_p95_ms` | 47.4 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 20 | 140 | 2.95 |
| `latency_p99_ms` | 262.8 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 50 | 750 | 2.85 |
| `latency_worst_ms` | 1635 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 1000 | 4500 | 2.75 |
| `bet_latency_p50_ms`, `POST /bets` | 12.1 ms | 50033455104, attempt 1 | AMD EPYC 7763 | 20 | 35 | 2.90 |
| `bet_latency_p95_ms` | 59.4 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 50 | 175 | 2.94 |
| `bet_latency_p99_ms` | 218.4 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 100 | 650 | 2.98 |
| `bet_latency_worst_ms` | 1016 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 2000 | 3000 | 2.95 |
| `line_latency_p50_ms` | 2 ms | 50019691451, attempt 1 | AMD EPYC 7763 | 3 | 6 | 3.00 |
| `line_latency_p99_ms` | 9 ms | 50019691451, attempt 1 | AMD EPYC 7763 | 9 | 25 | 2.78 |
| `realtime_delta_latency_p50_ms` | 2.54 ms | 50019691451, attempt 1 | AMD EPYC 7763 | 5 | 7.5 | 2.95 |
| `realtime_delta_latency_p99_ms` | 20.8 ms | 50033455104, attempt 1 | AMD EPYC 7763 | 15 | 60 | 2.88 |
| `settlement_latency_p99_ms` | 4157 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 8000 | 12000 | 2.89 |
| `event_latency_p50_ms`, `BetAccepted` | 52.2 ms | 49808210275 | Intel Xeon 6975P-C | 150 | 150 | 2.88 |
| `event_latency_p99_ms` | 103.0 ms | 50033455104, attempt 1 | AMD EPYC 7763 | 500 | 500 | 4.85 |
| `realtime_event_latency_p99_ms` | 105.7 ms | 50019691451, attempt 1 | AMD EPYC 7763 | 300 | 300 | 2.84 |
| `settlement_latency_p50_ms` | 339 ms | 50019691451, attempt 1 | AMD EPYC 7763 | 750 | 750 | 2.21 |
| `player_latency_p99_ms`, `/me` | 91.6 ms | 50019691451, attempt 1 | AMD EPYC 7763 | 200 | 200 | 2.18 |
| `signin_latency_p99_ms` | 366.8 ms | 50030815829, attempt 1 | AMD EPYC 7763 | 1000 | 1000 | 2.73 |

Two of the other budgets came close on CI. The Redis pool of BFF, 8 connections, was
87.5 % in use at worst in two runs on an AMD EPYC 7763 and 100 % in the first attempt of
50033455104, against `pool_in_use_share` 0.9, which failed that run. No request of any
run waited out the pool timeout (`bff_redis_pool_timeouts` 0) and no check of the limit
failed (`bff_rate_limit_failures` 0). A full pool in a sample is not starvation:
starvation is a wait, and the share does not measure it. A share cannot pass 1 either, so
twice the worst of CI is no budget at all, and a higher share for every pool would blind
the pools of wallet-service and settlement-service. So that pool is judged by its wait,
as the background of wallet-service is (card C-0027, as C-0011 did): BFF counts the
requests that waited for a pool turn and got it, `bff_redis_pool_waits_total`, and their
time, `bff_redis_pool_wait_seconds_total`, and `bff_redis_pool_wait_s` holds that time
over the run, the last sample less the first. `pool_in_use_share` skips the pool by name,
as it skips the background of wallet-service, and judges every other pool at 0.9; the
report shows the share of both with no budget.

CI measured the wait in the stand job of run 50071497978 (PR #35), whose five soaks gave
0.0029 s (1 wait) and 0.0036 s (3 waits) on an AMD EPYC 9V45, none on a 9V74, and 1.31 s
(231 waits, `soak-ci-20261217T144627Z`) and 31.17 s (827 waits, 38 ms each on average,
`soak-ci-20261217T143059Z`) on an AMD EPYC 7763. One processor model spread twentyfold:
29.1 of the 31.17 s came within a single 5 s sample, 225 to 230 s into the load. Both
7763 soaks failed on the 1 s the budget then had and on nothing else: no pool timeout, no
failure of the limit, no error. So `soak-ci` first followed PRA-BUDGETS-RULE: twice the
worst, 62.3 s, rounded up to 65 s. The next 7763 soaks waited longer: 36.43 s (792
waits) in run 50088447855, 43.99 s (1,104) in 50159799767, 54.64 s (1,840) in
50224364240, and 80.90 s (2,203) and 94.39 s (2,127, 44 ms each on average) in the two
attempts of 50229029230, both above 65 s. The AMD EPYC 9V74 and 9V45 and the Intel Xeon
Platinum 8573C measured 0 to 7.74 s. No run had a pool timeout or a failure of the limit.
BFF's requests by route matched within 1 to 3 % before and after the soak program was
split, about 16,200 `GET /catalog/events`, 14,900 `GET /catalog/events/{id}`, 16,500
`POST /bets` and 427 `POST /signin` a run, so the spread is the runner's, not the
program's. The budget is now twice the new worst, 188.8 s, rounded up to 190 s. A pool
that starves waits on most of its calls, some 400 a second in the soak, three for every
catalog request (an estimate from the profile's rates, not a measurement); at 10 ms a
wait that is about 1,200 s over five minutes, two orders of magnitude above the 7.74 s of
the fast processors and more than six times 190 s, so the budget still tells a starved
pool from a slow processor. What makes the burst on the 7763 is not yet found (card
C-0031). The laptop's `soak` keeps 1 s, the floor of the background's wait, until a
laptop soak measures BFF's. The goroutine slope of BFF reached 0.67 to 1 per minute in
six runs on three processors, against 1: card C-0017.

Twice on an AMD EPYC 7763, 3,290 and 377 requests failed in one burst about four minutes
into the load: BFF answered 503 to `POST /signin` and `POST /token/refresh`. Most of the
503s lasted 750 ms: the Keycloak call did not fit `BFF_KEYCLOAK_TIMEOUT`, the wait for
one of BFF's two connections to Keycloak included. The rest came within 100 ms: BFF's
limit on token-free routes, `BFF_OPEN_MAX_IN_FLIGHT`, was full. The 500 copies of k6's
tokens were all renewed 240 s after setup signed them in, some 30 renewals a second
against fewer than one before, and each copy whose renewal failed signed in again by
password. The copies now renew apart and every client repeats a 503 (card C-0026). The
report has a Keycloak section that nothing judges: the container's CPU and memory by
`docker stats` every 5 s; the JVM's collector pauses from `/metrics` on Keycloak's
management port, which `KC_METRICS_ENABLED` turns on in the stand and the harness reads
inside the container; BFF's wait for a Keycloak connection,
`bff_keycloak_connection_wait_seconds`, at its p99 and worst over the load; and the
token-free requests BFF refused at once, `bff_open_requests_overloaded_total`. A wait
near 750 ms means the calls queued for BFF's two connections; short waits with slow
calls mean Keycloak itself was slow.

A test holds `soak-ci` to the soak: the same load without the site, every other budget
equal, no budget measured on CI under the soak's, and the growth of Redis not over it. The harness refuses `soak-ci` without
`SITE=off`: the site would compete for CPU with a chain whose budgets were measured
without it, and none of its own budgets would be judged.

### The laptop under the pipeline

Until this stage the PostgreSQL of the stand flushed its WAL to the disk at every commit.
With the pipeline that stopped working on a laptop: soak runs failed on budgets older
than the pipeline, the worst latency of a request and of a ledger operation, because all
three loads stood still at the same moments. What happens was measured in 27 runs, the
variants taking turns, on stands that were changed by hand and thrown away.

**What stands still.** In four of five soak runs of five minutes the three loads stood
still together, for 1.1 to 2.1 s. In the longest of those stalls a commit in PostgreSQL
took 1.9 s, an `fsync` inside the Docker VM 1.9 s, and an append to a file of the laptop,
with no `fsync` at all, 1.3 s. The service appends a line to such a file for every
request, so its requests waited with the file. In the same run a timer of the laptop was
never more than 18 ms late, a query that commits nothing never took more than 41 ms, and
an append to a file on a RAM disk never more than 2 ms. So it is the storage of the
laptop that stands still, not its CPUs, the VM or the way to PostgreSQL.

**What loads the storage.** The pipeline commits a transaction for every event it writes
and for every event it processes. In those runs PostgreSQL committed 293 writing
transactions a second, six times the 48 to 50 of the ledger load alone, and flushed its
WAL 190 to 200 times a second. The laptop meanwhile wrote 67 to 87 MB a second to its
SSD: some 350 to 450 KB for every flush of the WAL, however little the flush carried.
One soak run wrote 21 to 27 GB. The relay has since stopped writing its lease at every
turn, and the soak commits about 260 writing transactions a second.

**What sets a stall off.** The stalls came with the checkpoints of PostgreSQL. In three
of the four runs that stood still a timed checkpoint, which PostgreSQL spreads over
minutes, was under way at every stall of a second or more; the fourth run had a
checkpoint forced by hand right before it and stood still four times in the minutes
after. On a stand that made no timed checkpoint during its runs nothing stood still for
longer than 0.2 s, and one checkpoint forced in the middle of such a run, done in a
tenth of a second, stopped nothing. So not every checkpoint does it, and how a
checkpoint and the flushes of the commits together come to stop the disk of the laptop
is not established.

| Stand | Soak runs | Runs in which the loads stood still | Written to the SSD of the laptop in a run |
| --- | --- | --- | --- |
| A flush at every commit, as the stand was | 5 | 4 | 21 to 27 GB |
| The same, without a timed checkpoint during the runs (`checkpoint_timeout = 30min`) | 3, one of them with a checkpoint forced in its middle | 0 | 21 GB |
| The same, the pipeline at 25 events a second instead of 100 | 1 | 0 | 12 GB |
| The same, a commit not waiting for the flush (`synchronous_commit = off`) | 4 | 0 | 1.8 GB |
| The same, the data of PostgreSQL in the memory of the VM | 1 | 0 | 0.7 GB |
| `fsync = off`, as the stand is now | 14 | 0 | 0.6 to 1.2 GB |

**The cure** is in `compose.yaml`: PostgreSQL runs with `fsync=off` and asks the disk for
no flush at all. The rows above the last were measured before it and are not repeated;
the last row is the two runs of the section above and the twelve before them.

What the stand shows with it, and what it does not. A commit is still answered only
after its WAL record is written (`synchronous_commit` stays on), so a process that is
killed at any moment, a service, a relay, a consumer or PostgreSQL itself, loses nothing
that was confirmed: that is the failure the outbox, the inbox and the ledger are tested
against. The stand does not show what survives a power loss or a crash of the VM, and
nothing in the repository tests that. Nothing was measured on a CI runner: whether its
disk stands still under a flush at every commit is not known. CI starts the same stand,
so it runs with `fsync=off` as well.

## Load on the kind stand

`make kind-load PROFILE=<profile>` loads the kind stand through `web-proxy` with k6, which
runs as a Job in the cluster, and judges the run against its profile in
`load/kind.budgets.json`; `KIND_BUDGETS=<file>` names another file. The program behind
it, `load/kind`, reads Prometheus, Alertmanager, the statistics of PgBouncer and the
database as the account of the stand, and writes `load/reports/kind-<run>-<profile>.json`
and `.md`. The exit code is 0 when the run held every budget, 1 when it did not, and 3
when it is void: other programs of the host took the cores during it (below). The stand
must be up (`make infra-up`), and a run is the laptop's, never CI's: with wallet-service
at four replicas and the Job of k6 the stand outgrows the 4-CPU runner.

| Profile | What it does |
| --- | --- |
| `steady` | One rate of bets for 30 minutes, after 3 minutes of the site warming up, with pages of the site beside them. It judges the memory and goroutines of every process, the restarts, the alerts, the latency and the refusals of the bets, the ledger and the money. |
| `limit` | Bets from 100 a second up by 100 every minute, with one replica of wallet-service; the limit is the last step that held. |
| `scale` | `limit` again at 1, 2 and 4 replicas of wallet-service. |
| `scenario` | One of six failure scenarios, named by `NAME`: 15 minutes of 50 bets a second with pages of the site and WebSocket clients, the fault a minute in. It judges what the client saw, the alerts the fault must and may raise, the restarts and the money; see [Failure scenarios](#failure-scenarios). |

What a run is, and what it is not:

- Every bet is 1 EUR at odds 1.01 on a pre-match market of Brand A, placed by 300
  players (100 in `steady`, 50 in `scenario`). The feed suspends and reopens live
  markets, and 13 to 36 % of the bets on them were refused for it; on pre-match markets
  the refusals stay out of what the run measures.
- A step holds when no bet failed, the p99 of the accepted bets is 200 ms at most and k6
  sent 95 % of the rate at least. A refusal is told by its code: `MARKET_SUSPENDED`, a
  market closed since the catalog was read, is a refusal; any other code, a 5xx and a
  missing answer are failures, and the first one ends `limit` and `scale`. The p99 is
  k6's, on the client side, through web-proxy and BFF: what a player sees.
- Refusals do not decide a step: they come in bursts, since every player holds the same
  list of open selections for a minute and drops one only once refused on it, so a match
  that starts refuses a few hundred bets within seconds. Per step of a minute the share
  ran from 0 to 0.051 across the runs, 0.113 in a step that failures cut to 18 s. The
  run judges them over all its steps against `refused_share`, 0.05, and the report shows
  them by step.
- `steady` stops at its end and gives the bets in flight k6's 30 s of grace; a bet still
  unanswered then hung, and counts as a failure, `bet_cut_off`.
- A container's memory is judged by its RSS against its limit (see the breaches below).
  Its slope is that of its floor, every sample of the working set lowered to the lowest
  of the ten minutes up to it, taken over the last two thirds of the load: Tempo's
  working set saws by 60 MiB either way within minutes with no trend, which gave a raw
  slope of 3.68 MiB a minute in one run of 30 minutes and -1.99 in the next, and 0 on the
  floor in both. A leak lifts the floor as fast as the samples.
- Every series of acceptance runs starts from a clean stand, `make infra-down` then
  `make infra-up` of the tree the series judges, and no other `make infra-up` until it
  ends. Every run leaves its bets, the check of the ledger reads them all, and on a
  database of 2.8 million bets a check took 25.7 of its 30 s at 300 bets a second. And a
  second `make infra-up` restarts feed-simulator, which starts its scenario again from
  its first step: for a few minutes it sends odds for markets whose results it sent
  before its restart, and the line and the bets disagree about them. In a run of
  `limit` that a restart overlapped, 54 % and 33 % of the bets
  of two steps were refused for their market, against 0 to 5 % in the run after.
- A run starts once the host is quiet: its load average under 8 and its programs outside
  the stand under 150 % of one core, three checks 20 s apart. It samples the host every
  15 s, and a run in which those programs held more than 300 % for two samples in a row
  is void: the report says so with the samples. The numbers are flags of `load/kind`
  (`-host-*`). The stand is the virtual machine of OrbStack or Docker, told by its name,
  and the run is `load/kind` and every process it starts; any other program counts, a Go
  build or a k6 of another project too: `make kind-load` builds the program before it
  starts, and k6 runs in the cluster. On Linux the stand's containers are processes of
  the host, which no name tells from other programs, so there the host is not sampled
  and the report says so.
- The dead letters of a run are what the `*.dlq` topics grew by from before its load to
  its end, read from the broker's offsets as the user `stand`: the counter of a consumer
  goes with its pod, and a run that killed one would lose its letters.
- The feed runs at about 100 updates a second, the rate of feed-simulator. The target of
  10 000 updates a second is not driven by these runs.
- PostgreSQL of the stand runs with `fsync=off` (see
  [The laptop under the pipeline](#the-laptop-under-the-pipeline)): a commit never waits
  for the disk, so the numbers leave out the cost of flushing the WAL.
- Pyroscope is always on in kind: every Go service sends profiles of its CPU, memory,
  goroutines, mutexes and blocking, and their cost is in the numbers.
- A report begins with the Host line: the system, the CPUs and the model of the machine.
  The numbers below are of `darwin/arm64, 14 CPUs, Apple M4 Max`; the containers have the
  limits of `infra/stand.yaml`, PostgreSQL 2 CPUs and PgBouncer 0.5.
- `scale` restarts BFF when it changes the replicas of wallet-service: BFF resolves the
  replicas when it connects and would send nothing to one added later. web-proxy is not
  restarted: it drops a connection it kept to a BFF pod that is gone within 30 s, and a
  request sent on one gets 504 at 12 s, just past BFF's own deadline, not at 60 s.
- BFF serves at most 32 requests without a token at once (`BFF_OPEN_MAX_IN_FLIGHT`) and
  sheds the rest with 503, the requests of the site without a token included. 300
  players signing in together would be shed, so a run signs its players in during 30 s
  before the first bet, repeats a 503 as a client does (8 tries, from 250 ms, twice as
  long each time up to 4 s) and reads the catalog with the token.
- A report states the bets the database held before each run. The check of the ledger
  reads the whole ledger, so its cost, and with it the limit, grows with the database:
  runs compare only on alike databases.
- A run counts the alerts that begin to fire once its load has begun. An alert already
  firing then, the last run's, is shown on a line of its own and counts only if it is
  still firing when the load ends: the watch reads the alerts once more after the load,
  so an alert that fired through it is seen past its end.
- The alerts of growth, `MemoryGrowing` and `GoroutinesGrowing`, take the slope of half
  an hour of five-minute minima: one that fires looks back 35 minutes. One whose window
  begins before the load is shown but not counted; the run's own slopes of floors judge
  a growth during the load. In the first `steady` of the acceptance series both fired,
  `GoroutinesGrowing` of a wallet a minute into the load and `MemoryGrowing` of the site
  11 minutes into it: the site had served no page through the runs of `limit` and
  `scale` before, and the wallet had taken a quarter of the bets in the part of `scale`
  with four replicas, then all of them. Over the load alone the site's floor rose 0.34
  MiB a minute, within its budget, and the wallet's goroutines held at 156. Pods younger
  than 40 minutes are not judged by these rules at all, so on a fresh stand a `steady`
  of 30 minutes never sees them.

### The result

The target of MEC-SCALING is 1000 bets a second. The stand does not reach it, and more
replicas of wallet-service do not bring it closer: the limit stays where one PgBouncer at
its CPU limit puts it.

| Database before the run | Limit of one replica, bets/s | What breaks it |
| --- | --- | --- |
| Clean stand, 0 bets (the acceptance series) | 700 | 800: 37 bets answered 5xx; at 700 PgBouncer used 0.50 of its 0.5 CPU, throttled 0.89 of the time |
| 185 thousand bets (the same series, the next run) | 600 | 700: p99 225 ms; at 600 PgBouncer used 0.47 CPU, throttled 1.00 |
| Clean stand, 0 and 159 thousand bets (an earlier series, older code, PostgreSQL at 1 GiB) | 700 and 500 | answers 5xx; PgBouncer at 0.45 CPU, throttled 0.98 and 0.66 |
| Almost empty, 18 to 187 thousand bets (the first two runs of `limit`, older code) | 600 to 700 | PgBouncer at its 0.5 CPU |
| 3.4 million bets (`limit` after the fixes below, two runs) | 200 and 400; the second was 100 by the old rule of refusals | the check of the ledger once a minute, then PgBouncer |

**The bottleneck is PgBouncer's one thread at its CPU limit, fed by the round trips of
every bet.** At the limit, 400 bets a second held and 500 failed with 340 answers 5xx,
on 3.46 million bets. Over the step of 500 PgBouncer used 0.45 of its 0.5 CPU and was
throttled 0.81 of the time; PostgreSQL used 1.49 of its 2; wallet-service 0.48 of its
CPU. The flame graphs of wallet-service in Pyroscope over that step: two thirds of its
CPU under the driver of the database (`pgx`, `pgconn`), and 30 % of all its samples the
system call that writes to and reads from PgBouncer. Its block profile, the time its
goroutines wait, against the step of 400 before it: waiting for a connection of the
requests pool (`puddle`) went from 0.1 % to 11.3 % of it, waiting for the database
(`pgconn`) from 3.8 to 15.2 %, the rest being loops that idle. BFF's CPU is small; its
largest frame is the check of the signatures of tokens. A transaction of the alias
`wallet`, which places the bets, averages 24 statements, each a round trip through
PgBouncer's one thread. wallet-service is not the limit, and its replicas cannot raise
it: PgBouncer gives the alias 10 connections to PostgreSQL whatever their number.

**On a grown database the check of the ledger comes first.** It reads the whole ledger
once a minute, 13 to 26 s at 3 million bets, and a step of a minute contains one: where
it falls in the step decides what the step holds. In the first `limit` on 3.4 million
bets the step of 300 failed with 114 answers 5xx while PgBouncer used 0.26 CPU: a check
ended in it, and wallet waited 19 s a second for its requests pool in those seconds. In
the step of 500 of the second run no check ended at all, one ran out of time. The card
C-0039 holds the next step: a check that reads only what changed since the last one.

The same limit, by replicas of wallet-service, from the two runs of `scale` of the
acceptance series, on 361 to 977 thousand bets, and of the earlier series on older code,
on 252 to 818 thousand:

| Run | 1 replica | 2 replicas | 4 replicas |
| --- | --- | --- | --- |
| `scale`, the first of the acceptance series | 600 | 300 | 600 |
| `scale`, its second | 600 | 500 | 500, on the p99 |
| `scale`, the first of the earlier series | 600 | 200 | 400, on the p99 |
| `scale`, its second | 500 | 500 | 500 |

```mermaid
xychart-beta
    title "Limit by replicas of wallet-service, the acceptance series"
    x-axis "Replicas" [1, 2, 4]
    y-axis "Bets a second"
    line [600, 300, 600]
    line [600, 500, 500]
```

The second run stays within a step of 600: four replicas hold what one holds, as a single
PgBouncer at its CPU limit says they should. The 300 of two replicas in the first run was
one step: at 400 PgBouncer kept the clients of wallet's alias waiting 0.87 s a second, the
requests pool waited 2 s a second, the p99 rose to 721 ms and 57 bets failed; the second
run held 500 with two. In the earlier series the first run held 200 with two replicas, no
defect of the change of replicas either: both pods were ready and took half the bets each
from the first step.
At 300 bets a second a check of the ledger ended at 04:09:55; in its seconds wallet
waited 11 s a second for its requests pool, and k6 saw 57 bets answered 5xx. They were
not BFF's answers: BFF counts every answer on its route, a request it sheds over its 256
in flight as 503 too, and it counted no 5xx on `POST /bets` in that minute, while 60
requests of its routes with a token were shed (`bff_requests_overloaded_total`). The
answers came from in front of BFF, from web-proxy, which has no metrics and whose log
went with the stand; no alert sees an error web-proxy makes. Before the fixes, four
replicas held less than one or two (below).

A `steady` of 30 minutes at 100 bets a second held every budget in both runs of the
acceptance series: run `20261220-232010` on 1.12 million bets, p99 8.0 ms, the slowest
bet 105 ms, no alert counted; and run `20261220-235502` on 1.30 million, p99 8.1 ms, the
slowest 68 ms, no alert at all. Earlier series on older code held it too, run
`20261220-051327` on 1.11 million bets and `20261220-010411` on 3.26 million.

### The bottleneck: the check of the ledger

The limit of one replica fell from 700 bets a second on an almost empty database to 100
to 300 on one of 1.4 to 1.6 million bets, and four replicas held less than one or two.
Both came from the check of the ledger ([Reconciliation](#reconciliation)):

- A check is three queries over the whole ledger. On 9.3 million entries and 3.7 million
  operations, `EXPLAIN ANALYZE` gives 6.4 s, 1.4 s and 0.7 s, each a leader and two
  parallel workers on the 2 CPUs of PostgreSQL. Its cost grows with the ledger: the
  first run of the series started on a ledger of 38 thousand operations.
- The bets slow down while it runs. In the two `steady` runs (one replica, 300 bets a
  second for 30 minutes), 27 of the 28 windows of 5 s with a p99 above 200 ms fell within
  20 s before a check ended, where chance gives about two in five. In the 15 s before
  the end of a check, wallet waited 0.67 to 0.73 s a second for a connection of its
  requests pool, against 0.16 to 0.18 outside, and the p99 of BFF was 83 to 100 ms
  against 30 to 32. Sampled every second in PostgreSQL (after the fix below, four
  replicas, 300 bets a second), the active sessions of wallet were about twice as many
  during a check, 0.64 against 0.33, the added ones on the CPU.
- Every replica ran a check of its own every minute. Idle, with four replicas,
  PostgreSQL used 0.65 CPU against 0.19 with one, and a query of a check was running 0.9
  of the time against 0.11 (`pg_stat_activity` every 5 s). Under load the checks
  overlapped and slowed one another: at 300 bets a second PostgreSQL was throttled 0.54 to
  0.89 of the time with four replicas, while with one it used 0.94 of its 2 CPUs.
- The order of the runs mattered only through the database: every run left its bets,
  from 18 thousand before the first run of the series to 1.8 million before the fix.

Below the check, the first limit is PgBouncer: at 600 to 700 bets a second on the empty
database it used its 0.5 CPU (throttled 0.95 to 1 of the time) and wallet waited 1.5 to
10 s a second for a connection of its requests pool. A transaction of the alias `wallet`,
which places the bets, averaged 24 statements, and one of `wallet_settlement` 17: each a
round trip through the one thread of PgBouncer. More replicas of wallet-service do not
raise that limit: PgBouncer gives the alias `wallet` 10 connections to PostgreSQL
whatever the number of replicas, and wallet-service itself used 0.1 to 0.3 CPU.

**The fix:** the replicas take the check in turn, once a minute in all. Before and
after it, the same profile, `scale` at 4 replicas from 100 to 800 bets a second, two runs
each:

| Run | Bets before it | Limit, bets/s | p99 at 100, 200, 300 bets/s, ms | At 300 bets/s: PostgreSQL CPU, throttled share | Pool waits at 300 bets/s, s/s |
| --- | --- | --- | --- | --- | --- |
| Before, 1 | 1 784 352 | 200 | 36, 49, 414 | 1.64, 0.75 | 4.33 |
| Before, 2 | 1 827 688 | 100 | 129, 572, 1014 | 1.64, 0.83 | 6.48 |
| After, 1 | 1 945 815 | 300 | 20, 28, 47 | 1.11, 0.13 | 0.06 |
| After, 2 | 2 028 048 | 300 | 19, 62, 41 | 0.65, 0 | 0 |

The runs after the fix started on a database 6 to 14 % larger. Both broke at 400 bets a
second on PgBouncer (0.45 to 0.47 CPU, throttled 0.25 to 0.33), the limit below the
check. A check now runs 9 to 14 s of each minute.

The second half of the fix is the check's own weight: it runs in one read-only
transaction with `SET LOCAL max_parallel_workers_per_gather = 0`. With two workers a check
took a leader and two workers, every CPU of PostgreSQL; on one CPU it leaves the other
to the bets. Idle on 12.9 million entries, the three queries take 13.8 s against 10.6.
Under load, with one replica, short `steady` runs, two of each (the start and end of
every check read from `wallet.reconciliation`):

| Bets/s | Run | Bets before it | Check, s: least, median, most | Pool waits in a check, s/s: mean, most | p99 of BFF in a check, ms: mean, most | p99 of the run, ms; bets failed |
| --- | --- | --- | --- | --- | --- | --- |
| 100 | Two workers | 2 568 674 | 10.9, 11.4, 13.6 | 0, 0 | 20, 48 | 23; 0 |
| 100 | No worker | 2 733 885 | 12.9, 13.0, 14.3 | 0, 0 | 11, 69 | 8; 0 |
| 100 | Two workers | 3 602 763 | 16.1, 16.4, 17.0 | 0, 0 | 17, 69 | 25; 0 |
| 100 | No worker | 3 767 800 | 18.4, 18.9, 21.4 | 0.22, 8.25 | 51, 1255 | 11; 0 |
| 300 | Two workers | 2 627 946 | 14.4, 18.0, 24.5 | 7.25, 54.3 | 343, 2467 | 821; 346 |
| 300 | No worker | 2 793 252 | 14.2, 18.2, 25.7 | 1.63, 45.9 | 98, 1989 | 423; 0 |
| 300 | Two workers | 3 662 038 | 20.3, 21.3, 23.0 | 4.64, 54.8 | 227, 2688 | 749; 453 |
| 300 | No worker | 3 826 900 | 20.7, 22.3, 23.0 | 0.02, 0.42 | 30, 87 | 42; 0 |

At 300 bets a second a check on one CPU took the failures away in both pairs and cut the
p99 of the run by half and by eighteen. At 100 it changes little: neither check makes the
bets wait, but for one check of the last run without workers, on the largest database,
which made wallet wait 8 s a second for a few seconds and fired `ConnectionPoolWaiting`
once. Each run without workers had a database 5 to 6 % larger than the run with them.

What is left is the check itself: it still reads the whole ledger, so its cost grows with
the ledger. At 300 bets a second its longest run, 25 to 26 s, is close to
`WALLET_RECONCILE_TIMEOUT`, 30 s, with workers or without. A check that reads only what
changed since the last one is the next step, not taken here.

### Runs

The laptop that runs the stand is shared, and other programs of the host, Rust builds
with clippy, vitest and Spotlight's indexing, took three to nine cores at times. Three
series on the code of the acceptance ran on such a host before it. The first was not
sampled; a check after its last run found load averages of 30, 22 and 20. The second
sampled the load: its runs of `scale` ran at a median of 12 and 24, and its failed
`steady` at a spike to 31. In the third each run logged every 15 s the CPU the host spent
outside the stand, and the scripts of the acceptance runs, kept outside the repository,
discarded and repeated a run during which other programs held more than three cores for
30 to 45 s: four attempts of `scale` were. Its two runs of `limit` held only 100 and 200
bets a second and broke at 200 and 300 at the moments Spotlight jumped to three to six
cores; the rule then needed 45 s and missed them, and they were discarded by hand. The
acceptance series ran overnight on a quiet host and lost no run: other programs took a
median of 1 to 68 % of one core during its runs. `load/kind` applies the rule itself
since (above); the canon does not hold it yet.

Every run in the order it ran (UTC), each series of 2026-12-20 here from a clean stand:
those of 2026-12-19 and the night after on one stand that kept its database; a series on
older code; the three series on the code of the acceptance and a busy host; the
acceptance series. The series between the second and the third block, which found the
stalls of PostgreSQL at 1 GiB and the host's hiccups summed by the old rule of the pools,
are told under the breaches below.

| Start | Profile | Replicas | Bets before it | Limit, bets/s | What broke it, or the verdict |
| --- | --- | --- | --- | --- | --- |
| 18:34 | `limit` | 1 | 18 254 | 700 | 800: 225 bets failed; PgBouncer at its 0.5 CPU |
| 18:42 | `limit` | 1 | 186 634 | 600 | 700: 18 bets failed |
| 18:51 | `steady`, 300 bets/s | 1 | 345 409 | | failed: `ConnectionPoolWaiting` and `MemoryGrowing` of the site; Tempo 4.6 MiB/min; Grafana at 0.92 of its limit |
| 19:25 | `steady`, 300 bets/s | 1 | 879 376 | | failed: `ConnectionPoolWaiting`; Grafana at 0.92 of its limit |
| 19:59 | `scale` | 1, 2, 4 | 1 411 096, 1 462 336, 1 561 415 | 300, 500, 200 | bets failed at 400 and 600; p99 321 ms at 300 |
| 20:15 | `scale` | 1, 2, 4 | 1 603 171, 1 680 756, 1 757 011 | 100, 400, 200 | p99 613 ms at 200; bets failed at 500 and 300 |
| 20:40 | `scale` at 4, before the fix | 4 | 1 784 352 | 200 | p99 414 ms at 300 |
| 20:45 | `scale` at 4, before the fix | 4 | 1 827 688 | 100 | p99 572 ms at 200 |
| 21:12 | `scale` at 4, after the fix | 4 | 1 945 815 | 300 | p99 550 ms at 400 |
| 21:19 | `scale` at 4, after the fix | 4 | 2 028 048 | 300 | p99 423 ms at 400 |
| 21:25 | `limit` | 1 | 2 090 362 | 100 | 200: 6 % of the bets refused for their market, against 1 to 2 % in the other steps; 300 held at p99 195 ms |
| 21:30 | `limit` | 1 | 2 145 284 | 200 | 300: p99 301 ms |
| 21:45 | `scale` | 1, 2, 4 | 2 231 336, 2 313 434, 2 365 128 | 200, 300, 200 | p99 733 ms at 300; bets failed at 400 and 300 |
| 22:00 | `steady`, 100 bets/s | 1 | 2 391 539 | | failed: alerts, among them `ConnectionPoolWaiting` once; Keycloak at 0.925 of its limit; Grafana at 0.92 of its limit |
| 22:43 | `steady`, 100 bets/s, 10 minutes, two workers | 1 | 2 568 674 | | p99 23 ms; no alert; Grafana at 0.92 |
| 22:56 | `steady`, 300 bets/s, 6 minutes, two workers | 1 | 2 627 946 | | p99 821 ms, 346 bets failed; `ConnectionPoolWaiting` |
| 23:08 | `steady`, 100 bets/s, 10 minutes, no worker | 1 | 2 733 885 | | p99 8 ms; Keycloak at 0.97 of its limit |
| 23:20 | `steady`, 300 bets/s, 6 minutes, no worker | 1 | 2 793 252 | | p99 423 ms, no bet failed; `ConnectionPoolWaiting` |
| 23:35 | `steady`, 100 bets/s, 10 minutes, Keycloak just restarted | 1 | 2 899 829 | | not judged: BFF refused the tokens of the new Keycloak's keys until its keys were renewed, every 5 minutes |
| 23:41 | `steady`, 100 bets/s, 10 minutes, Keycloak's default JVM | 1 | 2 899 829 | | p99 9 ms; failed on the slope of Tempo's memory, 9.5 MiB/min over 10 minutes |
| 00:01 | `steady`, 100 bets/s, 10 minutes, Keycloak's JVM sized, not warm | 1 | 2 959 194 | | p99 9 ms; failed on the slope of Prometheus's memory, 2.1 MiB/min over 10 minutes |
| 00:13 | `steady`, 100 bets/s, 10 minutes, Keycloak's JVM sized | 1 | 3 018 465 | | passed every budget; p99 14 ms |
| 00:30 | `steady`, 100 bets/s | 1 | 3 077 781 | | failed on the slope of Tempo's memory, 3.77 MiB/min raw; 0 on the floor |
| 01:04 | `steady`, 100 bets/s | 1 | 3 256 179 | | passed every budget, no alert; p99 10 ms |
| 01:38 | `limit` | 1 | 3 434 422 | 200 | 300: 114 bets failed, a check of the ledger in the step |
| 01:41 | `limit` | 1 | 3 460 547 | 100, 400 by the rule now | 200: refused share 0.051 over 0.05, which no longer breaks a step; 500: 340 bets failed |
| 02:08 | `steady`, 100 bets/s, 10 minutes, Keycloak's default JVM | 1 | 3 543 328 | | passed every budget |
| 02:33 | `steady`, 100 bets/s, 10 minutes, check on two workers | 1 | 3 602 763 | | passed every budget; p99 25 ms |
| 02:45 | `steady`, 300 bets/s, 6 minutes, check on two workers | 1 | 3 662 038 | | p99 749 ms, 453 bets failed; `ConnectionPoolWaiting` |
| 03:10 | `steady`, 100 bets/s, 10 minutes, check on one CPU | 1 | 3 767 800 | | p99 11 ms; `ConnectionPoolWaiting` once; BFF's goroutines 1.5 a minute over 10 minutes |
| 03:22 | `steady`, 300 bets/s, 6 minutes, check on one CPU | 1 | 3 826 900 | | p99 42 ms, no bet failed; `ConnectionPoolWaiting`; BFF's goroutines 2.1 a minute |
| | _A series from a clean stand, on older code, PostgreSQL at 1 GiB_ | | | | |
| 03:43 | `limit` | 1 | 0 | 700 | 800: 86 bets failed; 131 dead letters and 8 % refused from the restart of feed-simulator that overlapped it |
| 03:51 | `limit` | 1 | 159 199 | 500 | 600: 351 bets failed |
| 03:58 | `scale` | 1, 2, 4 | 251 671, 410 739, 438 934 | 600, 200, 400 | 700, 300 bets failed (5xx from web-proxy during a check of the ledger), 500 on the p99 |
| 04:18 | `scale` | 1, 2, 4 | 592 919, 704 359, 818 426 | 500, 500, 500 | 600 at each count |
| 04:39 | `steady`, 100 bets/s | 1 | 932 912 | | failed on two alerts of growth whose windows began before the load; p99 8 ms |
| 05:13 | `steady`, 100 bets/s | 1 | 1 110 519 | | passed every budget, no alert; p99 8 ms |
| | _The code of the acceptance but for a fix of how `load/kind` judges alerts; a busy host, not sampled_ | | | | |
| 13:31 | `limit` | 1 | 0 | 200 | 300: 366 bets failed |
| 13:36 | `limit` | 1 | 25 467 | 100 | 200: p99 1109 ms |
| 13:42 | `scale` | 1, 2, 4 | 101 439, 111 722, 131 269 | 100, 200, 300 | bets failed at 200, 300 and 400 |
| 13:53 | `scale` | 1, 2, 4 | 175 646, 176 821, 178 057 | none, none, 100 | bets failed at 100, 100 and 200 |
| 14:00 | `steady`, 100 bets/s | 1 | 187 704 | | failed: `ConnectionPoolWaiting` twice in the load; p99 118 ms |
| 14:34 | `steady`, 100 bets/s | 1 | 365 149 | | failed: `ConnectionPoolWaiting` 4 times in the load; p99 141 ms |
| | _The code of the acceptance before its rebase on main; a busy host, sampled_ | | | | |
| 15:36 | `limit` | 1 | 0 | 700 | 800: 69 bets failed |
| 15:46 | `limit` | 1 | 170 930 | 400 | 500: 134 bets failed |
| 15:54 | `scale` | 1, 2, 4 | 243 153, 282 443, 305 836 | 300, 200, 400 | bets failed at 400, 300 and 500; host load at a median of 12 |
| 16:09 | `scale` | 1, 2, 4 | 370 602, 381 352, 388 382 | 100, 100, 100 | bets failed at 200 each; host load at a median of 24 |
| 16:28 | `steady`, 100 bets/s | 1 | 402 511 | | failed: `ConnectionPoolWaiting` from 16:34, as the host's load reached 31; p99 67 ms |
| 17:03 | `steady`, 100 bets/s | 1 | 580 408 | | passed every budget, no alert; p99 11 ms |
| | _The code of the acceptance; a busy host, runs discarded by its CPU_ | | | | |
| 17:47 | `limit` | 1 | 0 | 100 | 200: 159 bets failed; discarded by hand, Spotlight at three to six cores |
| 17:56 | `limit` | 1 | 14 703 | 200 | 300: 282 bets failed; discarded by hand, likewise |
| 18:05 | `scale`, four attempts to 19:34 | | 35 840 to 541 009 | | discarded by the script: other programs above three cores |
| 20:09 | `scale` | 1, 2, 4 | 576 773, 745 276, 861 455 | 700, 500, 400 | bets failed at 800 and 600; 500 on the p99 |
| 20:32 | `steady`, 100 bets/s | 1 | 953 515 | | passed every budget, no alert counted; p99 8 ms |
| 21:07 | `steady`, 100 bets/s | 1 | 1 131 274 | | passed every budget, no alert; p99 10 ms |
| | _The acceptance series, from a clean stand, on a quiet host_ | | | | |
| 22:14 | `limit` | 1 | 0 | 700 | 800: 37 bets failed |
| 22:24 | `limit` | 1 | 184 821 | 600 | 700: p99 225 ms |
| 22:34 | `scale` | 1, 2, 4 | 360 787, 502 248, 552 265 | 600, 300, 600 | 700, 400 and 700: bets failed |
| 22:56 | `scale` | 1, 2, 4 | 706 253, 860 253, 976 824 | 600, 500, 500 | 700 and 600: bets failed; 600 at 4 on the p99 |
| 23:20 | `steady`, 100 bets/s | 1 | 1 124 218 | | passed every budget, no alert counted; p99 8 ms, the slowest bet 105 ms |
| 23:55 | `steady`, 100 bets/s | 1 | 1 301 427 | | passed every budget, no alert; p99 8 ms, the slowest bet 68 ms |

On the code of the acceptance `steady` passed 5 of 8 runs. All three failures were
`ConnectionPoolWaiting`, under its rule of the mean wait, on a loaded host where the bets
did wait: a p99 of 67 to 141 ms, against 8 to 11 ms in the runs that passed. The same
code passed the two soaks of the compose stand and its end-to-end run.

The last `scale` of 2026-12-19, after the fix:

```mermaid
xychart-beta
    title "Limit by replicas of wallet-service"
    x-axis "Replicas" [1, 2, 4]
    y-axis "Bets a second"
    line [200, 300, 200]
```

The line is flat, as it should be on this stand: wallet-service is not what limits the
bets, so its replicas cannot raise the limit. Before the fix the two runs of `scale` drew
300, 500, 200 and 100, 400, 200: four replicas fell below two, with four checks a
minute. On a database of two million bets one check a minute still decides the limit,
at 200 to 300 bets a second whatever the replicas; the limit of the empty database, 600
to 700, is PgBouncer's. `steady` runs at half the limit of one replica, 100 bets a
second.

### What the steady runs breached

- **`ConnectionPoolWaiting`** fired when wallet's callers waited more than 1 s in all over
  5 minutes for a connection. In both runs at 300 bets a second it fired from the limit
  run before them and never cleared: every check of the ledger made the requests pool
  wait, tens of seconds every 5 minutes. With one replica the fix changes nothing, since
  there was only one check a minute already. At 100 bets a second it fired once in 30
  minutes, on 1.37 s of waits in one window of 5 minutes, while the p99 of the bets held.
  In three of the four runs of 10 minutes at 100 bets a second, with the check on two
  workers or on one CPU, wallet never waited for a connection, and the alert did not
  fire; in the fourth, on 3.77 million bets, one check of 21 s made it wait up to 8 s a
  second and the alert fired once. The two 30-minute runs before them, on 3.1 and 3.3
  million bets, fired none. So at 100 bets a second the alert follows the size of the
  ledger: one check a minute crosses its second once a check takes about 20 s. At 300
  bets a second, one replica's limit and more, it fires with or without workers, and
  rightly. Its threshold stayed then; a check that reads only what changed would end it.
  Under the old limit of 1 GiB for PostgreSQL the check re-read its set from the disk
  every minute, and the steady runs saw rare slowdowns of the database of up to a second.
  With 2 GiB those stopped, the slowest bets of two steady runs at 172 and 125 ms, and the
  first still failed on two short hiccups of the host, about 40 s of slower CPU and a
  spike of disk writes, which the total threshold summed to 1.5 s in one window. That was
  0.05 ms an acquire against 0.39 to 2.5 ms for the real stalls, so the rule now judges
  the mean wait of an acquire: above 0.25 ms over 5 minutes, with 1 s or more in all.
  It tells short hiccups like those two from stalls of a second of the database, but a
  host loaded for minutes still fires it, and rightly, since the callers then wait: the
  three `steady` runs it failed on the code of the acceptance had a p99 of 67 to 141 ms.
- **Grafana** stood at 0.92 of its working-set limit. Its resident memory is about 230
  MiB, 0.59 of its 384 MiB; the rest of the working set is the cache of the files it
  reads, which the kernel counts as active by turns. With 448 MiB for a test the cache
  grew from 157 to 219 MiB, the resident memory stayed at 227 and the share stayed at
  0.92: a larger limit is filled, so the limit stays. The stand no longer installs the
  Grafana apps at the start nor runs Grafana's own alerting, which the stand has in
  Prometheus and Alertmanager: 16 plugins instead of 22, and a tenth less heap, but the
  share is the cache's. So the budget `working_set_share` now judges each container's
  RSS (`container_memory_rss`) against its limit, and the alert
  `ContainerNearMemoryLimit` reads the RSS too: the kernel gives the cache back before it
  kills a container for memory. The report shows the working set beside the RSS. RSS
  leaves out shared memory, which is not given back: PostgreSQL's shared buffers, 128 MB
  of its 2 GiB, fixed by its configuration.
- **Tempo** grew 4.6 MiB a minute in the first run at 300 bets a second. It was a saw,
  not a leak: its live store keeps flushed blocks for 20 minutes by default, and its
  memory went from 150 to 470 MiB and back with a tooth of 20 minutes or more, of which
  a run of 30 minutes saw a rising half. With `complete_block_timeout: 5m` in
  `deploy/compose/tempo.yaml` it stayed between 140 and 300 MiB through the run at 100
  bets a second and fell every 5 minutes. It still saws by 60 MiB either way with no
  trend, and the raw slope of two later runs of 30 minutes was 3.68 MiB a minute, over the
  budget, and -1.99; on the floor of ten minutes, which the slope is now taken of, 0 in
  both.

**Keycloak** is not Grafana's case. It reached 0.93 to 0.97 of its 1 GiB, against 0.72
in the first `scale` of the series, and that is its resident memory: the cache of files
is 15 to 60 MiB of it. Its resident memory went from 616 MiB at the start of the stand
to 935 five hours later. The heap it keeps after a collection stayed at 120 to 128 MB
through the last runs, of at most 718 MiB, so the heap holds nothing that grows; the rest
is the heap the JVM has committed, 500 MB, its metaspace, 170 MB, its code and its
threads. Its user sessions do grow: 14 837, then 16 511 an hour later, because the
realm keeps a session idle for 7 days (`KEYCLOAK_PLAYER_REFRESH_IDLE`) and every run signs
its players in anew. Keycloak keeps them in its database and a bounded cache of them in
memory, which has evicted 7 234 so far, so they do not grow its heap. What does not fit
is the JVM: by default Keycloak gives the heap alone 70 % of its container, 718 MiB, and
metaspace up to 256 MiB, code up to 240 and thread stacks of 2 MiB come beside it, more
than 1 GiB, which the resident memory climbed towards as the heap was committed.

Both stands now size the JVM themselves, in `deploy/compose/compose.yaml` and in the
data layer of kind: `JAVA_OPTS_KC_HEAP` gives the heap, 384 MiB initial and most, and
`JAVA_OPTS_APPEND` the caps beside it, metaspace 208 MiB, code 112 MiB and direct memory
64 MiB, which would otherwise be as large as the heap. Keycloak's `kc.sh` puts the first
in place of its own heap and adds the second after its defaults, so these caps win over
its 256 MiB of metaspace. A `JAVA_OPTS` set takes the place of its defaults and of the
first, while the second is added after it all the same. `jcmd 1 VM.flags` in the pod
shows 384, 384, 208, 112 and 64 MiB.

What the JVM commits, from its Native Memory Tracking, after a run at 100 bets a second:

| JVM | Committed in all | Heap | Metaspace and classes | Code | GC | Symbols | Shared classes | Threads | Direct |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Default | 586 MiB | 204 of 718 MiB | 166 | 90 | 41 | 51 | 13 | 4.5 | 0.9 |
| Sized | 748 MiB | 384, the whole | 168 | 66 | 44 | 51 | 13 | 4.8 | 2.8 |

Each total holds 10 MiB of the tracking itself. The default heap may still grow by 514
MiB, past the limit. The sized one cannot grow: its caps bound heap, metaspace, code and
direct memory at 768 MiB, and with GC, symbols and shared classes as measured and the
stacks as used, the JVM stays under about 890 MiB, 87 % of 1 GiB. Four runs of 10
minutes at 100 bets a second, each 7 minutes after Keycloak started:

| JVM | Bets in the database | Resident memory over the run, MiB | Committed heap, MiB | GC in the run | Sign-in: requests, p50, p99 | Renewal p50, p99 |
| --- | --- | --- | --- | --- | --- | --- |
| Default | 2 899 829 | 547 to 584 | 194 | 0.094 s in 8 | 466, 127 ms, 982 ms | 7.6 ms, 23.5 ms |
| Default | 3 543 328 | 537 to 606 | 204 | 0.143 s in 10 | 475, 189 ms, 986 ms | 7.7 ms, 24.5 ms |
| Sized | 3 018 465 | 694 to 705 | 384 | 0.135 s in 4 | 455, 128 ms, 981 ms | 7.2 ms, 24.2 ms |
| Sized, with the cap of direct memory | 3 602 763 | 649 to 701 | 384 | 0.110 s in 6 | 450, 174 ms, 984 ms | 7.8 ms, 24.1 ms |

The sized JVM starts higher, its heap committed whole, and stops there; the default one
starts lower and climbs. In the two `steady` runs of 30 minutes of the series before,
the sized JVM held its resident memory at 707 MiB, flat. Sign-in is as fast in both:
its p50 moves between 127 and 189 ms with the burst of sign-ins, in either JVM. The
first run after a restart of the sized JVM, not yet warm, signed in at a p50 of 214 ms.

The first run at 100 bets a second counted alerts of the run before it: the alerts of
the three replicas the last `scale` removed, and its `SlowBetPlacement`, cleared at
22:04, the minute the load began. A run now counts only the alerts that begin to fire
in its load, and one already firing only if it still fires at the end.

## Failure scenarios

`make kind-load PROFILE=scenario NAME=<name>` breaks the kind stand under load in one of
six ways and judges what a client saw, which alert came and what became of the money.
`NAME` is `consumer`, `relay`, `kafka`, `wallet`, `realtime` or `bff`, one scenario a
run. The stand must be up and the host quiet, as for every run of `load/kind` (see
[Load on the kind stand](#load-on-the-kind-stand)), and the report is
`load/reports/kind-<run>-scenario.md` and `.json`.

A run lasts 15 minutes. All through it k6 places 50 bets a second through web-proxy for
50 players of one brand, asks for 20 pages of the site a second and keeps 10 WebSocket
clients of realtime-service, each of which takes a new ticket and connects again whenever
its connection closes or is refused. A minute into the bets the run checks the stand:
its pods ready, no critical alert firing, and the outboxes of wallet-service,
settlement-service and player-service empty, which under load means that the oldest event
waiting in each is at most 5 s old. A stand that is not ready gets no fault, and the run
fails. Then the run makes the fault and holds it, undoes it, which the report calls the
return, and waits up to 5 minutes for the pods to be ready and the outboxes empty again.
A run cut short by Ctrl+C, an error or the end of the background returns the stand
first. What ended the run does not cut the undo short, and the run tries the undo three
times in all, 5 s apart, each try within 15 minutes; a Terraform the limit interrupts
gets 5 more to write its state, so a try that applies it may take 20. After the first
Ctrl+C the program logs that it is returning the stand and what a second one would
leave; a second Ctrl+C ends it at once. Under `make kind-load | tee` the first Ctrl+C
ends `tee` too, and the program's output with it, but the program goes on returning the
stand: it writes the line of the interrupt, and then whether the stand is returned,
straight to the terminal, and its other lines are lost. With no controlling terminal,
as in CI, those two lines go to the output alone.

The background bets as a client of BFF does: a bet that got no answer, 502, 503, 504 or
409 `IN_PROGRESS` is sent again with the same `Idempotency-Key`, five tries at most, the
first pause 250 ms and each next twice as long, up to 4 s. A logical bet is one key with
all its tries, and its answer is that of its last try. The report counts the answers of
the logical bets and of the tries, the pages and the events of the WebSocket clients in
three phases: before the fault, during it and after the return; a logical bet counts in
the phase its first try began in. The ten closes with 1001 after the return in every run
are the clients' own, at the end of the load.

A scenario fails when:

- it provoked nothing: `consumer` and `bff` kill a pod up to five times until a kill
  catches what they test, and a run in which none did proved nothing;
- a required alert did not fire, fired late or at another severity than its own: from
  the start of the fault to its `startsAt` in Alertmanager, `OutboxNotPublishing` has
  180 s, critical, and `ServiceDown` 90 s, critical for wallet-service and a warning for
  realtime-service;
- any other critical alert fired from the start of the fault to the end of the run,
  those the scenario allows aside; a warning is only shown. Alerts that could not be
  read fail the run as well: neither a required alert nor the absence of a critical one
  is then confirmed;
- a container restarted, or a pod was made anew outside the workloads the scenario
  breaks itself;
- a bet whose every try got 503 is in the database, or no check of the ledger passed
  after the return;
- the log of k6 holds fewer logical bets, or more, than k6 counted as sent: the run reads
  the log through `kubectl logs`, which serves only the file the kubelet writes now, and
  a log rotated would judge the client on a part of the run. The report gives the size
  of the log read, and the node of the kind stand rotates a log at 50 MiB, not at the
  kubelet's default of 10;
- the stand could not be returned: the report then says what is left, and
  `make infra-down` and `make infra-up` make the stand anew;
- a budget of the profile in `load/kind.budgets.json` broke, each of them of the money
  and the events: a logical bet with more than one bet (`idempotency_violations`), an
  accepted one with none (`bets_lost`), a bet without exactly one hold, an operation of
  the ledger whose postings do not sum to zero, a violation of the ledger's invariants, a
  dead letter, an accepted bet settlement-service has not projected 2 minutes after the
  load (`bets_not_projected`), outboxes not empty 60 s after the return
  (`outbox_drain_s`), or a check of the ledger older than 180 s. That age is not judged
  from the start of the fault to 90 s after the return, a reconcile interval and the
  time a check may take: a fault that stops wallet-service stops its checks.

`load/kind` exits 0 when the scenario passed, 1 when it failed and 3 when the run is
void: other programs of the host held more than 300 % of one core for two samples in a
row, 15 s apart, so the run measured them and not the stand. A run that could not return
the stand exits 1, void or not: a chain that runs a void run again would start it on a
broken stand. `make` names the code, `Error 1` or `Error 3`, and exits 2 itself.

Each scenario below ran twice in the acceptance series ([The series](#the-series)), and
its table puts the two runs side by side; three numbers in a cell are the three phases.
The money held in all twelve runs, and every page of the site asked in any phase got
200. Some rows of the tables read:

- duplicates, accepted with none, placed on 503 alone: logical bets with more than one
  bet in the database, accepted logical bets with none, and bets in the database whose
  every try got 503;
- the ledger and the events: bets without exactly one hold, operations that do not sum
  to zero, violations of the invariants, dead letters, and accepted bets
  settlement-service has not projected;
- host: the median load average of the laptop over the run, and the median CPU of its
  programs outside the stand, in % of one core.

### `consumer`: a consumer killed between its work and its commit

wallet-service is scaled to two replicas. The run reads `wallet.ledger_tx` every 250 ms,
and once a read finds 10 operations of settlement or more, a wave of the results of a
minute that wallet-service settles in seconds, it kills the pod that settles most with
`--force`: no signal and no grace. wallet-service commits its offsets every second, so a
kill in a wave cuts a batch between its processing and its commit, and the batch comes
again to the other pod or to the new one. The run waits a minute for the inbox of
`wallet-settlement` to drop a copy (`inbox_duplicates_total`), kills up to five times,
then scales wallet-service back to one replica. BFF restarts with every change of
wallet-service's replicas, as in `scale`, so its pod is made anew too, which the scenario
allows.

| | Run 1 | Run 2 |
| --- | --- | --- |
| Run | `20261221-095408` | `20261221-101140` |
| Fault | 4 kills, 3 min 26 s | 2 kills, 1 min 21 s |
| Logical bets accepted | 2 856, 10 104, 31 219 | 2 995, 4 009, 37 526 |
| Logical bets refused `MARKET_SUSPENDED` | 188, 197, 435 | 65, 17, 382 |
| Logical bets answered 429 | none | 0, 4, 0 |
| Tries answered 502 | 0, 24, 11 | 0, 12, 17 |
| Tries answered 504 | none | 0, 49, 0 |
| Logical bets begun once the fault began, answered by a retry | 29 | 64 |
| Alerts | none required, none fired | none required, none fired |
| Pods ready, outboxes empty after the return | 7 s, 7 s | 7 s, 7 s |
| Duplicates, accepted with none, placed on 503 alone | 0, 0, 0 | 0, 0, 0 |
| The ledger and the events | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 |
| A check of the ledger after the return | passed | passed |
| Host: load, others | 2.20, 41 % | 2.56, 45 % |

The inbox dropped a copy after the fourth kill in run 1 and after the second in run 2.
A run can also end with none: a kill provokes a copy only when it catches a batch
processed and not yet committed, and only a pod that lives on counts the copy. Of the
four runs of `consumer` that ran their whole fault, the two above and two later ones
([The series](#the-series)), three provoked a copy, after 4, 2 and 3 kills, and one did
not in its 5 kills and failed, as a run that proved nothing must.
Bets went on through the kills: every logical bet was accepted or refused for its market,
but for the four of run 2 that BFF refused with 429, its limit of requests a second,
which the client does not repeat. The tries answered 502 or 504 were sent again, and 29
and 64 logical bets got their answer by a retry. No alert is required, and the run
confirms the absence of a critical one by reading the alerts: none fired in either run.

### `relay`: the relay of the outbox stopped

The run gives wallet-service's row of `outbox_relay_lease` to a holder of its own for an
hour, with `psql` in the pod of PostgreSQL as the role `wallet`, the way `make migrate`
writes the brands; after 4 minutes it ends that lease, and a relay of wallet-service
takes it again. Meanwhile the relay publishes nothing: bets are accepted as before, their
events wait in the outbox, and the personal events of realtime-service and the
settlement of those bets wait with them.

| | Run 1 | Run 2 |
| --- | --- | --- |
| Run | `20261221-080650` | `20261221-111140` |
| Fault | 4 min | 4 min |
| Logical bets accepted | 3 034, 11 841, 29 517 | 3 089, 12 011, 29 406 |
| Logical bets refused `MARKET_SUSPENDED` | 52, 170, 386 | 0, 0, 494 |
| Tries sent again | none | none |
| `OutboxNotPublishing` of wallet-service, required within 180 s | critical at 158 s | critical at 155 s |
| Outboxes empty after the return | 1 s | 1 s |
| Duplicates, accepted with none, placed on 503 alone | 0, 0, 0 | 0, 0, 0 |
| The ledger and the events | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 |
| A check of the ledger after the return | passed | passed |
| Host: load, others | 2.58, 44 % | 2.63, 37 % |

The client saw nothing: every try was answered, and no bet was sent twice. The alert
needs an event waiting over 30 s for two minutes, then a scrape and an evaluation, and
it came 22 and 25 s within its deadline. A second after the return the outboxes were
empty, and every accepted bet reached settlement-service's projection.

### `kafka`: the broker gone

The run scales the Strimzi operator to 0, which would make the broker anew, and deletes
the broker's pod. After 4 minutes it scales the operator back to 1, which makes the pod
again on the broker's volume, and waits for the broker. A bet is accepted in one
transaction of the database, so bets go on; the line stops moving, since the feed comes
through Kafka, and every event waits in its outbox.

| | Run 1 | Run 2 |
| --- | --- | --- |
| Run | `20261221-102915` | `20261221-112923` |
| Fault | 4 min | 4 min |
| Logical bets accepted | 2 959, 11 998, 29 530 | 3 076, 12 005, 29 693 |
| Logical bets refused `MARKET_SUSPENDED` | 94, 7, 411 | 0, 0, 224 |
| Logical bets refused `LINE_STALE` | 0, 0, 1 | 0, 0, 1 |
| Tries sent again | none | none |
| WebSocket connections closed with 1013 after the return | 1 | 3 |
| `OutboxNotPublishing` of wallet-service, required within 180 s | critical at 155 s | critical at 156 s |
| Broker ready, outboxes empty after the return | 31 s, 31 s | 31 s, 31 s |
| Duplicates, accepted with none, placed on 503 alone | 0, 0, 0 | 0, 0, 0 |
| The ledger and the events | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 |
| A check of the ledger after the return | passed | passed |
| Host: load, others | 2.51, 36 % | 2.56, 35 % |

Bets were accepted through the fault without a retry. After the return one logical bet
in each run was refused `LINE_STALE`, wallet-service's copy of the line more than 5 s
behind `line.odds` (`WALLET_LINE_STALE_AFTER`) as it caught up, and 1 and 3 WebSocket
connections were closed with 1013, the code of a client whose queue of 256 messages
filled. The scenario allows `ConsumerLagGrowing`, `LineProjectionLagging` and
`OutboxNotPublishing` of the other services, and none of them fired; `ServiceDown` is
not allowed, and it did not fire either. No bet was lost, and every accepted one reached
settlement-service's projection after the return.

The outboxes were empty 31 s after the return in both runs, in the second the broker was
ready again: the operator came back at the return, and the broker's pod took 31 s to be
ready. That is half of the 60 s the budget gives the outboxes, spent before they can
send anything.

### `wallet`: wallet-service down

wallet-service is scaled to 0 for 2 minutes, then back to 1.

| | Run 1 | Run 2 |
| --- | --- | --- |
| Run | `20261221-084358` | `20261221-090132` |
| Fault | 2 min | 2 min |
| Logical bets accepted | 2 907, 19, 32 887 | 2 934, 4, 33 092 |
| Logical bets refused `MARKET_SUSPENDED` | 107, 0, 488 | 86, 0, 298 |
| Logical bets answered 503 | 0, 5 850, 2 602 | 0, 5 863, 2 582 |
| Tries answered 503 | 0, 28 923, 13 950 | 0, 28 992, 13 846 |
| Logical bets begun once the fault began, answered by a retry | 188 | 188 |
| Last 503 after the pods were ready | 55.1 s | 54.3 s |
| `ServiceDown` of wallet-service, required within 90 s | critical at 71 s | critical at 67 s |
| `BetErrorBudgetBurn`, allowed | critical from 08:46:32 UTC | critical from 09:03:52 UTC |
| Pods ready, outboxes empty after the return | 1 s, 1 s | 1 s, 1 s |
| Duplicates, accepted with none, placed on 503 alone | 0, 0, 0 | 0, 0, 0 |
| The ledger and the events | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 |
| A check of the ledger after the return | passed | passed |
| Host: load, others | 3.66, 126 % | 2.81, 39 % |

During the fault BFF answered 503, and 5 850 and 5 863 logical bets ended on it after
their five tries; none of them is in the database. `ServiceDown` of wallet-service came
19 and 23 s within its 90 s, and `BetErrorBudgetBurn`, which the scenario allows, began
18 and 4 s into the fault. The ledger's checks stopped with wallet-service, and one
passed after the return in both runs.

The tail of 503 after the return is the weak spot of this scenario. The new pod was
ready a second after the return, and BFF went on answering 503 for 55.1 and 54.3 s more:
2 602 and 2 582 logical bets begun after the return ended on 503, and in a later run,
`20261221-132027`, 55.9 s and 2 641 ([The series](#the-series)). While wallet-service
had no pod, the gRPC client of BFF resolved its name to no address, and it resolves the
name again with a backoff that grows between attempts, so it finds the new pod only at
its next attempt. A development run the same night, `20261221-031052`, had a tail of
17.3 s; the code of then measured it from the return, which its report puts in the same
second as the readiness of the pods. Shortening the tail is a follow-up, not made here.
It costs answers and not money: a bet answered only 503 is never placed.

### `realtime`: realtime-service down

realtime-service is scaled to 0 for 2 minutes, then back to 1. Bets do not go through it.

| | Run 1 | Run 2 |
| --- | --- | --- |
| Run | `20261221-073112` | `20261221-074856` |
| Fault | 2 min | 2 min |
| Logical bets accepted | 3 108, 6 008, 35 435 | 3 073, 5 980, 35 423 |
| Logical bets refused `MARKET_SUSPENDED` | 2, 0, 446 | 3, 28, 493 |
| Tries sent again | none | none |
| WebSocket connections closed with 1001 during the fault | 10 | 10 |
| WebSocket handshakes refused 504 | 0, 130, 0 | 0, 130, 10 |
| WebSocket connections opened | 10, 0, 30 | 10, 0, 30 |
| `ServiceDown` of realtime-service, required within 90 s | warning at 70 s | warning at 71 s |
| Pods ready, outboxes empty after the return | 1 s, 1 s | 6 s, 6 s |
| Duplicates, accepted with none, placed on 503 alone | 0, 0, 0 | 0, 0, 0 |
| The ledger and the events | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 |
| A check of the ledger after the return | passed | passed |
| Host: load, others | 2.74, 50 % | 3.01, 101 % |

The instance closed its ten connections with 1001 as it stopped. With no pod behind its
Service, web-proxy has nothing to connect to, and every reconnect got 504 when the
proxy's connect of 2 s timed out, the client pausing up to 8 s between attempts. In run
2 the pod was ready 6 s after the return, and ten more reconnects got 504 after the
return; then every client connected again. Bets were accepted as before. `ServiceDown`
of realtime-service is a warning, and it came 20 and 19 s within its 90 s.

### `bff`: BFF killed in the middle of a bet

The run deletes BFF's pod with `--force` in the flow of bets and reads the log of the
background for a bet the kill caught: one whose first try was sent before the new pod was
ready and got no answer before the kill. Once such a bet gets its answer by a retry, the
fault ends; the run kills up to five times, since at 50 bets a second few bets are in
flight at the instant of a kill.

| | Run 1 | Run 2 |
| --- | --- | --- |
| Run | `20261221-091905` | `20261221-093637` |
| Fault | 1 kill, 7 s | 1 kill, 7 s |
| Logical bets accepted | 3 020, 308, 40 944 | 3 052, 311, 41 098 |
| Logical bets refused `MARKET_SUSPENDED` | 23, 0, 673 | 1, 1, 509 |
| Tries answered 504 | 0, 50, 0 | 0, 47, 0 |
| Logical bets begun once the fault began, answered by a retry | 50 | 47 |
| Pages of the site during the fault | 136, all 200 | 136, all 200 |
| Alerts | none required, none fired | none required, none fired |
| Pods ready, outboxes empty after the return | 0 s, 0 s | 0 s, 0 s |
| Duplicates, accepted with none, placed on 503 alone | 0, 0, 0 | 0, 0, 0 |
| The ledger and the events | 0, 0, 0, 0, 0 | 0, 0, 0, 0, 0 |
| A check of the ledger after the return | passed | passed |
| Host: load, others | 2.30, 35 % | 2.88, 36 % |

The first kill caught a bet in both runs. While BFF was gone 50 and 47 tries got 504
from web-proxy; the client sent each again with the same key, every one of those logical
bets got its answer, and no logical bet has more than one bet in the database. The site
answered every page asked during the fault: it renders from the catalog it read last for
up to 30 s (`SITE_CATALOG_MAX_STALE`). No alert is required: the pod made anew was ready
within 7 s of the kill, and `ServiceDown`, which the scenario allows, needs a minute
without the service. It did not fire.

### The series

Every scenario ran twice on 2026-12-21, on the code of this stage, in the order
`realtime`, `relay`, `wallet`, `bff`, `consumer`, `kafka`, one run after another, on a
stand made anew by `make infra-down` and `make infra-up` at 07:24 UTC; nothing else ran on
it. Every run that passed waited only the 40 s of its three checks for a quiet host. The
run ids are the `<run>` of the reports, which stay on the laptop: `load/reports/` is not
in git.

| Run | Scenario | Bets before it | Verdict |
| --- | --- | --- | --- |
| `20261221-073112` | `realtime` | 0 | passed |
| `20261221-074856` | `realtime` | 44 551 | passed |
| `20261221-080650` | `relay` | 89 027 | passed |
| `20261221-082424` | `relay` | 133 419 | void |
| `20261221-084358` | `wallet` | 177 499 | passed |
| `20261221-090132` | `wallet` | 213 312 | passed |
| `20261221-091905` | `bff` | 249 342 | passed |
| `20261221-093637` | `bff` | 293 614 | passed |
| `20261221-095408` | `consumer` | 338 075 | passed |
| `20261221-101140` | `consumer` | 382 254 | passed |
| `20261221-102915` | `kafka` | 426 784 | passed |
| `20261221-104648` | `kafka` | 471 271 | void |
| | _A stand made anew at 11:04 UTC_ | | |
| `20261221-111140` | `relay` | 0 | passed |
| `20261221-112923` | `kafka` | 44 506 | passed |

Two runs were void, both by other programs of the laptop. In the second run of `relay`,
which had waited 2 min 40 s for a quiet host, they took 1166 % of one core at 08:31:19
and 491 % at 08:31:34 UTC, webpack and node most, at load averages of 10.96 and 14.61.
In the second run of `kafka` they took 356 % at 10:50:58, node most, and 881 % at
10:51:13, the helpers of the code editor and node most. Both scenarios were run again
last, on a stand made anew, and passed. The first run of `wallet` had the busiest host of
those that counted, a median of 126 % of one core outside the stand, and is not void: its
highest sample was 272 %.

Five of the changes made to `load/kind` after the series could bear on its verdicts on
this laptop. Four would not change them: the required alerts came at the severities now
judged; the log of k6 held as many logical bets as k6 sent in every run; an undo is now
tried again and not cut short by the end of the run, and none failed in the series; and
the fault of `kafka`, now marked before the Strimzi operator stops rather than after,
would begin at most a second earlier, its alert still at least 22 s within its deadline.
The fifth may: the runs then told their own processes from other programs by name, so a
`go`, `compile`, `link`, `asm`, `k6`, `make`, `docker` or `terraform` of another program
counted as the run's, and its CPU is not in the numbers of the host above.

Four runs came later, on two stands made anew: two of `consumer` on the code after the
first review, which returns the stand on every path, then one of `wallet` and one of
`consumer` on the code after the second review, on the first node that rotates the logs
at 50 MiB.

| Run | Scenario | Bets before it | Host: load, others | Verdict |
| --- | --- | --- | --- | --- |
| `20261221-123933` | `consumer` | 0 | 3.26, 72 % | passed: the inbox dropped a copy after kill 3 |
| `20261221-125938` | `consumer` | 44 209 | 2.91, 42 % | failed: cut short by SIGINT after kill 1 |
| `20261221-132027` | `wallet` | 0 | 2.77, 62 % | passed: the log of k6 5.8 MiB for 44 859 logical bets, the last 503 55.9 s after the pods were ready |
| `20261221-133951` | `consumer` | 35 871 | 2.71, 58 % | failed: 5 kills did not provoke a copy, so the run proved nothing; the money held |

The second is the check of an interrupted run: SIGINT reached it after its first kill,
it set wallet-service back to one replica and exited 1, and its report fails it as a run
that could not be judged. The last ran its whole fault, and failed as a run of
`consumer` must when none of its kills catches a batch between its processing and its
commit.

## CI

`.github/workflows/ci.yml` runs on every pull request and on every push to `main`, except
a push that changes nothing outside `docs/**` and `CLAUDE.md`: every confirmation of the
spec lands in `main` as a commit of its own, and it starts no run. A pull request is
checked whole, whatever it changes. The workflow calls the same `make` targets and
installs nothing itself except Go.

- `checks`: `make lint`, `make test`, `make proto`. Each of them generates the Go code
  itself; for a pull request the workflow fetches the branch `main`, which `make proto`
  compares the contracts with. `make test` uses the Docker of the runner for the
  PostgreSQL, Kafka and Redis containers of the tests.
- `stand`: `make up`, which declares the topics and applies the migrations to an empty
  database; a step that asks the running stand for the limits of the roles, the mode of
  PgBouncer, its three aliases of the role `wallet` and the limits of `wallet_worker`; a
  step that asks the running Redis for its limits, its four users and the rights of
  `default`;
  `make migrate` again, which must find nothing to apply in any of the four histories; a
  step that looks for the tables of the shared packages in the schema `wallet`, for the
  tables of the bets in `bet` and for none in `public`; a step that sends to a topic
  nothing declares and fails if the broker created it; `make load`; the soak of CI
  without the site, `make load PROFILE=soak-ci SITE=off` (see [The soak of
  CI](#the-soak-of-ci)), with its reports, the logs of the four services and any
  goroutine dump of a watchdog attached;
  `make down`, and a step that fails when a container of the stand is left.
  Then, for a pull request, the second pass of the migrations: a new stand gets the
  migrations of `main` (`make up MIGRATIONS_ROOT=<a copy of the directories internal/ and
  pkg/ of main>`), a plain `make migrate` puts those of the branch on top, `make down`
  removes the stand, and the step that looks for a container left behind runs once more.
  Then `make infra-up` and `make infra-down` twice each, and a last step that fails when
  the commands left a file behind in the working tree.

`checks` keeps the Go build cache, test results included, between runs under a key that
follows the Go sources, the contracts, `buf.gen.yaml`, the SQL files and the sqlc
configurations of the service and of the shared packages. `go test` then prints `(cached)`
for a package when neither it nor anything it imports changed, instead of running its
tests again; tests that read a file of the repository still run every time, because Go
judges such a file by its modification time and a checkout makes it new.

## Good to know

- `/metrics` and the 404 and 405 answers are not traced, counted or logged per request:
  only the routes of the service are.
- A request whose handler panics is traced, counted and logged like any other, with
  status 500 whatever the handler had already sent: its span is marked as an error and its
  log line has the level `ERROR`, the `trace_id`, the text of the panic and the stack. The
  client gets no 500: the connection is closed. net/http writes no line of its own about
  the panic, so the address of the client does not reach the log.
- `go run ./cmd/wallet` exits with 1 after Ctrl+C. That is `go run` reporting the signal;
  the built binary stops cleanly and exits with 0.
- The service starts against a database without its tables: it checks at its start that
  the database answers, not what is in it. Every check of the ledger then fails with an
  `ERROR` line, and `ledger_reconcile_last_success_timestamp_seconds` stays at zero.
  `make up` applies the migrations, so the stand always has the tables.
- A service that is stopped while its database hangs waits at most a second for its
  connections to close, then stops with a warning.
- A load run is a brand of its own, with players and selections of its own, so runs on
  one stand do not see each other's bets; the topics `line.odds` and `player.events`
  keep the states of every run until `make down`, and the copy of the line of a service
  started later reads them all, which shows in its memory.
- The data of the stand does not survive `make down`.

## Where things are

| Path | What |
| --- | --- |
| `cmd/wallet/`, `internal/wallet/` | The `wallet` service: its configuration, an HTTP server with `/healthz` and `/metrics`, the three pools of PostgreSQL connections, the relay, the checks of the ledger and the cleanup of the keys, wired and run. |
| `internal/wallet/betting/` | The domain of the bets: a bet and its status, the copy of the line, the copy of the players, the brands' settings and the refusals. |
| `internal/wallet/app/` | The scenarios: `PlaceBet`, `VoidBet` and the other calls of `WalletService`, each in one transaction, and the settlements and players' states from Kafka. |
| `internal/wallet/store/` | The bets' SQL in `queries.sql` and its rows turned into the domain's types. |
| `internal/wallet/grpcapi/`, `internal/wallet/events/` | The transport: the gRPC API with the health service, the reader of `line.odds` and the consumers of `player.events` and `settlement.events`. |
| `internal/wallet/ledger/` | The ledger: the seven operations, the balances, their SQL in `queries.sql`, the reconciliation. |
| `internal/wallet/migrations/`, `internal/wallet/sqlc.yaml` | The migrations of the service, and how sqlc turns its queries into Go code. |
| `cmd/player/`, `internal/player/` | player-service: its configuration, the pool, the relay of `player.events`, `/healthz` and `/metrics`, wired and run; its migrations and how sqlc turns its queries into Go code. |
| `internal/player/profile/` | The domain of the players: the personal fields and their limits, the statuses and KYC, the journal's readers and the refusals. |
| `internal/player/app/` | The scenarios: the calls of `PlayerService`, each on a turn, a write of several statements in one transaction; the fields sealed and opened by `pkg/pii`, `PlayerUpdated` in the outbox. |
| `internal/player/store/` | The players' SQL in `queries.sql`, its rows turned into the domain's types. |
| `internal/player/grpcapi/` | The transport: the gRPC API with the health service; a request read into a scenario, an error turned into its code. |
| `cmd/settlement/`, `internal/settlement/` | settlement-service: its configuration, `/healthz` and `/metrics`, the pool and the relay, wired and run; its migrations and how sqlc turns its queries into Go code. |
| `internal/settlement/settle/` | The domain of the settlement: a result with its version, an accepted bet, the payout, and the events that can never be processed. |
| `internal/settlement/app/` | The scenarios: a result kept and its job run a page at a time, the projection of the accepted bets, `BetSettled` through the outbox. |
| `internal/settlement/store/` | The settlement's SQL in `queries.sql` and its rows turned into the domain's types. |
| `internal/settlement/events/` | The transport: the consumers of `feed.results` and `bet.events`. |
| `cmd/line/`, `internal/line/` | The `line` service: its configuration, `/healthz` and `/metrics`, the producer, the consumer of the feed and the client of Redis, wired and run. |
| `internal/line/line/` | The domain of the line: the line in memory and its rules, the margin, the statuses, the pass that suspends and forgets, the descriptions, the offers and names the catalog writes, and the messages that can never be applied. |
| `internal/line/app/` | The scenarios: an update, a result and a pass decided by the line, written to `line.odds` as `LineUpdated` and kept once Kafka has them; a description kept beside the line. |
| `internal/line/catalog/` | The catalog in Redis: the offers, the index and the names of the history written in one `MULTI`. |
| `internal/line/events/` | The transport: the consumer of the feed and the reading back of `line.odds` and `feed.events`. |
| `internal/line/linetest/` | What the tests of line-service share: the feed's messages about a test match. |
| `cmd/feed-simulator/`, `internal/feedsim/` | The feed simulator: its configuration, the publisher at its rate, wired and run. |
| `internal/feedsim/scenario/` | The domain of the feed: the scenario of a seed, the stories and names of its matches, and its numbers read as integers. |
| `cmd/bff/`, `internal/bff/` | BFF: its configuration, the parts wired and run. |
| `internal/bff/access/` | The domain: who a token names, the roles and the table of their rights, and root. |
| `internal/bff/httpapi/` | The transport: the route table, the checks in their order, the cookies and CSRF, the handlers, and the one table that turns a refused gRPC call into a REST answer. |
| `internal/bff/realm/` | Keycloak: the keys of the realm, the logins of the players through the admin API, and the grants and logouts of the sign-in and staff clients. |
| `internal/bff/catalog/`, `internal/bff/ratelimit/`, `internal/bff/redisclient/` | Redis: the catalog read, the limits of requests and the lock of wrong passwords, and the client with its pool. |
| `internal/bff/grpcclient/` | The connections to `wallet-service` and `player-service`: a deadline and a client span on every call. |
| `cmd/realtime/`, `internal/realtime/` | realtime-service: its configuration, the parts wired and run, and the stop in shares of its timeout. |
| `internal/realtime/line/`, `internal/realtime/personal/` | The domain: the copy of the line with its topics, snapshots and deltas; the personal events and whom each is for. |
| `internal/realtime/hub/` | The scenarios: the hub with its topics, their `seq` and subscribers, the slots of the connections and each client's queue. |
| `internal/realtime/wsapi/`, `internal/realtime/events/` | The transport: the handshake by ticket and the two goroutines of a connection; the readers of `line.odds` and of the personal events. |
| `internal/realtime/realtimetest/` | What the tests of realtime-service share: tickets, a WebSocket client, the hub and the endpoint on a test server, a producer. |
| `cmd/dlq/` | `bin/dlq`: the list of a dead-letter topic and the replay of its messages. |
| `pkg/` | The shared blocks: see [Shared blocks in `pkg/`](#shared-blocks-in-pkg). A package with tables holds its migrations and its contract as tests: `outboxtest/`, `inboxtest/`, `idemtest/`. |
| `e2e/` | The tests that put a request through more than one service: a bet as one trace from REST to the ledger, a bet taken while realtime-service is down, bets settled across a killed settlement-service, an erasure that leaves the money whole and bets taken while player-service is down. |
| `web/ui/` | The design system of the web layer: the tokens, the components, money as decimal strings, the BFF client, and the names of the catalog, the brand settings and the bet status the site and the back-office share. |
| `web/site/` | The site of the brands: React Router with SSR, its Node server with `/healthz`, `/metrics` and the watchdog. `pnpm --dir web/site start` runs it after the build with `NODE_ENV=production`: React's packages pick their build by it at run time. |
| `web/backoffice/` | The back-office: a single-page app of React Router, built into static files that `web-proxy` serves. |
| `web/e2e/` | The end-to-end tests of the site and the back-office, Playwright through `web-proxy`. |
| `web/lint/` | The fixtures each lint rule of the web layer must reject. |
| `proto/` | The contracts, gRPC services and Kafka events, and the tests of the contracts. |
| `gen/`, `internal/wallet/ledger/ledgerdb/`, `internal/wallet/store/betdb/`, `internal/settlement/store/settlementdb/`, `internal/player/store/playerdb/`, `pkg/idem/idemdb/`, `pkg/outbox/outboxdb/`, `pkg/inbox/inboxdb/` | The Go code generated from the contracts and from the SQL queries. Not in the repository: `make proto`, `make test`, `make lint` and `make load` write it. |
| `buf.yaml`, `buf.gen.yaml` | The lint and breaking rules buf applies to the contracts, and how the Go code is generated. |
| `deploy/compose/` | The local stand and the configuration of its containers; `postgres/init.sh` creates the roles and the schemas of the services, `pgbouncer/` holds the aliases and their limits, `kafka/topics.sh` declares the topics, `redis/` holds the limits and the users of Redis. |
| `infra/` | Terraform: the full stand in kind; `infra/alerts/` the rules of the alerts and their tests, `infra/dashboards/` the five dashboards of Grafana. |
| `runbooks/` | A page per alert: what it means, what to check, what to do. |
| `load/` | The k6 scenario, the budgets and the harness that starts the chain, places the bets, publishes the players, reads the feed, the line and the events, and judges a run. |
| `tools/` | Programs `make` runs and nothing deploys: `tools/codestyle` checks test names, spec IDs in comments and the Go names in the spec glossary, `tools/testcount` counts the passed tests. |
| `.golangci.yml`, `.golangci.style.yml`, `.golangci.style-tests.yml` | The import boundaries and the rules on money, UUIDs and plumbing; the code style thresholds for production code and for tests. |
| `testdata/` | Lint fixtures, each breaking a rule on purpose: `make lint` requires every one to be rejected. |
| `.github/workflows/ci.yml` | CI. |
| `docs/spec/` | How the system works: domains and mechanisms (in Russian). |
| `docs/features/` | The plan: thirteen stages with their acceptance criteria (in Russian). |
| `docs/adr/` | Architecture decision records. |
| `docs/records/` | Decision records, one file each (in Russian). |
| `docs/index.md` | Generated index of the documentation. |
| `specengine.toml` | Schema of the documentation, checked by `spec check`. |
