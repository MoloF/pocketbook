# Pocketbook

A bet acceptance and settlement core in Go. The project rests on one rule: money and
events are neither lost nor duplicated, whatever fails.

**Status: stage 4 of 11, the shared packages.** Money can be moved, and an event can be
carried from the transaction that writes it to the transaction that processes it, without
a loss and without a second effect. No request does either yet. What works:

- a local stand in one command: PostgreSQL with the schema, the role and the tables of
  `wallet-service`, Kafka with the seven topics of the services, Redis, Keycloak and the
  observability stack;
- the ledger, `internal/wallet/ledger`: double-entry accounts in `numeric(36,18)`, six
  operations, each idempotent by its key, a balance per player and currency, and the
  money type `pkg/money` that has no float in it;
- the packages every service will send and receive events with: `pkg/outbox` writes an
  event in the transaction of the change it tells of and a relay carries it to Kafka,
  `pkg/kafkax` is the producer and a consumer that keeps the order of a key over several
  workers, `pkg/inbox` keeps a consumer from processing an event twice. Their tables come
  with migrations of their own. No service runs a relay or a consumer yet: the tests and
  the load harness do;
- a `wallet` service that connects to its database, checks the invariants of the ledger in
  the background and publishes what it finds as metrics, next to `/healthz`, `/metrics`, a
  trace for every request and JSON logs that carry the trace identifiers; a watchdog
  reports a check that hangs;
- the contracts the services will talk through, in `proto/`: the gRPC API of
  `wallet-service` and `player-service` and the nine Kafka events, with the Go code
  generated from them and a check that rejects a breaking change;
- a smoke and a soak load profile that run the operations of the ledger on the database
  of the stand and carry events through the outbox, Kafka and a consumer with an inbox;
  the soak run writes a report and fails when a recorded budget is exceeded, an event is
  lost, processed twice or processed out of the order of its key;
- a kind cluster created through Terraform, the first layer of the full stand;
- CI that runs all of the above on every pull request.

## What you need

- Go 1.27.5. Any Go from 1.21 on works too: it downloads the toolchain `go.mod` names.
- Docker Engine 25 or newer with the Compose plugin (Docker Desktop or OrbStack on macOS).
- `make`, `curl`, `unzip` and `git`.

Nothing else is installed by hand. The linters, buf with its two Go plugins, sqlc, goose,
k6, kind, tflint and Terraform are pinned in the `Makefile`; `make` puts them into `./bin`
the first time a command needs them and calls them only from there. The first run of a
command is therefore slow: the tools are built from source, sqlc alone for a few minutes,
and the images are pulled (about 4 GB for the stand, 1 GB for the kind node).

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

## Commands

| Command | What it does |
| --- | --- |
| `make up` | Starts the local stand, declares its Kafka topics, then applies the migrations with `make migrate`. Returns 0 only when all ten containers are ready, the seven topics are as declared and the migrations are applied. See [Topics](#topics) and [PgBouncer](#pgbouncer-and-the-limits-of-the-connections). |
| `make down` | Removes the containers of the stand, their data and its network. |
| `make test` | Generates the Go code of the contracts into `gen/` and the code of the SQL queries, then `go test -race ./...`. Needs Docker. See [Tests](#tests). |
| `make lint` | Generates the same code; then golangci-lint with the import boundaries, a proof that every fixture breaking a boundary is rejected, and a proof that every call that builds money from a float or turns it into one is rejected; then `terraform fmt -check`, `terraform validate` and tflint for `infra/`. |
| `make proto` | Generates the same code, then `buf lint` and `buf breaking` against the local branch `main`. See [Contracts](#contracts). |
| `make migrate` | For every `internal/<service>/migrations/`: applies with goose the migrations of the shared packages the service uses, then those of the service, each as a history of its own in the schema of the service, by the connection string of the migrations, to PostgreSQL directly. With nothing new to apply it says so, once a history, and returns 0. Needs `make up`, which also calls it. See [Migrations](#migrations). |
| `make load` | Smoke profile: 30 s of `GET /healthz` at 20 requests/s, 10 operations of the ledger a second on the database of the stand and 20 events a second through the outbox, Kafka and a consumer with an inbox; then 6 s until the last sample, 36 s in all. Nine budgets: zero errors of the requests and of the ledger, zero violations of the ledger invariants, a last successful check of them no older than 15 s, no event lost, processed twice or out of order, no stall of the watchdog, no client of the service or of the load waiting over 100 ms for a server connection in PgBouncer. Generates the code first. Needs `make up`. |
| `make load PROFILE=soak` | Soak run: 5 minutes of 100 requests/s, 50 ledger operations a second and 100 events a second, 306 s with the last sample; a report in `load/reports/`, a non-zero exit code when one of the thirty-two budgets is exceeded. Needs `make up`. See [Soak numbers](#soak-numbers). |
| `make infra-up` | Creates the kind cluster `pocketbook` through Terraform and returns 0 only when its node is Ready. |
| `make infra-down` | Removes the cluster. |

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
service keeps nothing in a session. The migrations do not go through it: `make migrate`
connects to PostgreSQL directly. The role is one and so is its password; the connection
strings are two, `WALLET_POSTGRES_DSN` through PgBouncer and `WALLET_POSTGRES_MIGRATE_DSN`
directly. The load harness has a third, `WALLET_LOAD_POSTGRES_DSN`, to an alias of its
own: it runs under the role of the service, and its load must not take the connections
of the service.

Every role has limits of its own on every layer, written out and not left to a default,
so that no service can take the connections of another. There is no reserve pool: a
limit is the most a client gets. Every alias belongs to one user:
`deploy/compose/pgbouncer/pg_hba.conf` lets the user `wallet` in to its two aliases and
the account of the console in to the console, and refuses anyone else, so the limits of
an alias are those of one user. The aliases of a user fit into the limits of the user,
and the users into `max_client_conn` of PgBouncer. For the role `wallet`:

| Layer | Where | Limit |
| --- | --- | --- |
| Pool of wallet-service | `WALLET_POSTGRES_POOL_MAX_CONNS` | 10 connections a replica |
| Alias `wallet` in PgBouncer | `deploy/compose/pgbouncer/pgbouncer.ini` | 40 clients (4 replicas of 10), 10 server connections |
| Alias `wallet_load` in PgBouncer | same | 48 clients (the pools of the harness, 16 and 32), 28 server connections |
| User `wallet` in PgBouncer | same | 88 clients, 38 server connections: its two aliases together |
| Role `wallet` in PostgreSQL | `deploy/compose/postgres/init.sh` | `CONNECTION LIMIT 40`: the 38 of PgBouncer and 2 for the migrations |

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
spare, lets one take every connection it may take, and requires the other to be answered
within 200 ms without waiting for a server connection, and to be refused on an alias of
the first.

### Topics

`make up` declares the seven topics of the services (the table in
[Contracts](#contracts)): once the broker is ready, it runs
`deploy/compose/kafka/topics.sh` inside the Kafka container.

- Every topic has 12 partitions and one replica. `line.odds` and `player.events` are
  compacted (`cleanup.policy=compact`): a new consumer reads them from the start and
  needs only the last value of a key. The other five are not (`delete`).
- The list is in the script. It creates what is missing and then checks every topic of
  the list: a topic that exists with other partitions or another policy fails `make up`
  with a line that names it. The stand keeps no data, so `make down` and `make up` put
  it right.
- The broker creates no topic by itself (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` in
  `compose.yaml`). A mistyped name in a client is an error, not a new topic with the
  defaults of the broker.
- Retry and dead-letter topics are not declared: each comes with the first consumer that
  needs it. The load harness creates the topic of its own pipeline, `load.soak`, itself.

### kind through Terraform: the full stand

The full stand will run everything, the services included, in a local Kubernetes cluster
built by Terraform in three layers. Stage 1 has the beginning of the first layer:

| Path | What |
| --- | --- |
| `infra/modules/cluster/` | One resource: a kind cluster of one node, with the node image pinned by tag and digest. |
| `infra/envs/local/01-platform/` | The layer `make infra-up` applies: it calls the module and pins Terraform and the provider. |

The operators, Kafka, PostgreSQL, the observability stack and the services join in
stage 11.

```bash
make infra-up
KUBECONFIG=infra/envs/local/01-platform/kubeconfig kubectl get nodes
make infra-down
```

- The kubeconfig of the cluster is written to `infra/envs/local/01-platform/kubeconfig`.
  `~/.kube/config` is not touched. `kubectl` is not installed by the project; it is only
  needed to look into the cluster.
- The Terraform state is a local file in the layer directory. The state, `.terraform/` and
  the kubeconfig are not tracked by git; `.terraform.lock.hcl` is, with the provider
  checksums for macOS and Linux.
- If the cluster was removed behind Terraform's back (a Docker reset, for one),
  `make infra-up` fails while reading it. `make infra-down` clears the state, after which
  `make infra-up` works again.
- If the state was lost while the cluster is alive, both commands fail and
  `make infra-down` prints the kind command that removes the cluster.
- kind keeps its Docker network, `kind`, after the cluster is gone: all kind clusters on
  the machine share it.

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
| `WALLET_SHUTDOWN_TIMEOUT` | `10s` | Time the service has to finish requests and export the queued spans. |
| `WALLET_RECONCILE_INTERVAL` | `1m` | How often the service checks the invariants of the ledger. |
| `WALLET_RECONCILE_TIMEOUT` | `30s` | How long one check may take before it is given up. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | `http://localhost:4318/v1/traces` | Collector endpoint the service sends every span to. |
| `WALLET_POSTGRES_DSN` | `postgres://wallet:wallet@127.0.0.1:6432/wallet?sslmode=disable` | **Required, no default in the code.** Connection string of the role `wallet` through PgBouncer, to its alias `wallet`. The service connects by it, and `make load` gives it to the service it starts. |
| `WALLET_POSTGRES_POOL_MAX_CONNS` | `10` | Most connections the pool of the service opens; above zero. PgBouncer lets in 40 clients of the service, room for 4 replicas. |
| `WALLET_POSTGRES_MIGRATE_DSN` | `postgres://wallet:wallet@127.0.0.1:5432/pocketbook?sslmode=disable` | **Required by `make migrate`.** Connection string of the same role to PostgreSQL directly; `make migrate` gives it to goose. |
| `WALLET_LOAD_POSTGRES_DSN` | `postgres://wallet:wallet@127.0.0.1:6432/wallet_load?sslmode=disable` | **Required by `make load`.** Connection string of the same role through PgBouncer, to the alias of the load harness. |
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

The first seven are the configuration of the service. It is one struct, `Config` in
`internal/wallet/app/app.go`: the tag `env` of a field names its variable and the tag
`envDefault` its default. The service fills the struct from its environment once, when it
starts, with [caarlos0/env](https://github.com/caarlos0/env). The rules the configuration
checks beyond the type of a field are in the method `Validate()` of the struct: the
shutdown timeout, the reconcile interval, the reconcile timeout and the size of the pool
are above zero.

- A variable that is set but empty gives the default, like a variable that is not set.
  For `WALLET_POSTGRES_DSN`, which has no default, both stop the service.
- A value the service cannot use stops it at start: it exits with code 1 and prints one
  JSON line that says why.
- The connection string never reaches a log line, a span or an error. A string that is
  not a connection string is reported as `WALLET_POSTGRES_DSN: not a connection string of
  PostgreSQL` and no more: the error of the driver would quote the string. A database
  that cannot be reached is reported with the user, the database and the address, without
  the password.
- The pool of connections opens up to `WALLET_POSTGRES_POOL_MAX_CONNS` connections, to
  PgBouncer. So far the service uses one connection at a time, for the checks of the
  ledger.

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
| 5432 | PostgreSQL | `POSTGRES_PORT`, and the port inside `WALLET_POSTGRES_MIGRATE_DSN` |
| 6432 | PgBouncer | `PGBOUNCER_PORT`, and the port inside `WALLET_POSTGRES_DSN`, `WALLET_LOAD_POSTGRES_DSN` and `PGBOUNCER_STATS_DSN` |
| 9092 | Kafka | `KAFKA_PORT`; `make load` tells the harness to reach Kafka at `localhost:<KAFKA_PORT>` |
| 6379 | Redis | `REDIS_PORT` |
| 8080 | Keycloak | `KEYCLOAK_PORT` |
| 4318 | Collector, OTLP over HTTP | `OTELCOL_OTLP_HTTP_PORT` |
| 13133 | Collector, health | `OTELCOL_HEALTH_PORT` |
| 9090 | Prometheus | `PROMETHEUS_PORT` |
| 3000 | Grafana | `GRAFANA_PORT` |
| 3100 | Loki | `LOKI_PORT` |
| 3200 | Tempo | `TEMPO_PORT` |

When another program already holds a port of the stand, change it in `.env`. The port of
PostgreSQL is written there twice: in `POSTGRES_PORT`, which the stand publishes, and
inside `WALLET_POSTGRES_MIGRATE_DSN`, by which goose connects. The port of PgBouncer is in
`PGBOUNCER_PORT` and inside the three connection strings that go through it. Change them
together, or they connect to the old port. The same holds for `POSTGRES_DB`, for the
password of the role, `WALLET_POSTGRES_PASSWORD`, and for that of the console,
`PGBOUNCER_STATS_PASSWORD`. The accounts of the stand
(`POSTGRES_USER`, `KEYCLOAK_ADMIN_USER`, `GRAFANA_ADMIN_USER` and their passwords) are in
`.env.example` as well.

Port 8081 is not changed there. The service does not read `.env`: started by hand, it
listens where `WALLET_HTTP_ADDR` in its own environment says. `make load` always starts
the service on `0.0.0.0:8081`, whatever `.env` and the environment say, so that
Prometheus inside the stand can scrape it at `host.docker.internal:8081`. A load run
therefore needs port 8081 free.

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
| Terraform | 1.17.3 | `Makefile`, with the SHA-256 of the archive for macOS and Linux, arm64 and amd64 |
| Terraform provider `tehcyx/kind` | 0.13.0 | `infra/envs/local/01-platform/versions.tf` and `.terraform.lock.hcl` |
| kind node image | `kindest/node:v1.37.0`, by digest | `infra/envs/local/01-platform/variables.tf` |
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

All tools but Terraform are built with `go install <package>@<version>`. Terraform cannot
be built that way, so `make` downloads the official archive from
`releases.hashicorp.com` and installs it only when its SHA-256 equals the one recorded in
the `Makefile`.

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
checked by buf: the gRPC API the BFF will call and the events that will travel through
Kafka. Stage 2 has the contracts only: nothing implements a method or publishes an event
yet.

| File in `proto/pocketbook/` | What it holds |
| --- | --- |
| `wallet/v1/wallet_service.proto` | `WalletService`: `PlaceBet`, `GetBet`, `ListBets`, `VoidBet`, `GetBalance`, `Deposit`. |
| `player/v1/player_service.proto` | `PlayerService`: `Register`, `GetProfile`, `SetLimits`, `SubmitKyc`, `Erase`. |
| `events.proto` in `feed/v1/`, `line/v1/`, `player/v1/`, `bet/v1/`, `wallet/v1/` and `settlement/v1/` | The events of the table below: every top-level message of these files is an event. In `line/v1/` and `wallet/v1/` the file also declares the enum its event uses. |
| `common/v1/envelope.proto` | `Envelope`, the first field of every event. |
| `common/v1/outcome.proto`, `bet/v1/bet.proto`, `player/v1/player.proto` | What methods and events share: the outcome, the bet, the profile and the limits of a player. |

A proto package is `pocketbook.<domain>.v1` and lives in `proto/pocketbook/<domain>/v1/`.
Its Go package is `github.com/MoloF/pocketbook/gen/pocketbook/<domain>/v1`.

| Topic | Events | Key |
| --- | --- | --- |
| `feed.odds` | `OddsReceived` | `event_id` |
| `feed.results` | `ResultReported` | `event_id` |
| `line.odds` | `LineUpdated` | `selection_id` |
| `player.events` | `PlayerUpdated` | `player_id` |
| `bet.events` | `BetAccepted`, `BetSettlementApplied`, `BetVoided` | `player_id` |
| `wallet.events` | `BalanceChanged` | `player_id` |
| `settlement.events` | `BetSettled` | `player_id` |

The stand declares these seven topics: see [Topics](#topics). Nothing publishes to them
yet.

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
- The same step generates the Go code of the SQL queries of wallet-service. sqlc reads
  `internal/wallet/sqlc.yaml`, checks every query in `internal/wallet/ledger/queries.sql`
  against the tables the migrations create, and writes the package
  `internal/wallet/ledger/ledgerdb`, which git ignores like `gen/`. A query that names a
  column or a table the migrations do not create stops the step. The configuration is one
  file per service, and sqlc knows only the tables listed in it: a query into the schema
  of another service does not compile.
- The two shared packages that own tables get the code of their queries the same way,
  each from a configuration of its own: `pkg/outbox/sqlc.yaml` gives `pkg/outbox/outboxdb`
  and `pkg/inbox/sqlc.yaml` gives `pkg/inbox/inboxdb`. Both are ignored by git.
- `internal/wallet/sqlc_schema.sql` is one line, `CREATE SCHEMA wallet;`, read by sqlc
  only. The migrations create no schema (the stand does), and sqlc has to be told the
  schema exists.
- Go and an editor generate nothing. On a fresh clone `go run ./cmd/wallet`,
  `go build ./...`, `go vet ./...`, a plain `go test ./...` and the editor stop at the
  packages that import generated code: the service and the ledger, `pkg/outbox` and
  `pkg/inbox`, the load harness, and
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
- Run `go mod tidy` only while `gen/` and the three packages of query code are there.
  The tests of the contracts, the ledger and the shared packages import the generated
  packages, and without them the command fails. The generated gRPC code is also
  what makes `google.golang.org/grpc` a direct dependency in `go.mod`: no other file
  imports it yet. The module was in `go.mod` before the contracts, as an indirect
  dependency that the OTLP trace exporter requires.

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

- A function works in the transaction of its caller and neither commits nor rolls back.
  No request calls the ledger yet: the bet placement of stage 5 will, and until then the
  tests and the load harness do.
- Money is `money.Amount` from `pkg/money`: a decimal with at most 18 places before and 18
  after the point, as `numeric(36,18)` holds it. The type has no way to take or give a
  float, and the linter forbids the float functions of the decimal library everywhere
  else.
- A player has a balance in every currency it has had money in, and the balances have
  nothing to do with each other: no rates, no conversion. An operation works in the one
  currency its caller names. A bet is released and settled in the currency, for the
  amount and by the player it was held with.
- Every operation is idempotent by its key: the same call again returns the first
  operation and writes nothing. A bet is held once and released once, and settled once by
  one version of its result, whatever the outcome. The unique indexes of `wallet.ledger_tx`
  keep these rules, not a lookup in the code.
- The cash and the hold of a player never go below zero: the debit and its check are one
  `UPDATE`, and the table has a `CHECK` behind it. What a resettlement has to take back
  and the cash no longer holds goes to the debt account of the player.
- The five refusals, `ErrInsufficientFunds`, `ErrKeyReused`, `ErrNotHeld`, `ErrHoldClosed`
  and `ErrNotSettled`, are answers: nothing was written, and the transaction of the caller
  stays usable. Any other error is a failed SQL command and leaves a transaction that can
  only be rolled back.
- The house accounts have entries and no balance: every bet of a brand touches the same
  house account, and with a balance to update they would all queue up on one row.

### Reconciliation

The service checks the invariants of the ledger in the background: once when it starts,
then every `WALLET_RECONCILE_INTERVAL`. A check reads the whole ledger with three queries
and counts:

- the operations whose entries do not sum to zero, lie on accounts of more than one
  currency or of more than one brand, or are a single entry, and the operations without
  entries (a resettlement that changed nothing is the one kind that may have none);
- the accounts of players whose balance is not the sum of their entries, and the house
  accounts whose balance is not zero;
- the currencies whose entries do not sum to zero.

| Metric | What it says |
| --- | --- |
| `ledger_invariant_violations` | The sum of the three counts of the last check that ran to its end. Anything above zero means money is wrong. |
| `ledger_reconcile_last_success_timestamp_seconds` | Unix time of the last check that ran to its end; zero until the first one. |
| `db_pool_acquired_connections`, `db_pool_max_connections` | Connections of the pool in use at the moment of the scrape, and the size of the pool. |

A check that fails, because the database is down or because it ran out of
`WALLET_RECONCILE_TIMEOUT`, does not stop the service and is not taken for "no
violations": it changes neither metric and writes one line of the level `ERROR`, `ledger
check failed` or `ledger check ran out of time`. The first metric alone could not tell a
sound ledger from a check that does not run, which is what the second one is for: it
stops growing. A check that finds violations writes `ledger invariants are broken` with
the three counts. There is no alert on either metric yet; the alerts come in stage 11.

A check that is still running 5 s after its timeout is reported by the watchdog of the
service: see [Shared packages](#shared-packages).

## Shared packages

Three packages carry an event from the service that writes it to the service that
processes it. Stage 4 has the packages, their tables and their tests. A service starts a
relay and a consumer in stage 5; until then the tests and the load harness run them.

| Package | What it does |
| --- | --- |
| `pkg/outbox` | `Add` writes an event into the table `outbox_events` in the transaction of the change the event tells of: the two commit together or not at all. A `Relay` moves the events to Kafka. |
| `pkg/kafkax` | The producer the relay sends with, and the consumer: a typed handler for every kind of event, workers that keep the order of a key, a bounded queue in front of every worker. |
| `pkg/inbox` | `Record` is the first statement of a handler: the `event_id` goes into the table `inbox`, and the primary key of the table lets it in once. |
| `pkg/obs` | The watchdog, next to the logs, metrics and traces of stage 1. |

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

`outbox.Check` and `inbox.Check` tell whether the tables and the indexes are where the
queries of the package look for them. A service calls them before it starts.

| Metric | What it says |
| --- | --- |
| `outbox_pending_rows`, `outbox_oldest_age_seconds` | The events not sent yet, and how long the oldest of them has waited. Read from the table at every scrape, so a relay that hangs still shows its queue. |
| `kafka_consumer_lag{group,topic,partition}` | Messages of a partition that are written and not processed yet. |
| `dlq_messages_total{group,topic}` | Messages sent to a dead-letter topic. |
| `inbox_duplicates_total{consumer}` | Deliveries of an event that had been processed before. |
| `watchdog_stalls_total{loop}` | Pieces of work that outlived their deadline and the grace. |

### Defaults

The values are in the configuration structs of the packages. A service that uses a
package gets environment variables for them in stage 5.

| Where | Values |
| --- | --- |
| `outbox.DefaultRelayConfig()` | A batch of 100 events. A pause of 100 ms on an empty queue, and between two looks of a relay that waits for the lease. 10 s for an iteration. A lease of 15 s, extended when less than 12 s of it are left. After a failure a pause from 200 ms, doubling to 10 s, ±20 %, with no limit on the attempts. A sent event is kept 24 h; the cleanup runs once a minute and deletes 1000 rows a statement. |
| Constants of `pkg/outbox` | 2 s for the mark of the confirmed events, on top of the iteration; the lease has to be longer than both together. 1 s to give up the lease at a stop. |
| Constants of `pkg/kafkax` | The last tenth of a send, 1 s at the most, for the client to let go of the records that were not confirmed, before they are taken from it by force. 10 s for a write to a dead-letter topic. |
| `kafkax.DefaultConsumerConfig()` | 4 workers a partition, 64 messages in the queue of a worker. 10 s for an attempt of a handler. A retry in place from 100 ms, doubling to 10 s, ±20 %, with no limit. Offsets are committed every second, at a stop and when a partition is taken away; a commit has 5 s. A fetch with nothing to return is held 500 ms. |
| `kafkax.MaxMessageBytes` | 512 KiB. |
| `obs.DefaultWatchdogConfig()` | A grace of 5 s past the deadline of the work. A constant next to it: one goroutine dump a minute at the most. |
| `deploy/compose/kafka/topics.sh` | 12 partitions for each of the seven topics; `line.odds` and `player.events` compacted. |
| `load/healthz.budgets.json`, `load/soak/pipeline.go` | The pipeline of the load: 100 events a second in the soak and 20 in the smoke, over 100 keys, 5 events of a key in a row. Four times a run, a fifth of the run apart, once a minute in the soak, a batch is sent twice. |
| `deploy/compose/compose.yaml`, `pkg/standtest` | PostgreSQL with `fsync=off`, on the stand and in the tests. |

### Not in this stage

- No service runs a relay or a consumer, and no event has a handler: stage 5.
- The retry topic with a delayed second attempt, and the command that sends messages back
  from a dead-letter topic. They come with the first consumer that needs them, and so do
  the dead-letter topics on the stand.
- Shards of the relay: one relay sends for the whole table.
- The cleanup of the inbox: nothing deletes its rows yet.
- Kafka in the kind cluster: stage 11.

One known limit of the consumer is written down in the package comment of `pkg/kafkax`: a
message that is retried for ever, on a worker that gets no other message of its
partition, lets the window of uncommitted offsets grow by 16 bytes a message while no
commit moves. `kafka_consumer_lag` of the partition shows it.

## Tests

`make test` needs Docker and says so before it runs anything. Seven packages test against
the real thing, in containers they start through `pkg/standtest` and remove when their
tests end:

| Package | PostgreSQL | Kafka |
| --- | --- | --- |
| `internal/wallet/ledger`, `internal/wallet/app`, `cmd/wallet` | yes | |
| `pkg/inbox` | yes | |
| `pkg/outbox`, `load/soak` | yes | yes |
| `pkg/kafkax` | | yes |

- the images are those of the stand, and PostgreSQL is started with the command of the
  stand, with `fsync=off` and the limits of the connections; a test fails when
  `compose.yaml` names another image or another command;
- PostgreSQL is built the way `make up` builds the stand: the script
  `deploy/compose/postgres/init.sh` creates the role and the schema, then the migrations
  are applied with the goose library, under the role of the service and in the order of
  `make migrate`: the shared packages, then the service;
- a PgBouncer of the image of the stand stands in front of PostgreSQL, started by
  `start.sh` with `pgbouncer.ini` of the stand and one alias more, `*`, for the databases
  of the tests, which have no alias of their own: up to 38 server connections and 88
  clients each, what the user `wallet` has; `pg_hba.conf` of the stand gets one line
  more, which lets the user `wallet` in to them; a test fails when the tests start
  PgBouncer otherwise than `compose.yaml` does;
- every test gets a database of its own, a copy of that template, and connects under the
  role `wallet`, not as an administrator, through PgBouncer, as the service does; the
  migrations of the template go to PostgreSQL directly, as `make migrate` does. A test
  that calls the ledger from 50 clients at once has 38 of them in a transaction when the
  calls start, as many as PgBouncer lends a database; the others wait in PgBouncer for a
  server connection;
- Kafka runs with the settings of the stand, and every test gets topics of its own;
- the passwords are made up when the container starts.

The tests of the packages do not sleep in the hope that something has happened. A relay
is "killed" by a producer of the test that sends and then never returns; a rebalance, a
paused partition and a full queue are told by signals of the consumer; what a relay does
to the database is looked for there until it is so.

That no event is lost on the way to Kafka takes two tests of `pkg/outbox`, both in
`relay_killed_test.go`. `TestRelayKilledAfterPublish` kills a relay between the send and
the mark: its lease runs out, another relay finds the event still `pending` and sends it
again, under the same `event_id`. `TestFailedSendLeavesTheEventPending` is the other
half: an event whose send failed stays `pending`, however often the send fails, and is
sent once Kafka is back.

`pkg/outbox/outboxtest` and `pkg/inbox/inboxtest` are the contracts of the two packages
written as tests. A service runs them against its own schema, the one its whole history
of migrations builds: `internal/wallet/app` does.

Without Docker the tests fail; they are never skipped. After the tests of a package its
containers are removed, and the package then fails if a goroutine is left: an open pool,
a relay or a consumer that did not stop, a check of the ledger that did not stop.

`LEDGER_SEED=<seed> go test -race -run TestLedgerInvariants ./internal/wallet/ledger`
repeats one random sequence of the property test; a failure prints the seed.

## Migrations

The first migration is `internal/wallet/migrations/20261209222016_ledger.sql`: the three
tables of the ledger, `wallet.accounts`, `wallet.ledger_tx` and `wallet.ledger_entries`.
Stage 4 adds the migrations of the two shared packages that own tables, the outbox and
the inbox. `make up` applies the migrations once the stand is ready; `make migrate`
applies them to a stand that is already up. Both can be run again: with nothing new to
apply goose says so, once for each of the three histories, and the command returns 0.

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

`make load PROFILE=soak` runs three loads at once for 5 minutes and samples the service
and the pipeline every 5 seconds; with the last sample, taken after the loads, a run is
306 s long:

- k6 sends `GET /healthz` at 100 requests/s;
- the harness itself runs 50 operations of the ledger a second on the database of the
  stand, under the role of the service, the way the bet placement will: one operation in
  one transaction. Its operations and its pipeline go through PgBouncer, to an alias of
  their own, `wallet_load`; the service goes to its alias, `wallet`. The operations follow the life of a bet for 100 players in USD, EUR and
  USDT: a deposit, a hold, then a release, a loss or a win, then resettlements. All six
  operations run; some holds are refused for insufficient funds, and a resettlement that
  takes back more than a player has left puts the rest on the debt account;
- the service meanwhile checks the invariants of the same tables every 5 seconds instead
  of every minute. The last sample is taken 6 seconds after the operations have ended,
  when the service has checked the ledger once more: what the last operations left is
  judged like the rest;
- the harness carries 100 events a second through a pipeline of its own, the way a
  service will from stage 5. Eight writers put the events into `wallet.outbox_events`,
  each in a transaction of its own, over 100 keys. The events of a key are numbered and
  written one after another, under a lock of the key, five in a row before the next key
  has its turn: neighbours of a key travel in one batch of the relay and one fetch of
  the consumer, which is where one could overtake the other. A relay of `pkg/outbox`
  sends them to the topic `load.soak`, and a consumer of `pkg/kafkax` hands them to a
  handler that starts with `inbox.Record`. The relay and the consumer run inside the
  harness, with the defaults of their packages. Once a minute, four times in a run, the
  producer of the harness sends a batch and then tells the relay that the send failed:
  the relay sends the batch again, and the inbox has copies to drop. The harness follows
  an event from its write to its effect and then forgets it. When the writers have ended
  it waits, 30 s at the most, until every event has had its effect and the outbox is
  empty, and then judges: an event without an effect is lost, a second effect of an
  event is a duplicate, an event processed after a later one of its key is out of order.
  A run in which the inbox dropped no delivery fails too: nothing would have tested its
  zero duplicates;
- every sample also reads `SHOW POOLS` from the console of PgBouncer: how long the oldest
  client still waiting for a server connection has waited, `maxwait`, in the pool of the
  service and in the pool of the load. The budget of 100 ms holds for each pool on its
  own, and a pool that does not show fails the run: its client does not go through
  PgBouncer. A wait that ended between two samples is not in `maxwait`, so every sample
  reads `SHOW STATS` too, and the report shows for every pool the transactions of the
  run, how long its clients waited in all and that per transaction; these are shown, not
  judged.

Two runs in a row of the same sources, on a stand started for them, on darwin/arm64 with
14 CPUs and PostgreSQL and Kafka in Docker (OrbStack). Both passed all thirty-one
budgets. Neither lost an event, processed one twice or out of order, and no watchdog
reported a stall. No load stood still: the worst latency of a request was 11 ms and of a
ledger operation 55 ms, and no request, operation or event was left out for want of a
free worker. A run on a CI runner, made before five budgets of the pipeline were set
anew, is within the new ones too; its numbers are in the notes below. Before the stand
ran PostgreSQL with `fsync=off` a laptop often did not get through such a run: see
[The laptop under the pipeline](#the-laptop-under-the-pipeline).

| Measure | Run of 2026-12-10 16:49 UTC | Run of 2026-12-10 16:54 UTC | Budget |
| --- | --- | --- | --- |
| Requests | 30000 | 30001 | |
| Rate, % of the target | 100 | 100.003 | at least 95 |
| Errors | 0 | 0 | 0 |
| Hangs, no reply within 5 s | 0 | 0 | 0 |
| Latency p50, ms | 0.413 | 0.401 | at most 5 |
| Latency p95, ms | 0.67 | 0.615 | at most 20 |
| Latency p99, ms | 1.007 | 0.872 | at most 50 |
| Latency worst, ms | 9.88 | 11.48 | at most 1000 |
| RSS slope, MiB/min | 0.36 | 0.128 | at most 1 |
| RSS peak, MiB | 36.156 | 36.656 | at most 200 |
| Goroutines slope, per minute | 0 | 0 | at most 1 |
| Goroutines peak | 65 | 64 | at most 300 |
| Ledger operations | 15000 | 14999 | |
| Ledger rate, % of the target | 100 | 99.993 | at least 95 |
| Made: deposit / hold / release | 3276 / 5057 / 597 | 3128 / 5111 / 639 | |
| Made: loss / win / resettlement | 2552 / 1902 / 1506 | 2536 / 1892 / 1553 | |
| Holds refused for insufficient funds | 110 | 140 | |
| Ledger errors | 0 | 0 | 0 |
| Ledger latency p50, ms | 4.279 | 4.487 | at most 20 |
| Ledger latency p95, ms | 8.709 | 8.614 | at most 50 |
| Ledger latency p99, ms | 12.59 | 11.804 | at most 100 |
| Ledger latency worst, ms | 54.612 | 43.431 | at most 2000 |
| Ledger invariant violations, highest in a sample | 0 | 0 | 0 |
| Age of the last successful ledger check, oldest in a sample, s | 1.217 | 1.16 | at most 15 |
| Pool of the service in use, highest in a sample, % | 0 | 0 | at most 90 |
| Events written | 29999 | 30000 | |
| Pipeline rate, % of the target | 99.997 | 100 | at least 95 |
| Events lost | 0 | 0 | 0 |
| Duplicate effects | 0 | 0 | 0 |
| Events processed out of the order of their key | 0 | 0 | 0 |
| Batches the relay was told to send again | 4 | 4 | |
| Deliveries the inbox dropped as repeated | 40 | 40 | |
| Effects taken on the word of the inbox | 0 | 0 | |
| Watchdog stalls, wallet-service and harness together | 0 | 0 | 0 |
| Pipeline latency p50, ms | 58.159 | 57.524 | at most 150 |
| Pipeline latency p95, ms | 104.686 | 103.924 | |
| Pipeline latency p99, ms | 109.184 | 107.341 | at most 500 |
| Pipeline latency worst, ms | 254.843 | 259.061 | |
| Oldest event waiting in the outbox, worst sample, s | 0.096 | 0.102 | at most 1 |
| Events waiting in the outbox, highest in a sample | 10 | 11 | |
| Consumer lag, highest in a sample, messages | 11 | 8 | at most 100 |
| Harness RSS slope, MiB/min | 0.312 | 0.54 | at most 2 |
| Harness RSS peak, MiB | 38.109 | 37.891 | |
| Harness goroutines slope, per minute | 0 | 0 | at most 1 |
| Harness goroutines peak | 103 | 102 | |

How to read the numbers:

- A slope is the median of the slopes between all pairs of samples (Theil-Sen) over the
  last two thirds of the run; a peak is taken over the whole run.
- The latency of a ledger operation runs from the begin of its transaction to the end of
  its commit, and an operation is 7 to 12 round trips to the database. The median follows
  the rate more than the ledger: at 50 operations a second alone, in stage 3, each round
  trip into the Docker VM of a laptop cost close to a millisecond and the median was
  7 ms; with the pipeline keeping the database busy it is under 5 ms; the test of the
  load, which runs 400 operations a second on the same machine, measures a median under
  2 ms. That is why the budget of the median is 20 ms and not the 10 it started with: on
  a laptop 10 left a margin of a fifth. The slope of the RSS of the service is the
  measure that moves most between runs of one build: from 0.08 to 0.75 MiB/min in the
  runs of stages 3 and 4, and 1.33, over its budget, in one run of this stage that was
  made to measure the memory of the harness.
- The age of the last successful check is what says that zero violations were looked
  for: a service whose checks fail keeps the violations at zero and lets the age grow.
- The pool is read at the moment of a sample. The service uses a connection only for a
  check, a few times a minute and for milliseconds, so a sample finds the pool idle
  unless it lands on a check: one of fourteen connections, 7%, is the most it can show.
  The budget will mean more once requests go through the pool, in stage 5.
- The latency of an event runs from the commit that wrote it to the commit of the
  handler that processed it. It is mostly the relay waiting. A turn that finds the queue
  empty costs the relay a pause of 100 ms, and at 100 events a second nearly every batch
  is followed by such a turn: an event waits for the relay 50 ms on average and 100 ms
  at the most, and the send, the fetch and the transaction of the handler add less than
  ten. The worst latency, 250 ms, belongs to the batches that are sent twice: a relay
  that is told its send failed pauses 200 ms before it sends again.
- The budgets of the pipeline follow one rule: the worst that a laptop and a CI runner
  measured, times two to three, rounded. The runner measured a median of 54.5 ms and a
  p99 of 103 ms, an oldest event that had waited 0.095 s and a consumer 10 messages
  behind; the laptop 57 to 58 ms, 107 to 114 ms, up to 0.12 s and up to 11 messages.
  The batches that are sent twice on purpose are counted in. A relay that is told its
  send failed pauses 200 ms: an event of such a batch takes up to 400 ms, a sample can
  find an event that has waited in the outbox as long, and what gathered during the
  pause reaches the consumer at once. So the p99 has 500 ms where the rule alone gives
  300, the age of the outbox has a second and the lag 100 messages. The budgets of the
  requests and of the ledger operations are older and were left as they are.
- The budget of the watchdogs counts the stalls of the service and of the harness
  together. It stands in a profile without a pipeline as well: the service has a
  watchdog of its own, on the checks of its ledger.
- The memory of the harness grows over a run: its RSS by 0.31 to 0.84 MiB a minute on
  the laptop and by 0.72 on a CI runner. The budget, 2 MiB/min, is the worst of them by
  the rule above. What grows was measured in two runs, with heap profiles at the 60th
  and the 300th second and the statistics of the Go runtime. In the first the live heap
  grew by 1.0 MiB in those four minutes, and 0.4 MiB of it were the lists the ledger
  load picks its operations from; they are cut at 512 entries now. In the second, after
  the cut, it grew by 0.7 MiB: 0.4 MiB are connections that the database pools opened
  in the middle of the run, each with its cache of statements, 0.2 MiB the latencies of
  the events and 0.1 MiB those of the ledger operations, 8 bytes each. The relay, the
  consumer and the Kafka client together grew by less than 0.1 MiB in both. The larger
  part, more than 2 MiB in the four minutes, is memory the Go runtime holds beyond the
  live heap: the harness makes 1.8 MiB of garbage a second over a live heap of 5 MiB.
  So the cut took a third off the growth of the live heap and less off the slope: 0.45
  to 0.84 MiB a minute in the ten runs before it, 0.31 and 0.54 in the two of the
  table. A relay or a consumer that kept 300 bytes of every event would add 1.7 MiB a
  minute to the heap alone and break the budget; one that kept 100 could pass under
  it. The goroutines, which do not grow at all, have the sharper budget.
- Zero duplicate effects are tested in every run. Four times in each of these two the
  relay sent a batch twice, the consumer got its 40 events a second time, and the
  inbox dropped every one of them: the handler had no second effect. The harness plays
  a send whose answer was lost. That a relay killed between the send and the mark
  delivers an event twice the same way is what the tests of the packages show.
- An effect taken on the word of the inbox is an event the inbox called processed
  before the harness saw its handler finish. A handler that committed and lost the
  answer of the database looks so, and so would an inbox that turned a new event away:
  the harness counts such an event as processed and shows the count. A run that goes
  well has none.

The budgets are in `load/healthz.budgets.json`; a soak profile without any one of the
thirty-two is refused before it starts. Reports go to `load/reports/`, which git does
not track, with the log of the pipeline next to them; CI attaches them to the run as the
artifact `load-reports`.

### How much the pipeline carries

Measured once, not a budget: the same harness at higher rates of events, 45 s each, on
the same laptop, with requests at 20 a second and no ledger load.

| Asked for, events/s | Written and carried, events/s | Pipeline latency p50 / p99, ms | Outbox, most rows waiting | Consumer lag, most messages |
| --- | --- | --- | --- | --- |
| 200 | 200 | 56.5 / 120 | 19 | 0 |
| 500 | 500 | 54 / 110 | 49 | 45 |
| 1000 | 1000 | 52 / 107 | 101 | 0 |
| 1500 | 1498 | 50 / 129 | 149 | 0 |
| 2000 | 1979 | 50 / 185 | 189 | 147 |
| 3000 | 2956 | 1.5 / 152 | 250 | 4 |

Up to some 2950 events a second, thirty times the rate of the soak, nothing queued: no
event lost, processed twice or out of order, with four batches sent twice in every run;
the outbox held what comes in during one pause of the relay at the most. What fell short
of the rate asked for is the eight writers of the harness, which drop an event when all
of them are busy.

The median tells how the relay waits, not how fast it is. A turn of the relay, a read,
a send and a mark, takes about a millisecond on this stand, and a turn that finds the
queue empty costs a pause of 100 ms. Up to 2000 events a second the relay still finds
the queue empty between two events several times a second: by the times it marked its
batches it spent 81 to 93 % of those runs in pauses, and an event waited 50 ms for it in
the middle. At 3000 events a second the queue is seldom empty: 16 % of the run in
pauses, batches of two or three events a thousand times a second, a median of 1.5 ms.

Where the pipeline itself ends was measured earlier in this stage, on a stand that
flushed at every commit, and is not repeated here. A build of the harness with 48
writers, made for that measurement only,
carried 3950 events a second (p99 32 ms). Asked for 5000, on a machine that was also
running the tests, it wrote 3700, and the consumer fell behind: the lag grew to 5000
messages and the p99 to 7 s, while the outbox stayed under 70 rows. So on this laptop
the consumer, which takes one record at a time from the client and commits a
transaction for each, was the first to fall behind, at about forty times the rate of
the soak.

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

## CI

`.github/workflows/ci.yml` runs on every pull request and on every push to `main`, except
a push that changes nothing outside `docs/**` and `CLAUDE.md`: every confirmation of the
spec lands in `main` as a commit of its own, and it starts no run. A pull request is
checked whole, whatever it changes. The workflow calls the same `make` targets and
installs nothing itself except Go.

- `checks`: `make lint`, `make test`, `make proto`. Each of them generates the Go code
  itself; for a pull request the workflow fetches the branch `main`, which `make proto`
  compares the contracts with. `make test` uses the Docker of the runner for the
  PostgreSQL and Kafka containers of the tests.
- `stand`: `make up`, which declares the topics and applies the migrations to an empty
  database; `make migrate` again, which must find nothing to apply in any of the three
  histories; a step that looks for the tables of the shared packages in the schema
  `wallet` and for none in `public`; a step that sends to a topic nothing declares and
  fails if the broker created it; `make load`; the soak run, with its reports, the log of
  its pipeline and any goroutine dump of its watchdog attached; `make down`, and a step
  that fails when a container of the stand is left.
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
- The pipeline of a load run uses the same topic, `load.soak`, and the same consumer
  group, `load-soak`, every time: a run goes on from the offsets the run before it
  committed, and its events stay in the tables `wallet.outbox_events` and `wallet.inbox`
  of the stand until `make down`. Ctrl+C stops the harness cleanly. A harness that was
  killed leaves its relay lease for up to 15 s and its place in the consumer group for up
  to a minute. A run started in that time refuses to start, with a line that says to try
  again, or starts with a relay that waits for the lease while its first events grow old
  in the outbox, and fails its budget on their age.
- The data of the stand does not survive `make down`.

## Where things are

| Path | What |
| --- | --- |
| `cmd/wallet/`, `internal/wallet/app/` | The `wallet` service: an HTTP server with `/healthz` and `/metrics`, the pool of PostgreSQL connections and the background checks of the ledger. |
| `internal/wallet/ledger/` | The ledger: the six operations, their SQL in `queries.sql`, the reconciliation. |
| `internal/wallet/migrations/`, `internal/wallet/sqlc.yaml` | The migrations of the service, and how sqlc turns its queries into Go code. |
| `pkg/outbox/` | The outbox: `Add`, the relay, the migrations of its tables, and its contract as tests in `outboxtest/`. |
| `pkg/inbox/` | The inbox: `Record`, the migration of its table, and its contract as tests in `inboxtest/`. |
| `pkg/kafkax/` | The Kafka producer and the consumer with workers by key. |
| `pkg/standtest/` | PostgreSQL and Kafka in containers for the tests. |
| `pkg/money/` | The money type. |
| `pkg/obs/` | Logs, metrics and traces shared by all services, and the watchdog. |
| `proto/` | The contracts, gRPC services and Kafka events, and the tests of the contracts. |
| `gen/`, `internal/wallet/ledger/ledgerdb/`, `pkg/outbox/outboxdb/`, `pkg/inbox/inboxdb/` | The Go code generated from the contracts and from the SQL queries. Not in the repository: `make proto`, `make test`, `make lint` and `make load` write it. |
| `buf.yaml`, `buf.gen.yaml` | The lint and breaking rules buf applies to the contracts, and how the Go code is generated. |
| `deploy/compose/` | The local stand and the configuration of its containers; `postgres/init.sh` creates the role and the schema of a service, `kafka/topics.sh` declares the topics. |
| `infra/` | Terraform: the full stand in kind. |
| `load/` | The k6 scenario, the budgets and the harness that runs the ledger operations and the pipeline of events and judges a run. |
| `.github/workflows/ci.yml` | CI. |
| `docs/spec/` | How the system works: domains and mechanisms (in Russian). |
| `docs/features/` | The plan: stages `RM-0001` to `RM-0011` with acceptance criteria (in Russian). |
| `docs/adr/` | Architecture decision records. |
| `docs/index.md` | Generated index of the documentation. |
| `specengine.toml` | Schema of the documentation, checked by `spec check`. |

## What it will be

Seven services in one Go module: `bff`, `wallet`, `settlement`, `line`, `player` and
`feed-simulator` in the core, `realtime` in the outer contour. They share one PostgreSQL
instance with a schema per service, talk to each other only through Kafka events, and are
reached from outside only through the BFF.

The guarantees come from six mechanisms that work only together: a double-entry ledger, a
transactional outbox, idempotency keys with a consumer inbox, bet status as a projection
of latches, Kafka as the log, and observability with PII isolation.

| Stage | Result |
| --- | --- |
| 1. Skeleton and observability | Local stand in one command; an empty service with health, metrics and traces; CI |
| 2. Contracts | gRPC and Kafka event contracts in `proto/`, breaking changes fail CI |
| 3. Ledger | Double-entry ledger with property and concurrency tests |
| 4. Shared packages | Outbox, inbox and the Kafka consumer with per-key ordering |
| 5. Bet placement | A bet, its hold and its events in one transaction |
| 6. Feed and line | Feed simulator and the line service |
| 7. BFF | REST, Keycloak JWT and roles; a bet travels from REST to a ledger entry |
| 8. Realtime | WebSocket push of odds and personal events |
| 9. Settlement | Settlement in batches, re-settlement by signed deltas |
| 10. Player and PII | Field encryption, blind index, crypto-shredding, a canary test |
| 11. Stand and proof | Full stand in kind through Terraform, dashboards, alerts, load report, failure scenarios |
