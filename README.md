# Pocketbook

A bet acceptance and settlement core in Go. The project rests on one rule: money and
events are neither lost nor duplicated, whatever fails.

**Status: stage 2 of 11, the contracts.** There is no business logic yet. What works:

- a local stand in one command: PostgreSQL, Kafka, Redis, Keycloak and the observability
  stack;
- an empty `wallet` service with `/healthz`, `/metrics`, a trace for every request and
  JSON logs that carry the trace identifiers;
- the contracts the services will talk through, in `proto/`: the gRPC API of
  `wallet-service` and `player-service` and the nine Kafka events, with the Go code
  generated from them and a check that rejects a breaking change;
- a smoke and a soak load profile; the soak run writes a report and fails when a recorded
  budget is exceeded;
- a kind cluster created through Terraform, the first layer of the full stand;
- CI that runs all of the above on every pull request.

## What you need

- Go 1.27.5. Any Go from 1.21 on works too: it downloads the toolchain `go.mod` names.
- Docker Engine 25 or newer with the Compose plugin (Docker Desktop or OrbStack on macOS).
- `make`, `curl`, `unzip` and `git`.

Nothing else is installed by hand. The linters, buf with its two Go plugins, goose, k6,
kind, tflint and Terraform are pinned in the `Makefile`; `make` puts them into `./bin` the
first time a command needs them and calls them only from there. The first run of a command is therefore slow: the
tools are built from source and the images are pulled (about 4 GB for the stand, 1 GB for
the kind node).

## Quick start

```bash
make up                                  # the stand; creates .env from .env.example
go run ./cmd/wallet                      # the service, on 127.0.0.1:8081
curl -i http://127.0.0.1:8081/healthz    # in another terminal
# Stop the service with Ctrl+C before the next command.
make load                                # smoke profile, half a minute
make down                                # removes the stand with its data
```

`make load` starts its own instance of the service on port 8081 and refuses to run while
something already answers there, so a service started by hand has to be stopped first.

## Commands

| Command | What it does |
| --- | --- |
| `make up` | Starts the local stand and returns 0 only when all nine containers are ready. |
| `make down` | Removes the containers of the stand, their data and its network. |
| `make test` | Generates the Go code of the contracts into `gen/`, then `go test -race ./...`. |
| `make lint` | Generates the Go code of the contracts into `gen/`; then golangci-lint with the import boundaries, and a proof that a fixture breaking a boundary is rejected; then `terraform fmt -check`, `terraform validate` and tflint for `infra/`. |
| `make proto` | Generates the Go code of the contracts into `gen/`, then `buf lint` and `buf breaking` against the local branch `main`. See [Contracts](#contracts). |
| `make migrate` | Applies the migrations of every `internal/<service>/migrations/` with goose and records them in `<service>.goose_db_version`. With no migrations it says so and returns 0 without connecting to the database. |
| `make load` | Smoke profile: `GET /healthz` at 20 requests/s for 30 s; the only budget is zero errors. Needs `make up`. |
| `make load PROFILE=soak` | Soak run: 100 requests/s for 5 minutes, a report in `load/reports/`, a non-zero exit code when a budget is exceeded. Needs `make up`. |
| `make infra-up` | Creates the kind cluster `pocketbook` through Terraform and returns 0 only when its node is Ready. |
| `make infra-down` | Removes the cluster. |

`make up`, `make infra-up` and `make infra-down` can be run again at any time: the second
call changes nothing and returns 0. These three and `make down` first check that the
Docker daemon answers and say so when it does not.

## Two stands

### docker-compose: the infrastructure for the fast loop

`make up` starts what a service under development needs around it: PostgreSQL, Kafka (one
KRaft node), Redis, Keycloak in development mode, the OpenTelemetry Collector, Prometheus,
Grafana, Loki and Tempo. The services themselves are not in the stand: they run on the
host with `go run` and reach it through ports published on `127.0.0.1`.

The stand keeps nothing between runs. There are no named volumes, and `make down` removes
the containers together with their data.

Loki is up and connected to Grafana but empty: the services log to stdout and nothing
ships the lines there yet.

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
`127.0.0.1` only. The service reads plain environment variables and falls back to the
same defaults, so `go run ./cmd/wallet` works without `.env`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `WALLET_HTTP_ADDR` | `127.0.0.1:8081` | Address that serves `/healthz` and `/metrics`. |
| `WALLET_SHUTDOWN_TIMEOUT` | `10s` | Time the service has to finish requests and export the queued spans. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | `http://localhost:4318/v1/traces` | Collector endpoint the service sends every span to. |
| `POSTGRES_DSN` | `postgres://pocketbook:pocketbook@127.0.0.1:5432/pocketbook?sslmode=disable` | Connection string `make migrate` gives to goose. |
| `TRACE_SAMPLING_DECISION_WAIT` | `30s` | How long the Collector waits before it decides whether to keep a trace. |
| `TRACE_SAMPLING_SLOW_THRESHOLD_MS` | `500` | Traces slower than this are always kept. |
| `TRACE_SAMPLING_REST_PERCENT` | `10` | Share of the remaining traces that is kept. Traces with an error are always kept. |

The first three are the configuration of the service. It is one struct, `Config` in
`internal/wallet/app/app.go`: the tag `env` of a field names its variable and the tag
`envDefault` its default. The service fills the struct from its environment once, when it
starts, with [caarlos0/env](https://github.com/caarlos0/env). The rules the configuration
checks beyond the type of a field are in the method `Validate()` of the struct; so far
there is one, a shutdown timeout above zero.

- A variable that is set but empty gives the default, like a variable that is not set.
- A value the service cannot use stops it at start: it exits with code 1 and prints one
  JSON line that says why.

`WALLET_SHUTDOWN_TIMEOUT='ten seconds' go run ./cmd/wallet` prints this line on stdout
(`go run` adds an `exit status 1` of its own on stderr):

```json
{"time":"2026-12-09T17:14:03.297463Z","level":"ERROR","msg":"wallet-service failed","error":"env: parse error on field \"ShutdownTimeout\" of type \"time.Duration\": unable to parse duration: time: invalid duration \"ten seconds\""}
```

A value that cannot be read is reported by the library: the line names the field of the
struct, `ShutdownTimeout` here, not the variable, and quotes the value. A broken rule is
reported under the name of the variable: `WALLET_SHUTDOWN_TIMEOUT: must be positive`.
Both stop the service before it listens.

The address and the traces endpoint are plain strings to the configuration, which takes
any value. One the service cannot use is reported by the code that uses it, and the line
names neither the field nor the variable: its `error` starts with `listen on` for the
address and with `set up telemetry` for the endpoint. The endpoint is checked after the
service has taken its port.

| Port | Who listens | Variable |
| --- | --- | --- |
| 8081 | `wallet` service, on the host | `WALLET_HTTP_ADDR`; fixed under `make load` |
| 5432 | PostgreSQL | `POSTGRES_PORT` |
| 9092 | Kafka | `KAFKA_PORT` |
| 6379 | Redis | `REDIS_PORT` |
| 8080 | Keycloak | `KEYCLOAK_PORT` |
| 4318 | Collector, OTLP over HTTP | `OTELCOL_OTLP_HTTP_PORT` |
| 13133 | Collector, health | `OTELCOL_HEALTH_PORT` |
| 9090 | Prometheus | `PROMETHEUS_PORT` |
| 3000 | Grafana | `GRAFANA_PORT` |
| 3100 | Loki | `LOKI_PORT` |
| 3200 | Tempo | `TEMPO_PORT` |

When another program already holds a port of the stand, change it in `.env`. The accounts
of the stand (`POSTGRES_USER`, `KEYCLOAK_ADMIN_USER`, `GRAFANA_ADMIN_USER` and their
passwords) are in `.env.example` as well.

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
| protoc-gen-go | v1.36.12 | `Makefile`; the same version as `google.golang.org/protobuf` in `go.mod` |
| protoc-gen-go-grpc | v1.6.2 | `Makefile` |
| goose | v3.30.2 | `Makefile` |
| k6 | v2.4.0 | `Makefile` |
| kind | v0.33.0 | `Makefile` |
| tflint | v0.66.0 | `Makefile` |
| Terraform | 1.17.3 | `Makefile`, with the SHA-256 of the archive for macOS and Linux, arm64 and amd64 |
| Terraform provider `tehcyx/kind` | 0.13.0 | `infra/envs/local/01-platform/versions.tf` and `.terraform.lock.hcl` |
| kind node image | `kindest/node:v1.37.0`, by digest | `infra/envs/local/01-platform/variables.tf` |
| PostgreSQL | 19.0 | `deploy/compose/compose.yaml` |
| Kafka | 4.4.0 | `deploy/compose/compose.yaml` |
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

The stand does not declare these topics yet: that comes with the first publisher, in
stage 4.

What every contract follows:

- An event is a message of its own and starts with the `Envelope`: `event_id` (a UUID v7),
  `entity_version`, `brand_id` and `occurred_at`. The bytes of an event do not say which
  event they are. The Kafka header `event-type` will: it carries the full name of the
  message, `pocketbook.bet.v1.BetAccepted` for one. The shared packages of stage 4 set and
  read the header.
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

- `make test`, `make lint` and `make proto` generate the code first, every time, with one
  and the same step of the `Makefile`. The generation needs nothing: it works on a fresh
  clone. It empties `gen/` and writes it again, so the code there is always what the
  contracts say now. A contract that does not compile stops it with the error of buf, and
  `gen/` stays as it was.
- Go and an editor generate nothing. On a fresh clone `go build ./...` and
  `go run ./cmd/wallet` work, because no service imports the generated code yet. But
  `go vet ./...`, a plain `go test ./...` and the editor stop at the package `proto`, the
  tests of the contracts. Go reports `no required module provides package
  github.com/MoloF/pocketbook/gen/pocketbook/bet/v1` at the import in
  `proto/contracts_test.go` and advises `go get`. Do not follow the advice: the package
  is not missing from a module, it has not been generated yet. Run `make proto` once
  after cloning, and again after a contract changed. It generates the code before it
  checks anything, so the code is there even when the command then stops because the
  clone has no local branch `main`.
- Run `go mod tidy` only while `gen/` is there. `proto/contracts_test.go` imports the
  generated packages, and without them the command fails. The generated gRPC code is also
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

## Migrations

Stage 1 has no migrations: `make migrate` says so and returns 0. The rules are fixed
already and apply from the first migration, in stage 3:

- The tool is goose. A migration is one `.sql` file with plain SQL after a `-- +goose Up`
  line.
- One directory per service, `internal/<service>/migrations/`, next to the code that uses
  the tables. There is no top-level `migrations/` directory.
- The migrations in that directory are one history, also when the service owns several
  schemas: they are applied in one order and recorded in `<service>.goose_db_version`, a
  table in the schema named after the service.
- A version is a UTC timestamp. A migration with an earlier timestamp that is merged later
  is still applied on the next run (`-allow-missing`); files are not renamed.
- A migration merged into `main` is never edited. A fix is a new migration.
- A service does not migrate when it starts.

## Seeing a trace by hand

The check that a request to the service ends up as a trace in Tempo is manual. Do it on a
fresh stand and before any `make load`: a load run leaves its own traces in Tempo, some
three thousand after a soak run, and the log lines they match are in `load/reports/`, not
in your terminal.

1. Start a clean stand: `make down`, then `make up`.
2. Start the service and keep its output: `go run ./cmd/wallet`.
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

Two soak runs of the empty service on the same build: `GET /healthz` at 100 requests/s for
5 minutes, on darwin/arm64 with 14 CPUs. Both passed.

| Measure | Run of 2026-12-09 06:03 UTC | Run of 2026-12-09 06:25 UTC | Budget |
| --- | --- | --- | --- |
| Requests | 30001 | 30001 | |
| Rate, % of the target | 100.003 | 100.003 | at least 95 |
| Errors | 0 | 0 | 0 |
| Hangs, no reply within 5 s | 0 | 0 | 0 |
| Latency p50, ms | 0.486 | 0.484 | at most 5 |
| Latency p95, ms | 0.644 | 0.608 | at most 20 |
| Latency p99, ms | 0.933 | 0.837 | at most 50 |
| Latency worst, ms | 10.047 | 8.292 | at most 1000 |
| RSS slope, MiB/min | 0.275 | 0.317 | at most 1 |
| RSS peak, MiB | 33.547 | 32.797 | at most 200 |
| Goroutines slope, per minute | 0 | 0 | at most 1 |
| Goroutines peak | 62 | 62 | at most 300 |

A slope is the median of the slopes between all pairs of samples (Theil-Sen) over the last
two thirds of the run; the samples are taken every 5 seconds. The budgets are in
`load/healthz.budgets.json`. Reports go to `load/reports/`, which git does not track; CI
attaches them to the run as the artifact `load-reports`.

## CI

`.github/workflows/ci.yml` runs on every pull request and on every push to `main`, except
a push that changes nothing outside `docs/**` and `CLAUDE.md`: every confirmation of the
spec lands in `main` as a commit of its own, and it starts no run. A pull request is
checked whole, whatever it changes. The workflow calls the same `make` targets and
installs nothing itself except Go.

- `checks`: `make lint`, `make test`, `make proto`. Each of them generates the Go code of
  the contracts itself; for a pull request the workflow fetches the branch `main`, which
  `make proto` compares the contracts with.
- `stand`: `make up`, `make migrate`, `make load`, the soak run with its report attached,
  `make down`, then `make infra-up` and `make infra-down` twice each, and a last step that
  fails when the commands left a file behind in the working tree.

`checks` keeps the Go build cache, test results included, between runs under a key that
follows the Go sources, the contracts and `buf.gen.yaml`. `go test` then prints `(cached)`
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
- The data of the stand does not survive `make down`.

## Where things are

| Path | What |
| --- | --- |
| `cmd/wallet/`, `internal/wallet/` | The `wallet` service: so far an HTTP server with `/healthz` and `/metrics`. |
| `pkg/obs/` | Logs, metrics and traces shared by all services. |
| `proto/` | The contracts, gRPC services and Kafka events, and the tests of the contracts. |
| `gen/` | The Go code generated from the contracts. Not in the repository: `make proto`, `make test` and `make lint` write it. |
| `buf.yaml`, `buf.gen.yaml` | The lint and breaking rules buf applies to the contracts, and how the Go code is generated. |
| `deploy/compose/` | The local stand and the configuration of its containers. |
| `infra/` | Terraform: the full stand in kind. |
| `load/` | The k6 scenario, the budgets and the harness that judges a run. |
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
