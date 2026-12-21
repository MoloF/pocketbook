# Commands of the project. CI calls these same targets.
#
# Tools are pinned below, installed into ./bin and called only from there, so
# the owner's machine and CI run the same versions and nothing is installed
# globally. All of them are built with `go install` except Terraform, Helm
# and promtool, which are downloaded and checked against their checksums.

# Tool versions: one variable per tool, always an exact release.
GOLANGCI_LINT_VERSION := v2.15.0
BUF_VERSION           := v1.76.0
GOOSE_VERSION         := v3.30.2
SQLC_VERSION          := v1.31.1
K6_VERSION            := v2.4.0
KIND_VERSION          := v0.33.0
TFLINT_VERSION        := v0.66.0
TERRAFORM_VERSION     := 1.17.3
HELM_VERSION          := v4.3.3
DUPL_VERSION          := v1.1.0
# promtool comes with Prometheus, of the version kube-prometheus-stack runs
# in the kind stand (infra/envs/local/02-data/main.tf): the rules are tested
# by the Prometheus that evaluates them.
PROMTOOL_VERSION      := 3.17.0

# The two plugins buf generates the Go code with. protoc-gen-go is released
# together with the library google.golang.org/protobuf: its version here is
# the version of that library in go.mod, so the generated code and the
# library it calls come from one release.
PROTOC_GEN_GO_VERSION      := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2

# `go install` refuses Terraform: its go.mod has replace directives. make
# downloads the official archive instead and compares its SHA-256 with the
# value recorded here, so a changed archive is not installed. The values are
# the lines of terraform_<version>_SHA256SUMS on releases.hashicorp.com and
# change together with TERRAFORM_VERSION.
TERRAFORM_SHA256_DARWIN_ARM64 := 1ec818694f4905a016f34daf131ea6e8a058d1c8fb031eca3b63a19d1f22d184
TERRAFORM_SHA256_DARWIN_AMD64 := f5dc415ff9368b0856f3c97c90191bf4715f9f9cfcbd6e9c9926515cd1f9f2c4
TERRAFORM_SHA256_LINUX_ARM64  := f776c79bfd8ab9c2ddef36a2a2c27b8b44f9cd0ab56f7e6ce1e39e5884a985db
TERRAFORM_SHA256_LINUX_AMD64  := c020da3e2b9e6ab1484119034bfe4233aa2b1669fc10e2455edded020ccd0510

# Helm is downloaded the same way, from get.helm.sh, against the lines of
# its helm-<version>-<platform>.tar.gz.sha256sum files. make lint checks the
# chart of the services with it; Terraform installs the charts with the Helm
# of its own provider.
HELM_SHA256_DARWIN_ARM64 := f9159afca8952e25e7fd4f9b74b07cb402b11a6c38c5366f930cfd2ef27f5462
HELM_SHA256_DARWIN_AMD64 := 5507653dc84c6df03802241446486777b421737ea15cf16f5bc59db8b31244fe
HELM_SHA256_LINUX_ARM64  := 4df87b2eb63600185b960efb3eb16524e4cc50a0165555943639fae4ca462637
HELM_SHA256_LINUX_AMD64  := 6cdf79e68da335e67f615c89c9ff090ff4733dbfef5ee8fd5f93ffbdd7460656

# promtool the same way, from the release archive of Prometheus on GitHub,
# against the lines of its sha256sums.txt.
PROMTOOL_SHA256_DARWIN_ARM64 := 9b104a44c145964e774e03a846a81a7021afc2647410a8d486119ca72e8523df
PROMTOOL_SHA256_DARWIN_AMD64 := 4828ff9547ed628178fb21aa53f7325669cb131eeca77fda502e38b806578948
PROMTOOL_SHA256_LINUX_ARM64  := 149efa3659ecb9b656f49ed1c3f6527e5d069730a0f7f54e072afa8f2377ae04
PROMTOOL_SHA256_LINUX_AMD64  := 9a73a05033c76ccec9dba2285eabdd897d347186908fa79417356f915fdb9427

BIN := bin

GOLANGCI_LINT := $(BIN)/golangci-lint
BUF           := $(BIN)/buf
GOOSE         := $(BIN)/goose
SQLC          := $(BIN)/sqlc
K6            := $(BIN)/k6
KIND          := $(BIN)/kind
TFLINT        := $(BIN)/tflint
TERRAFORM     := $(BIN)/terraform
HELM          := $(BIN)/helm
DUPL          := $(BIN)/dupl
PROMTOOL      := $(BIN)/promtool

# A stamp file carries the version in its name: changing a version above makes
# the stamp a new target, and the tool is installed again.
GOLANGCI_LINT_STAMP := $(BIN)/.golangci-lint-$(GOLANGCI_LINT_VERSION)
BUF_STAMP           := $(BIN)/.buf-$(BUF_VERSION)
GOOSE_STAMP         := $(BIN)/.goose-$(GOOSE_VERSION)
SQLC_STAMP          := $(BIN)/.sqlc-$(SQLC_VERSION)
K6_STAMP            := $(BIN)/.k6-$(K6_VERSION)
KIND_STAMP          := $(BIN)/.kind-$(KIND_VERSION)
TFLINT_STAMP        := $(BIN)/.tflint-$(TFLINT_VERSION)
TERRAFORM_STAMP     := $(BIN)/.terraform-$(TERRAFORM_VERSION)
HELM_STAMP          := $(BIN)/.helm-$(HELM_VERSION)
DUPL_STAMP          := $(BIN)/.dupl-$(DUPL_VERSION)
PROMTOOL_STAMP      := $(BIN)/.promtool-$(PROMTOOL_VERSION)

# make never calls the plugins itself: buf does, by the paths in buf.gen.yaml.
PROTOC_GEN_GO_STAMP      := $(BIN)/.protoc-gen-go-$(PROTOC_GEN_GO_VERSION)
PROTOC_GEN_GO_GRPC_STAMP := $(BIN)/.protoc-gen-go-grpc-$(PROTOC_GEN_GO_GRPC_VERSION)

# Local values of the stand: ports, accounts, sampling. .env is not tracked.
# When it is missing, make builds it with the rule below before it runs any
# target and then reads this Makefile again, so every recipe sees the values.
-include .env

.env:
	@cp .env.example .env
	@echo "created .env from .env.example"

# The stand is the compose project `pocketbook`: the commands below touch its
# containers and nothing else that runs in Docker.
COMPOSE := docker compose --env-file .env --file deploy/compose/compose.yaml

# The user and the group that run make. The Collector of the stand runs as
# them (compose.yaml): the span files it writes for the canary of the load
# runs are created readable by their owner only, and the harness, which runs
# as this user, reads and deletes them.
export HOST_UID := $(shell id -u)
export HOST_GID := $(shell id -g)

# Seconds `make up` waits for the containers to become ready.
UP_TIMEOUT := 300

# Profile of `make load`: smoke, soak, soak-ci (the CI soak, with latency
# budgets measured on CI runners; it runs only with SITE=off), e2e or demo,
# and the file of the profiles and their budgets. Another file runs a
# profile of its own length, a soak of ten minutes to tell a slow leak from
# the warm-up of a process.
PROFILE ?= smoke
BUDGETS ?= load/healthz.budgets.json
# SITE=off runs the load without the site and skips its budgets.
SITE ?= on

# The full stand is built in kind by Terraform, layer by layer, in this order:
# the cluster with its operators, the data and what watches it, the topics,
# users and processes. A layer plans only once the one before it is applied,
# and infra-down takes them away in reverse.
INFRA_PLATFORM_LAYER  := infra/envs/local/01-platform
INFRA_DATA_LAYER      := infra/envs/local/02-data
INFRA_WORKLOADS_LAYER := infra/envs/local/03-workloads
INFRA_LAYERS          := $(INFRA_PLATFORM_LAYER) $(INFRA_DATA_LAYER) $(INFRA_WORKLOADS_LAYER)

# Applies the layer of $(1): its providers first, then its resources. Two
# commands, not one chain: under set -e a failure on the left of && would
# not stop the recipe.
infra_apply = $(TERRAFORM) -chdir=$(1) init -input=false; $(TERRAFORM) -chdir=$(1) apply -input=false -auto-approve

# Name of the kind cluster: the default of `cluster_name` in the first layer.
# The checks of infra-up and infra-down look for the cluster by this name.
KIND_CLUSTER := pocketbook

# Alertmanager answers on the host only on the kind stand. A .env made from
# an older .env.example has no line for it.
ALERTMANAGER_PORT ?= 9093

# Pyroscope of the compose stand answers on this port of the host. A .env
# made from an older .env.example has no line for it, and compose, which
# reads the variable from the environment too, needs one.
PYROSCOPE_PORT ?= 4040
export PYROSCOPE_PORT

# The ports of 127.0.0.1 the kind stand publishes: those of the compose
# stand, which never runs at the same time, plus Alertmanager.
INFRA_HOST_PORTS := $(WEB_PROXY_PORT) $(KEYCLOAK_PORT) $(GRAFANA_PORT) $(PROMETHEUS_PORT) $(ALERTMANAGER_PORT) $(POSTGRES_PORT)

# infra-up stops while the disk of Docker has less free space than this: the
# images and volumes of the stand take several gigabytes, and a full disk
# stops every container on it, those of other projects too. The disk is the
# one of the Docker VM on macOS, so a container reads it.
INFRA_MIN_FREE_GIB := 3
DISK_PROBE_IMAGE   := alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e

# Stops the recipe, named $(1) in the message, while the disk of Docker has
# less than INFRA_MIN_FREE_GIB free.
define docker_disk_check
free=$$(docker run --rm $(DISK_PROBE_IMAGE) df -Pk / | awk 'NR == 2 { print $$4 }'); \
if [ -z "$$free" ]; then \
	echo "$(1): the free space on the disk of Docker could not be read"; \
	exit 1; \
fi; \
if [ "$$free" -lt $$(( $(INFRA_MIN_FREE_GIB) * 1024 * 1024 )) ]; then \
	echo "$(1): the disk of Docker has $$(( free / 1024 / 1024 )) GiB free, the stand needs $(INFRA_MIN_FREE_GIB) GiB"; \
	exit 1; \
fi
endef

# Terraform asks its vendor for newer versions on every command and keeps the
# answer in the home directory. The version is pinned here, so it does not.
export CHECKPOINT_DISABLE := 1

# The address the connections of web-proxy reach the services on the host
# from, which BFF trusts with X-Forwarded-For (DEC-100171). OrbStack hands
# host.docker.internal to the loopback of the Mac, and the services see
# 127.0.0.1, the value of .env. On Linux they see the fixed address of the
# container on its own network, WEB_PROXY_ADDR of compose.yaml, which the
# services make starts trust instead, and nothing else of that network.
ifeq ($(shell uname -s),Linux)
BFF_TRUSTED_PROXIES := $(WEB_PROXY_ADDR)/32
endif

.PHONY: test lint style proto migrate up down load e2e demo dlq infra-up infra-down infra-images infra-smoke kind-load docker-ready gen-tools gen-ready web-ready

# ---------------------------------------------------------------- checks ---

# Two kinds of Go code are not in the repository and are written again before
# anything compiles them:
#
#   - gen/, the code of the contracts. buf.gen.yaml empties gen/ first, so
#     the code there is always what the contracts in proto/ say now.
#   - the code of the SQL queries: internal/wallet/ledger/ledgerdb/ and
#     internal/wallet/store/betdb/ of wallet-service,
#     internal/settlement/store/settlementdb/ of settlement-service,
#     internal/player/store/playerdb/ of player-service,
#     pkg/idem/idemdb/, pkg/inbox/inboxdb/ and pkg/outbox/outboxdb/ of the
#     three shared packages that own tables. Each has a sqlc.yaml of its
#     own: sqlc checks every query against the tables the migrations next
#     to it create and writes its files over the ones that are there.
#
# The generation is written here and nowhere else: `make test`, `make lint`,
# `make proto` and `make load` all start with this step, so the tests that
# read the generated code prove it for all four, and the Dockerfile runs it
# too. The step itself checks nothing beyond what the generators check, and
# needs neither a database nor a branch main.
#
# gen-tools installs the generators alone: the Dockerfile keeps them in a
# layer of their own, which a change of the code does not rebuild.
gen-tools: $(BUF_STAMP) $(PROTOC_GEN_GO_STAMP) $(PROTOC_GEN_GO_GRPC_STAMP) $(SQLC_STAMP)

gen-ready: gen-tools
	$(BUF) generate
	$(SQLC) generate --file internal/wallet/sqlc.yaml
	$(SQLC) generate --file internal/settlement/sqlc.yaml
	$(SQLC) generate --file internal/player/sqlc.yaml
	$(SQLC) generate --file pkg/idem/sqlc.yaml
	$(SQLC) generate --file pkg/inbox/sqlc.yaml
	$(SQLC) generate --file pkg/outbox/sqlc.yaml

# The tests in proto/ read the generated code and run buf themselves, to
# prove that it rejects a breaking change of a contract.
#
# The tests of the ledger run against PostgreSQL in a container they start
# themselves, so the command needs Docker and says so before it runs
# anything. Without Docker the tests would fail, never skip: a criterion
# that was not checked must not look checked.
#
# The packages of the web layer have their tests too (pnpm, web/): none runs
# a stand. Their end-to-end tests do, and run by `make e2e`.
#
# go test writes its events as JSON, and tools/testcount prints them as a
# plain go test would and counts the tests and subtests that passed. bash
# runs the pipe with pipefail, so the exit code of go test still counts, and
# testcount fails on a package that started and never finished. Fewer
# passed than PASSED_TESTS_BASELINE fail the command: a floor against tests
# lost in bulk while they are moved, renamed and folded into tables. The
# floor lies below the real count, so a single lost test is left to the
# review of the test diff. A change that drops tests on purpose lowers the
# number in the same commit.
#
# The number is the count on main when it was last raised, less one test of
# load/soak that skips when Redis reclaims its keys at once.
PASSED_TESTS_BASELINE := 4582

test: docker-ready gen-ready web-ready $(BUF_STAMP)
	bash -o pipefail -c 'go test -race -json ./... | go run ./tools/testcount -min $(PASSED_TESTS_BASELINE)'
	pnpm --dir web run test

# `make style` runs before the rest: the code style has its own section below.
#
# The generated code comes first: the linter loads every package, the tests
# in proto/ among them, and they import it. The linter itself leaves gen/
# alone, because every file there starts with the "Code generated" line.
#
# The second step proves that the import boundaries are guarded: every
# fixture in testdata/boundaries breaks one, and a linter that accepts it
# guards nothing. Each rule named in BOUNDARY_FIXTURE_RULES has to reject its
# fixture by name: with several fixtures, a rule that stopped working would
# otherwise hide behind the others. Every service with code of its own
# under internal/ has a fixture: wallet-service (its ledger), line-service
# and feed-simulator. Exit code 1 of golangci-lint means "issues found"; any
# other code is a failure of the linter itself. BFF has two fixtures more,
# one for Kafka and one for PostgreSQL (RULE-BFF-NO-KAFKA), and e2e/ one
# for a file that is not a test and imports internal/ all the same.
# realtime-service has one fixture for both of its rules: it imports a part
# of another service, and the clients of Redis, PostgreSQL and gRPC, the
# shared packages that keep tables and the blocks of pkg/ around a pool and a
# gRPC server, none of which it may reach. settlement-service has one fixture
# for its two: it imports the bets of wallet-service, and the clients of
# Redis and gRPC and the block around a gRPC server, which it has no use
# for: it reads and writes Kafka and its own schema only. player-service has
# one for its two as well: it imports the bets of wallet-service, and the
# client of Redis, which it has no use for. The layers of a service have a
# fixture each: the domain of wallet-service imports the clients of
# PostgreSQL, Kafka, gRPC, HTTP and Redis, its gRPC transport the driver,
# the store and the ledger's queries, and its Kafka transport the driver.
# The ledger's fixture imports the bets and their store. The domain of
# settlement-service imports the clients of PostgreSQL, Kafka and HTTP, the
# two others being its service's rule, and its Kafka transport the driver,
# the store and the queries generated under it. The domain of player-service
# imports all five clients, and its gRPC transport the driver, the store and
# the store's generated queries. The two domains of realtime-service, its
# line and its personal events, import the clients of Kafka and HTTP each,
# the three others being its service's rule; it has no database, so no
# fixture of transport-no-database: that rule would deny its transports
# nothing its service's rules do not. The domains of line-service and of
# feed-simulator import all five clients, and line-service's Kafka transport
# the driver and the catalog in Redis. BFF's domain, its rights, imports the
# clients of gRPC, HTTP and Redis, those of PostgreSQL and Kafka being left
# to bff-no-postgres and bff-no-kafka, and its HTTP transport the client of
# Redis, which the transport's tests alone may use. A rule that
# denies several packages has a fixture that imports each of them, and
# the step counts the rejections, BOUNDARY_FIXTURE_IMPORTS in all: a package
# dropped from a rule leaves one import accepted, and the rule still has its
# name among the rejections.
#
# The third step proves the same way that money is kept away from float: the
# fixture in testdata/moneyfloat calls every function of the decimal library
# that takes or returns a float, FLOAT_FIXTURE_CALLS calls in all, and
# forbidigo has to reject each of them. A function dropped from the rule in
# .golangci.yml leaves one call accepted and fails the step.
#
# The step after the fixture of the player client proves that a process's
# plumbing is written once, in pkg/: the fixture in testdata/plumbing makes
# a signal context, two pools, a gRPC server and a Kafka admin client by hand
# under internal/, and a signal context under cmd/, PLUMBING_FIXTURE_CALLS
# calls in all, and forbidigo has to reject each.
#
# Two steps after it prove that every
# identifier is a UUID v7 (RULE-UUID-V7). In the first, the fixture in
# testdata/uuidv7 calls each generator of github.com/google/uuid the rule
# forbids, UUID_FIXTURE_CALLS calls in all, and uuid.NewV7 and
# uuid.NewV7FromReader once each more: forbidigo has to reject exactly the
# forbidden calls. A generator dropped from the rule leaves one call
# accepted, and a pattern widened until it catches a v7 generator rejects a
# call too many; either fails the step. The rule holds the tests too, so the
# first step of all holds the whole module to it.
# The second checks SQL, which no Go linter reads: git grep has to find none
# of UUID_SQL_PATTERN (gen_random_uuid, uuidv4, uuid_generate_v* and the
# uuid-ossp extension; uuidv7 is not in it) in any *.sql or *.go file of the
# repository outside testdata/; an identifier's default, where one is
# needed, is uuidv7(). It reads the files git tracks and, with --untracked,
# the new ones it does not track yet, such as a new migration, but nothing
# .gitignore names: neither the code generated in gen/ and by sqlc nor the
# agent worktrees in .claude/worktrees, copies of the repository that are
# not its own files. Then it has to find each of the UUID_SQL_FIXTURE_LINES
# lines of its fixture in testdata/uuidsql: a generator dropped from the
# pattern fails the step.
#
# The step after them proves that the ids of pkg/ids keep the kinds apart,
# and the money types of pkg/money theirs: the fixture in testdata/typedids
# hands an id where an id of another kind is wanted, a bare UUID to each
# kind, a stake where odds are wanted, odds where an amount is, an amount
# where money in its currency is, and a string variable and a string
# literal where a currency is, TYPED_FIXTURE_ERRORS uses in all, and the
# compiler has to refuse each, as "cannot use". No linter is needed, go
# build says it. A type turned into an alias of uuid.UUID takes the bare
# UUID and fails the step.
#
# The last six steps check the code of the kind stand: the format of the
# Terraform, each layer as a whole (`validate` needs the providers, so
# `init` downloads them first), the tflint rules in every directory under
# infra/, the chart of the services, rendered with the values a release
# must give, and the rules of the alerts, by promtool: their syntax, then
# their tests, in which every alert fires and keeps silent.
BOUNDARY_FIXTURE_RULES   := pkg-no-internal ledger-no-betting domain-no-clients transport-no-database line-own-internal-only feed-simulator-own-internal-only bff-no-kafka bff-no-postgres realtime-own-internal-only realtime-no-redis-postgres-grpc settlement-own-internal-only settlement-no-redis-grpc player-own-internal-only player-no-redis bff-transport-no-redis internal-in-services-and-e2e-tests-only
BOUNDARY_FIXTURE_IMPORTS := 75
FLOAT_FIXTURE_CALLS      := 7
PLAYER_CLIENT_FIXTURE_CALLS := 1
PLUMBING_FIXTURE_CALLS      := 6
UUID_FIXTURE_CALLS          := 12
UUID_SQL_PATTERN            := gen_random_uuid|uuidv4|uuid_generate_v|uuid-ossp
UUID_SQL_FIXTURE_LINES      := 4
TYPED_FIXTURE_ERRORS        := 20

#
# The web layer is linted by its packages — the type check of each — then
# by ESLint and stylelint over all of web/, and last by the fixtures of
# web/lint/fixtures, which break each rule of the web layer and must be
# rejected exactly as many times as they break it (web/lint/fixtures.ts):
# a client of PostgreSQL, Kafka, Redis or gRPC, money as a float, a colour
# outside the tokens (MEC-WEB).
lint: gen-ready web-ready style $(GOLANGCI_LINT_STAMP) $(TERRAFORM_STAMP) $(TFLINT_STAMP) $(HELM_STAMP) $(PROMTOOL_STAMP)
	$(GOLANGCI_LINT) run ./...
	pnpm --dir web run lint
	@out=$$($(GOLANGCI_LINT) run --enable-only depguard ./testdata/boundaries/... 2>&1); code=$$?; \
	if [ $$code -ne 1 ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: the boundary fixtures were not rejected by depguard (exit code $$code)"; \
		exit 1; \
	fi; \
	for rule in $(BOUNDARY_FIXTURE_RULES); do \
		if ! printf '%s\n' "$$out" | grep -q "from list '$$rule'.*(depguard)"; then \
			printf '%s\n' "$$out"; \
			echo "lint: the fixture of the boundary $$rule was not rejected by depguard"; \
			exit 1; \
		fi; \
	done; \
	rejected=$$(printf '%s\n' "$$out" | grep -c '(depguard)'); \
	if [ "$$rejected" -ne $(BOUNDARY_FIXTURE_IMPORTS) ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: depguard rejected $$rejected of the $(BOUNDARY_FIXTURE_IMPORTS) imports of the boundary fixtures"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out" | grep '(depguard)'; \
	echo "lint: boundary fixtures rejected, as they must be"
	@out=$$($(GOLANGCI_LINT) run --enable-only forbidigo ./testdata/moneyfloat/... 2>&1); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -c '(forbidigo)'); \
	if [ $$code -ne 1 ] || [ "$$rejected" -ne $(FLOAT_FIXTURE_CALLS) ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: forbidigo rejected $$rejected of the $(FLOAT_FIXTURE_CALLS) float calls of the fixture (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out" | grep '(forbidigo)'; \
	echo "lint: float fixture rejected, as it must be"
	@out=$$($(GOLANGCI_LINT) run --enable-only forbidigo ./testdata/playerclient/... 2>&1); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -c 'NewPlayerServiceClient.*(forbidigo)'); \
	if [ $$code -ne 1 ] || [ "$$rejected" -ne $(PLAYER_CLIENT_FIXTURE_CALLS) ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: forbidigo rejected $$rejected of the $(PLAYER_CLIENT_FIXTURE_CALLS) clients of player-service of the fixture (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out" | grep '(forbidigo)'; \
	echo "lint: player client fixture rejected, as it must be"
	@out=$$($(GOLANGCI_LINT) run --enable-only forbidigo ./testdata/plumbing/... 2>&1); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -c 'written once in pkg/.*(forbidigo)'); \
	if [ $$code -ne 1 ] || [ "$$rejected" -ne $(PLUMBING_FIXTURE_CALLS) ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: forbidigo rejected $$rejected of the $(PLUMBING_FIXTURE_CALLS) calls of process plumbing of the fixture (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out" | grep '(forbidigo)'; \
	echo "lint: plumbing fixture rejected, as it must be"
	@out=$$($(GOLANGCI_LINT) run --enable-only forbidigo ./testdata/uuidv7/... 2>&1); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -c 'RULE-UUID-V7.*(forbidigo)'); \
	if [ $$code -ne 1 ] || [ "$$rejected" -ne $(UUID_FIXTURE_CALLS) ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: forbidigo rejected $$rejected of the $(UUID_FIXTURE_CALLS) UUID generators of the fixture, NewV7 not among them (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out" | grep '(forbidigo)'; \
	echo "lint: UUID generator fixture rejected and NewV7 allowed, as they must be"
	@found=$$(git grep --untracked -n -i -E -e '$(UUID_SQL_PATTERN)' -- '*.sql' '*.go' ':(exclude,glob)**/testdata/**'); code=$$?; \
	if [ $$code -eq 0 ]; then \
		printf '%s\n' "$$found"; \
		echo "lint: SQL makes an identifier with uuidv7() and nothing else (RULE-UUID-V7)"; \
		exit 1; \
	fi; \
	if [ $$code -ne 1 ]; then \
		echo "lint: grep failed to read the SQL and Go code (exit code $$code)"; \
		exit 1; \
	fi; \
	out=$$(grep -rniE --include='*.sql' --include='*.go' '$(UUID_SQL_PATTERN)' testdata/uuidsql); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -c .); \
	if [ $$code -ne 0 ] || [ "$$rejected" -ne $(UUID_SQL_FIXTURE_LINES) ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: the SQL check found $$rejected of the $(UUID_SQL_FIXTURE_LINES) lines of its fixture (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out"; \
	echo "lint: SQL UUID fixture rejected, as it must be"
	@out=$$(go build -gcflags=-e ./testdata/typedids 2>&1); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -c 'cannot use'); \
	if [ $$code -ne 1 ] || [ "$$rejected" -ne $(TYPED_FIXTURE_ERRORS) ]; then \
		printf '%s\n' "$$out"; \
		echo "lint: the compiler refused $$rejected of the $(TYPED_FIXTURE_ERRORS) ids of the wrong kind in the fixture (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out" | grep 'cannot use'; \
	echo "lint: typed id fixture refused by the compiler, as it must be"
	$(TERRAFORM) fmt -check -diff -recursive infra
	@for layer in $(INFRA_LAYERS); do \
		$(TERRAFORM) -chdir=$$layer init -input=false && \
		$(TERRAFORM) -chdir=$$layer validate || exit 1; \
	done
	cd infra && "$(CURDIR)/$(TFLINT)" --recursive
	$(HELM) lint --strict deploy/helm/service --set image=pocketbook/lint:lint --set probe.port=http
	$(PROMTOOL) check rules infra/alerts/rules.yaml
	cd infra/alerts && "$(CURDIR)/$(PROMTOOL)" test rules rules.test.yaml

# ------------------------------------------------------------ code style ---

# Go code style (PRA-ENG-CODE-STYLE), in six checks:
#
#   1. Thresholds: golangci-lint with .golangci.style.yml for production code
#      (complexity, length, nesting and line width, and the comment linters
#      godot and revive) and .golangci.style-tests.yml for tests.
#   2. Suppressions: a //nolint that names one of those linters,
#      //revive:disable, //gocognit:ignore and //gocyclo:ignore would silence
#      a check, and the main configuration accepts any //nolint that names
#      its linter and says why. A grep finds them.
#   3. Clones: dupl over every file at once. Inside golangci-lint it compares
#      each package with itself only, and the copies that matter are across
#      services.
#   4. Process numbers: tasks, cards, queue records and review rounds tell
#      how the code was made, and git history keeps that. A grep looks for
#      them in Go files, strings included.
#   5. Test names, spec IDs in comments, a leak check in each test package,
#      no bare UUID in what a package under internal/ exports, and the Go
#      names the spec glossary STYLE_GLOSSARY gives, each declared in the
#      directory its row names: tools/codestyle.
#   6. File length: a production file has at most STYLE_MAX_FILE_LINES lines
#      of code, blank and comment lines aside.
#
# Each check has a fixture in testdata/ and fails unless it rejects the
# fixture exactly as often as the fixture breaks the rule. A fixture breaks
# a threshold by one, so a check that stopped working or got looser fails
# here instead of passing everything quietly. The fixtures are read through
# the exception list as the code is: an exception that swallowed them fails
# too.

# Directories not yet held to the code style. The backend is brought to it
# part by part, and each part removes the directories it has finished, so
# the list only shrinks. An entry is one directory, without those below it,
# and holds Go files of its own: an entry a move has left empty fails the
# step.
STYLE_EXCEPTIONS :=

STYLE_GLOSSARY       := docs/spec/platform/glossary.md
STYLE_MAX_FILE_LINES := 600
STYLE_CLONE_TOKENS   := 150
SUPPRESSIONS         := //[[:space:]]*nolint:[^/]*\b(all|gocognit|gocyclo|funlen|nestif|maintidx|lll|godot|revive)\b|//[[:space:]]*revive:disable|//[[:space:]]*(gocognit|gocyclo):ignore
PROCESS_NUMBERS      := \b[TC]-[0-9]{4,}\b|\bPR-[0-9]{4,}\b|\b[Rr]ound [0-9]+\b|\breview \#[0-9]+

# What each fixture must give: the linters that reject it and how often,
# grep's lines for the suppressions and the process numbers, dupl's lines
# for the clone and the findings of tools/codestyle in its Go fixture and
# its glossary fixture.
STYLE_FIXTURE_LINTERS        := funlen gocognit gocyclo nestif maintidx lll godot revive
STYLE_FIXTURE_FINDINGS       := 10
STYLE_TEST_FIXTURE_LINTERS   := gocognit gocyclo nestif godot
STYLE_TEST_FIXTURE_FINDINGS  := 4
SUPPRESSION_FIXTURE_LINES    := 13
CLONE_FIXTURE_LINES          := 2
PROCESS_NUMBER_FIXTURE_LINES := 5
CODESTYLE_FIXTURE_FINDINGS   := 23
GLOSSARY_FIXTURE_FINDINGS    := 1

# The Go code the checks read; the fixtures in testdata/ are read apart.
STYLE_CODE := '*.go' ':(exclude,glob)**/testdata/**'

# style_files lists the Go files of the pathspecs $(1) outside the excepted
# directories: those git tracks or would track, so never generated code.
style_files = $(strip $(foreach file,$(shell git ls-files --cached --others --exclude-standard -- $(1)),$(if $(filter $(patsubst %/,%,$(dir $(file))),$(STYLE_EXCEPTIONS)),,$(file))))
# style_packages lists their directories, as golangci-lint takes them.
style_packages = $(sort $(patsubst %/,./%,$(dir $(call style_files,$(1)))))

# golangci-lint prints a line for each finding and nothing else.
STYLE_LINT := $(GOLANGCI_LINT) run --output.text.print-issued-lines=false --show-stats=false

# Check 6 in awk: it counts each file's lines of code and prints the files
# over max.
STYLE_LONG_FILES := !/^[[:space:]]*(\/\/|$$)/ { lines[FILENAME]++ } END { for (file in lines) if (lines[file] > max) print file ": " lines[file] " lines of code, at most " max }

style: gen-ready $(GOLANGCI_LINT_STAMP) $(DUPL_STAMP)
	@stale=""; \
	for dir in $(STYLE_EXCEPTIONS); do \
		[ -n "$$(git ls-files --cached --others --exclude-standard -- ":(glob)$$dir/*.go")" ] || stale="$$stale $$dir"; \
	done; \
	if [ -n "$$stale" ]; then \
		echo "style: stale entries in STYLE_EXCEPTIONS, directories without Go files of their own:$$stale"; \
		exit 1; \
	fi
	$(STYLE_LINT) --config .golangci.style.yml $(call style_packages,$(STYLE_CODE))
	$(STYLE_LINT) --config .golangci.style-tests.yml $(call style_packages,$(STYLE_CODE))
	@out=$$($(STYLE_LINT) --config .golangci.style.yml $(call style_packages,testdata/thresholds testdata/comments) 2>&1); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -cE '\([a-z]+\)$$'); \
	missing=""; \
	for linter in $(STYLE_FIXTURE_LINTERS); do \
		printf '%s\n' "$$out" | grep -q "($$linter)$$" || missing="$$missing $$linter"; \
	done; \
	if [ $$code -ne 1 ] || [ -n "$$missing" ] || [ "$$rejected" -ne $(STYLE_FIXTURE_FINDINGS) ]; then \
		printf '%s\n' "$$out"; \
		echo "style: the production fixtures were rejected $$rejected times, want $(STYLE_FIXTURE_FINDINGS); never by:$$missing (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out"; \
	echo "style: production fixtures rejected by every linter, as they must be"
	@out=$$($(STYLE_LINT) --config .golangci.style-tests.yml $(call style_packages,testdata/thresholds) 2>&1); code=$$?; \
	rejected=$$(printf '%s\n' "$$out" | grep -cE '\([a-z]+\)$$'); \
	missing=""; \
	for linter in $(STYLE_TEST_FIXTURE_LINTERS); do \
		printf '%s\n' "$$out" | grep -q "($$linter)$$" || missing="$$missing $$linter"; \
	done; \
	if [ $$code -ne 1 ] || [ -n "$$missing" ] || [ "$$rejected" -ne $(STYLE_TEST_FIXTURE_FINDINGS) ]; then \
		printf '%s\n' "$$out"; \
		echo "style: the test fixture was rejected $$rejected times, want $(STYLE_TEST_FIXTURE_FINDINGS); never by:$$missing (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out"; \
	echo "style: test fixture rejected by every linter, as it must be"
	@found=$$(grep -nE '$(SUPPRESSIONS)' /dev/null $(call style_files,$(STYLE_CODE))); code=$$?; \
	if [ $$code -eq 0 ]; then \
		printf '%s\n' "$$found"; \
		echo "style: a style check is silenced in code: meet the rule, or keep the directory in STYLE_EXCEPTIONS"; \
		exit 1; \
	fi; \
	if [ $$code -ne 1 ]; then \
		echo "style: grep failed to read the Go files (exit code $$code)"; \
		exit 1; \
	fi; \
	found=$$(grep -nE '$(SUPPRESSIONS)' /dev/null $(call style_files,testdata/suppressions)); \
	lines=$$(printf '%s\n' "$$found" | grep -c .); \
	if [ "$$lines" -ne $(SUPPRESSION_FIXTURE_LINES) ]; then \
		printf '%s\n' "$$found"; \
		echo "style: the suppression check found $$lines lines in its fixture, want $(SUPPRESSION_FIXTURE_LINES)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$found"; \
	echo "style: no suppressions, and all in the fixture found, as they must be"
	@out=$$(printf '%s\n' $(call style_files,$(STYLE_CODE)) | $(DUPL) -files -plumbing -t $(STYLE_CLONE_TOKENS) 2>&1); code=$$?; \
	errors=$$(printf '%s\n' "$$out" | grep -v ': duplicate of ' | grep .); \
	if [ $$code -ne 0 ] || [ -n "$$errors" ]; then \
		printf '%s\n' "$$errors"; \
		echo "style: dupl failed to read the Go files (exit code $$code)"; \
		exit 1; \
	fi; \
	if [ -n "$$out" ]; then \
		printf '%s\n' "$$out"; \
		echo "style: code is copied; give it one place"; \
		exit 1; \
	fi; \
	out=$$(printf '%s\n' $(call style_files,testdata/clones) | $(DUPL) -files -plumbing -t $(STYLE_CLONE_TOKENS) 2>&1); \
	found=$$(printf '%s\n' "$$out" | grep -c ': duplicate of '); \
	lines=$$(printf '%s\n' "$$out" | grep -c .); \
	if [ "$$found" -ne $(CLONE_FIXTURE_LINES) ] || [ "$$lines" -ne "$$found" ]; then \
		printf '%s\n' "$$out"; \
		echo "style: dupl reported $$found lines for the clone fixture, want $(CLONE_FIXTURE_LINES) and no errors"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out"; \
	echo "style: no clones, and the clone fixture found, as it must be"
	@found=$$(grep -nE '$(PROCESS_NUMBERS)' /dev/null $(call style_files,$(STYLE_CODE))); code=$$?; \
	if [ $$code -eq 0 ]; then \
		printf '%s\n' "$$found"; \
		echo "style: process numbers in Go files: say the reason instead"; \
		exit 1; \
	fi; \
	if [ $$code -ne 1 ]; then \
		echo "style: grep failed to read the Go files (exit code $$code)"; \
		exit 1; \
	fi; \
	found=$$(grep -nE '$(PROCESS_NUMBERS)' /dev/null $(call style_files,testdata/processnumbers)); \
	lines=$$(printf '%s\n' "$$found" | grep -c .); \
	if [ "$$lines" -ne $(PROCESS_NUMBER_FIXTURE_LINES) ]; then \
		printf '%s\n' "$$found"; \
		echo "style: the process number check found $$lines lines in its fixture, want $(PROCESS_NUMBER_FIXTURE_LINES)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$found"; \
	echo "style: no process numbers, and all in the fixture found, as they must be"
	go run ./tools/codestyle -glossary $(STYLE_GLOSSARY) $(call style_files,$(STYLE_CODE))
	@out=$$(go run ./tools/codestyle -glossary testdata/codestyle/glossary.md $(call style_files,'testdata/codestyle/*.go') 2>&1); code=$$?; \
	found=$$(printf '%s\n' "$$out" | grep -c '^testdata/[^:]*\.go:'); \
	glossary=$$(printf '%s\n' "$$out" | grep -c '^testdata/codestyle/glossary\.md:'); \
	if [ $$code -ne 1 ] || [ "$$found" -ne $(CODESTYLE_FIXTURE_FINDINGS) ] || [ "$$glossary" -ne $(GLOSSARY_FIXTURE_FINDINGS) ]; then \
		printf '%s\n' "$$out"; \
		echo "style: tools/codestyle found $$found faults in its Go fixture, want $(CODESTYLE_FIXTURE_FINDINGS), and $$glossary in its glossary fixture, want $(GLOSSARY_FIXTURE_FINDINGS) (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out"; \
	echo "style: codestyle fixtures rejected, as they must be"
	@long=$$(awk -v max=$(STYLE_MAX_FILE_LINES) '$(STYLE_LONG_FILES)' /dev/null $(filter-out %_test.go,$(call style_files,$(STYLE_CODE)))); \
	if [ -n "$$long" ]; then \
		printf '%s\n' "$$long"; \
		echo "style: a production file is longer than $(STYLE_MAX_FILE_LINES) lines of code: split it by what its parts do"; \
		exit 1; \
	fi; \
	long=$$(awk -v max=$(STYLE_MAX_FILE_LINES) '$(STYLE_LONG_FILES)' /dev/null $(call style_files,testdata/filelength)); \
	if [ -z "$$long" ]; then \
		echo "style: the file length check accepted its fixture, one line over the limit"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$long"; \
	echo "style: no file is too long, and the long fixture rejected, as it must be"

# Generates the Go code first, with the same step as `make test` and
# `make lint`, then lints the contracts in proto/ and checks them against the
# local branch main for breaking changes. A contract that does not compile
# stops the generation, and gen/ stays as it was.
#
# The branch is named in full, refs/heads/main, to git and to buf alike. By
# the short name both take a tag called main before the branch: buf fetches
# what it compares with, and `git fetch` resolves a short name the way the
# other git commands do.
#
# The files of main are listed into a variable before the list is searched.
# Listed inside the condition, a git that fails would read as a main without
# contracts, and the check would be skipped with exit code 0.
#
# A local main without contracts leaves nothing to check against, and the
# command says that it skips the check. Once the contracts are merged, that
# can only be a local main that is behind origin/main, so the message names
# the command that brings it up to date.
proto: gen-ready $(BUF_STAMP)
	@set -e; \
	$(BUF) lint; \
	if ! git rev-parse --verify --quiet refs/heads/main >/dev/null; then \
		echo "proto: no local branch main to check the contracts against"; \
		echo "Create it with: git fetch origin main:main"; \
		exit 1; \
	fi; \
	if ! files=$$(git ls-tree -r --name-only refs/heads/main -- proto); then \
		echo "proto: git could not list the files of the local branch main, the contracts were not checked for breaking changes"; \
		exit 1; \
	fi; \
	if printf '%s\n' "$$files" | grep -q '\.proto$$'; then \
		$(BUF) breaking --against '.git#ref=refs/heads/main'; \
	else \
		echo "proto: the local branch main has no contracts, the check for breaking changes is skipped"; \
		echo "If the local branch is behind origin/main, bring it up to date with: git fetch origin main:main"; \
	fi

# One directory per service: internal/<service>/migrations/. A service that
# owns several schemas still keeps their migrations together and applies them
# as one history. goose records that history in <service>.goose_db_version, a
# table in the schema named after the service, so the history of one service
# never mixes with another's. goose creates the table before it applies
# anything, so the schema must exist by then: schemas are created by the
# stand, not by a migration.
#
# A shared package that owns tables keeps their migrations in itself,
# pkg/<package>/migrations/. They are applied into the schema of every
# service that uses the package, as a history of their own, recorded in
# <service>.goose_db_version_<package>. The histories of the packages of a
# service come first, by alphabet, and its own history last: a migration of
# a service may rely on a table of a package, never the other way round.
#
# The SQL of a package names no schema, because the same files serve every
# service. Its tables land in the schema of the service all the same: goose
# connects under the role of the service, and the stand has set the search
# path of that role to its schema (deploy/compose/postgres/init.sh).
#
# goose connects with the role of the service, which owns its schema, and
# by the connection string of its migrations: to PostgreSQL directly, not
# through PgBouncer, where the service goes. The role is the same, and so is
# the password; the string is another. The `case` below names, for every
# service that has migrations, the variable of that string and the packages
# the service uses; a service that gets its first migration gets a line
# there, and an `export` line like the one above the target.
#
# The string holds a password, so it stays out of every command line, where
# `ps` would show it for as long as a migration runs. make puts it into the
# environment of the recipe; the recipe reads it from there by the name of
# its variable and gives it to goose in GOOSE_DBSTRING.
#
# MIGRATIONS_ROOT is the tree the migrations are taken from: this one, unless
# the command names another. With a checkout of main there, the migrations of
# main are applied first and a plain `make migrate` then puts those of the
# branch on top of them. A package that has no migrations in that tree,
# because it got its tables after the tree was made, is skipped with a
# message. In this tree every package named below has them: a test of
# pkg/standtest holds that.
#
# A tree with no migrations of a service has nothing to apply: the command
# says so and succeeds without connecting to the database, because goose
# itself fails on a missing directory.
#
# Last, after the migrations of this tree, the settings of Brand A and Brand
# B of the stand (deploy/compose/wallet/brands.sql, DEC-100175): psql in the
# container of PostgreSQL runs the file as the role wallet over TCP, one of
# the two connections its migrations have, with the password the container
# holds, which never reaches a command line of the host. A brand with
# settings keeps them, so the step changes nothing when run again. The file
# needs the tables of this tree, so it runs only when MIGRATIONS_ROOT is its
# default: the migrations of another tree, those of main before a branch, are
# applied without it, and the `make migrate` of this tree that follows them
# applies the seed. A seed that fails fails the command.
MIGRATIONS_ROOT ?= .

# The stand the migrations go to: compose, or kind when infra-up runs them
# between its second and third layers. The kind stand publishes PostgreSQL
# at the same port of the host, so the connection strings are the same; the
# seed of the brands runs psql in the pod of the instance as its superuser,
# on the local socket, with the rights of the role wallet (SET ROLE): no
# password of the stand reaches a command line.
MIGRATE_STAND ?= compose

migrate: export WALLET_POSTGRES_MIGRATE_DSN := $(WALLET_POSTGRES_MIGRATE_DSN)
migrate: export SETTLEMENT_POSTGRES_MIGRATE_DSN := $(SETTLEMENT_POSTGRES_MIGRATE_DSN)
migrate: export PLAYER_POSTGRES_MIGRATE_DSN := $(PLAYER_POSTGRES_MIGRATE_DSN)
migrate: $(GOOSE_STAMP)
	@found=0; \
	for dir in "$(MIGRATIONS_ROOT)"/internal/*/migrations; do \
		[ -d "$$dir" ] || continue; \
		found=1; \
		service=$$(basename "$$(dirname "$$dir")"); \
		packages=""; \
		case "$$service" in \
			settlement) variable=SETTLEMENT_POSTGRES_MIGRATE_DSN; packages="inbox outbox" ;; \
			player) variable=PLAYER_POSTGRES_MIGRATE_DSN; packages="outbox" ;; \
			wallet) variable=WALLET_POSTGRES_MIGRATE_DSN; packages="idem inbox outbox" ;; \
			*) echo "migrate: the Makefile names no connection string for the service $$service"; exit 1 ;; \
		esac; \
		dsn=$$(printenv "$$variable"); \
		if [ -z "$$dsn" ]; then \
			echo "migrate: $$variable is not set"; \
			exit 1; \
		fi; \
		for package in $$packages; do \
			package_dir="$(MIGRATIONS_ROOT)/pkg/$$package/migrations"; \
			if [ ! -d "$$package_dir" ]; then \
				echo "migrate: service $$service, package $$package: no migrations under $(MIGRATIONS_ROOT), skipped"; \
				continue; \
			fi; \
			echo "migrate: service $$service, package $$package"; \
			GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$dsn" \
				$(GOOSE) -dir "$$package_dir" -table "$$service.goose_db_version_$$package" -allow-missing up || exit 1; \
		done; \
		echo "migrate: service $$service"; \
		GOOSE_DRIVER=postgres GOOSE_DBSTRING="$$dsn" \
			$(GOOSE) -dir "$$dir" -table "$$service.goose_db_version" -allow-missing up || exit 1; \
	done; \
	if [ $$found -eq 0 ]; then \
		echo "migrate: no migrations under $(MIGRATIONS_ROOT)/internal"; \
	fi
	@if [ "$(MIGRATIONS_ROOT)" = "." ] && [ "$(MIGRATE_STAND)" = kind ]; then \
		echo "migrate: the settings of the brands of the stand, in kind"; \
		docker exec --interactive $(KIND_CLUSTER)-control-plane kubectl --kubeconfig=/etc/kubernetes/admin.conf \
			exec --stdin --namespace data svc/postgres -- \
			psql --set ON_ERROR_STOP=1 --quiet --username postgres --dbname "$(POSTGRES_DB)" --single-transaction \
			--command 'SET ROLE wallet' --file - < deploy/compose/wallet/brands.sql; \
	elif [ "$(MIGRATIONS_ROOT)" = "." ]; then \
		echo "migrate: the settings of the brands of the stand"; \
		$(COMPOSE) exec --no-TTY postgres sh -c 'PGPASSWORD="$$WALLET_POSTGRES_PASSWORD" psql --set ON_ERROR_STOP=1 --quiet --host 127.0.0.1 --username wallet --dbname "$$POSTGRES_DB" --single-transaction' < deploy/compose/wallet/brands.sql; \
	else \
		echo "migrate: the migrations of $(MIGRATIONS_ROOT): the settings of the brands of the stand wait for the make migrate of this tree"; \
	fi

# ----------------------------------------------------------------- stand ---

docker-ready:
	@docker info >/dev/null 2>&1 || { \
		echo "the Docker daemon is not running: start Docker and run the command again"; \
		exit 1; \
	}

# The packages of the web layer, as web/pnpm-lock.yaml pins them, with the
# Node of web/.nvmrc and the pnpm of web/package.json. pnpm puts them in
# web/node_modules and changes nothing else. A Node of another major
# version than web/.nvmrc stops the command: pnpm itself only warns of the
# engines of web/package.json, and the checks would run on a Node that CI,
# which takes web/.nvmrc, never runs.
web-ready:
	@want=$$(cat web/.nvmrc); have=$$(node --version 2>/dev/null | sed 's/^v//'); \
	if [ "$${have%%.*}" != "$${want%%.*}" ]; then \
		echo "web-ready: Node $${have:-is not installed}, want $$want of web/.nvmrc"; \
		echo "Switch with nvm install $$want, which also uses it in your shell, then run the command again"; \
		exit 1; \
	fi
	@command -v pnpm >/dev/null 2>&1 || { \
		echo "pnpm is not installed: install it for the Node of web/.nvmrc, then run the command again"; \
		exit 1; \
	}
	pnpm --dir web install --frozen-lockfile

# The Collector writes every span to files here for the canary of the load
# runs (deploy/compose/otel-collector.yaml), as the user that runs make. The
# directory is made before the stand starts, so that it belongs to that user
# and not to the root of Docker, which would make a missing one.
SPANS_DIR := load/reports/spans

# Returns 0 only when all twelve containers are ready, the topics are declared
# and the migrations are applied. Ten containers have a healthcheck and
# compose waits for them; the Collector and Pyroscope are asked from the
# host, because their images have no shell to run a check in.
#
# The topics come next: the broker creates none by itself, and the script
# deploy/compose/kafka/topics.sh, run inside the container of the broker,
# creates the ones in its list and fails the command when a topic is not as
# the list declares it.
#
# The migrations come last, by the same `make migrate` a developer calls,
# with the settings of the brands of the stand after them: a stand that is
# up has its tables and its brands. Called again on a running stand, the
# command finds nothing to start, nothing to create and nothing to apply.
up: docker-ready
	@mkdir -p $(SPANS_DIR)
	$(COMPOSE) up --detach --wait --wait-timeout $(UP_TIMEOUT)
	@waited=0; \
	until curl --silent --fail --max-time 2 --output /dev/null "http://127.0.0.1:$(OTELCOL_HEALTH_PORT)/"; do \
		waited=$$((waited + 1)); \
		if [ $$waited -ge $(UP_TIMEOUT) ]; then \
			echo "up: the Collector is not ready after $(UP_TIMEOUT) s"; \
			exit 1; \
		fi; \
		sleep 1; \
	done
	@waited=0; \
	until curl --silent --fail --max-time 2 --output /dev/null "http://127.0.0.1:$(PYROSCOPE_PORT)/ready"; do \
		waited=$$((waited + 1)); \
		if [ $$waited -ge $(UP_TIMEOUT) ]; then \
			echo "up: Pyroscope is not ready after $(UP_TIMEOUT) s"; \
			exit 1; \
		fi; \
		sleep 1; \
	done
	$(COMPOSE) exec --no-TTY kafka sh /opt/pocketbook/topics.sh "localhost:$(KAFKA_PORT)"
	@$(MAKE) --no-print-directory migrate
	@echo "up: the stand is ready"

# Removes the containers, their data and the network of the stand.
down: docker-ready
	$(COMPOSE) down --volumes --remove-orphans

# ------------------------------------------------------------------ load ---

# `make load` is the smoke profile, `make load PROFILE=soak` the soak run and
# `make load PROFILE=soak-ci SITE=off` the CI soak. All need the stand
# (`make up`), with its topics and its migrations.
#
# The harness starts the chain of a run itself: line-service, then
# feed-simulator on a scenario of its own, then wallet-service, then
# player-service, then BFF, then settlement-service, then realtime-service.
# It makes the brand and the players of the run in the realm of Keycloak and
# sends every request as a client does, through BFF: the registrations of
# its players in player-service, with a marker of the run in their personal
# data, their limits and profiles, the erasure of five of them halfway, the
# bets against the line it reads from line.odds, the reads and the top-ups
# as REST with the tokens of its players, the voids of some bets as a member
# of staff, and the requests of k6 to the catalog. It reads the events the
# services send after their answers, and checks the bets and the projection
# of the players in the database at the end. When the load has ended it
# stops the feed, watches the line close and empty, compares the catalog of
# matches in Redis with the line, and checks that every bet is settled by
# the latest version of its result, or voided, with its money. Last, with
# every service stopped, its canary searches the logs of the services, the
# spans the Collector wrote to $(SPANS_DIR), every topic of Kafka and every
# table of every schema for the marker (MEC-PII). It judges the run against
# load/healthz.budgets.json, writes the report to load/reports/ and stops
# what it started. The exit code is non-zero when a budget is exceeded.
#
# With the bets runs the server of the site (MEC-WEB, «Выдержка»): the
# command builds it first (`pnpm --dir web/site run build`), the harness
# starts it with Node on every interface, where web-proxy reaches it, and
# k6 asks its pages through the proxy with the hosts of both brands
# (load/site.js); its memory, the heap of V8, the delay of its event loop,
# its watchdog and the memory of web-proxy are judged with the rest. It
# builds the back-office too (`pnpm --dir web/backoffice run build`), whose
# static files web-proxy serves at bo.localhost for the e2e.
#
# The services and the harness all import the generated code of the
# contracts and of the queries, so the command starts with the generation.
#
# The secrets of a run reach the harness through its environment, never on
# the command line, which make prints with the recipe and ps shows: eight
# connection strings — the three of the service, which the harness hands to
# the service it starts, to the aliases of PgBouncer of its requests, of its
# background and of its settlements; the one of settlement-service and the
# one of player-service, which only each is given; the harness's own, to the
# alias kept for the load; the one of the console of statistics of
# PgBouncer, where it reads the waits of the pools; and the one of the
# account of the stand, which only the canary uses — two passwords of Redis:
# that of line-service, which only the service it starts is given, and that
# of the user kept for the load, which the harness keeps to itself — the
# password of Redis of BFF, the key of the tickets and the secrets of the
# service account of BFF and of its clients in the realm, which only BFF is
# given; the two
# secrets of the keys of player-service, which only it is given; and the
# secret of the service account of the load in the realm, which the harness
# keeps to itself.
#
# line-service and feed-simulator are started on every interface, as
# wallet-service is, and so are /healthz and /metrics of BFF, of
# realtime-service, of settlement-service and of player-service: the
# Prometheus of the stand runs in a container and scrapes them on the host
# (deploy/compose/prometheus.yaml), where a service bound to the loopback
# does not listen. So are the API of BFF and the WebSocket of
# realtime-service, which web-proxy reaches from its container the same way
# (DEC-100171), and BFF trusts the address of the proxy with
# X-Forwarded-For. The gRPC API of player-service stays on the loopback;
# realtime-service is given the key of the tickets as BFF is.
#
# line-service is given LINE_NAMES_TTL of .env: the names of the history a
# run writes live in the shared Redis of the stand for the time the stand
# keeps them, six hours, and not the thirty days of the code (DEC-100174).
# An .env older than the variable stops the command before anything runs,
# and so does the harness.
#
# Every Go service is given PYROSCOPE_SERVER_ADDRESS of .env, empty by
# default: set, it pushes its profiles to the Pyroscope of the stand, and a
# soak with it and one without tell what profiling costs.
load: export WALLET_POSTGRES_DSN := $(WALLET_POSTGRES_DSN)
load: export WALLET_WORKER_POSTGRES_DSN := $(WALLET_WORKER_POSTGRES_DSN)
load: export WALLET_SETTLEMENT_POSTGRES_DSN := $(WALLET_SETTLEMENT_POSTGRES_DSN)
load: export SETTLEMENT_POSTGRES_DSN := $(SETTLEMENT_POSTGRES_DSN)
load: export WALLET_LOAD_POSTGRES_DSN := $(WALLET_LOAD_POSTGRES_DSN)
load: export PGBOUNCER_STATS_DSN := $(PGBOUNCER_STATS_DSN)
load: export LINE_REDIS_PASSWORD := $(LINE_REDIS_PASSWORD)
load: export LINE_LOAD_REDIS_PASSWORD := $(LINE_LOAD_REDIS_PASSWORD)
load: export LINE_NAMES_TTL := $(LINE_NAMES_TTL)
load: export BFF_REDIS_PASSWORD := $(BFF_REDIS_PASSWORD)
load: export REALTIME_TICKET_KEY := $(REALTIME_TICKET_KEY)
load: export KEYCLOAK_LOAD_CLIENT_SECRET := $(KEYCLOAK_LOAD_CLIENT_SECRET)
load: export KEYCLOAK_BFF_ADMIN_CLIENT_SECRET := $(KEYCLOAK_BFF_ADMIN_CLIENT_SECRET)
load: export KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET := $(KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET)
load: export KEYCLOAK_BFF_STAFF_CLIENT_SECRET := $(KEYCLOAK_BFF_STAFF_CLIENT_SECRET)
load: export BFF_TRUSTED_PROXIES := $(BFF_TRUSTED_PROXIES)
load: export PLAYER_POSTGRES_DSN := $(PLAYER_POSTGRES_DSN)
load: export PLAYER_MASTER_KEY := $(PLAYER_MASTER_KEY)
load: export PLAYER_BLIND_INDEX_KEY := $(PLAYER_BLIND_INDEX_KEY)
load: export CANARY_POSTGRES_DSN := $(CANARY_POSTGRES_DSN)
load: export KEYCLOAK_TEST_USER_PASSWORD := $(KEYCLOAK_TEST_USER_PASSWORD)
load: export WEB_PROXY_PORT := $(WEB_PROXY_PORT)
load: export PYROSCOPE_SERVER_ADDRESS := $(PYROSCOPE_SERVER_ADDRESS)
load: gen-ready web-ready $(K6_STAMP)
	@if [ -z "$(LINE_NAMES_TTL)" ]; then \
		echo "load: LINE_NAMES_TTL is not set in .env: line-service would keep the names of every run thirty days in the Redis of the stand."; \
		echo "Add LINE_NAMES_TTL=6h to .env, as .env.example has it (DEC-100174)."; \
		exit 1; \
	fi
	go build -o $(BIN)/wallet ./cmd/wallet
	go build -o $(BIN)/line ./cmd/line
	go build -o $(BIN)/feed-simulator ./cmd/feed-simulator
	go build -o $(BIN)/bff ./cmd/bff
	go build -o $(BIN)/realtime ./cmd/realtime
	go build -o $(BIN)/settlement ./cmd/settlement
	go build -o $(BIN)/player ./cmd/player
	go build -o $(BIN)/soak ./load/soak
	pnpm --dir web/site run build
	pnpm --dir web/backoffice run build
	$(BIN)/soak \
		-profile $(PROFILE) \
		-budgets "$(BUDGETS)" \
		-service $(BIN)/wallet \
		-service-grpc-addr "$(WALLET_GRPC_ADDR)" \
		-line $(BIN)/line \
		-line-addr "0.0.0.0:8082" \
		-feed $(BIN)/feed-simulator \
		-feed-addr "0.0.0.0:8083" \
		-bff $(BIN)/bff \
		-bff-addr "0.0.0.0:8084" \
		-bff-admin-addr "0.0.0.0:8085" \
		-realtime $(BIN)/realtime \
		-realtime-addr "0.0.0.0:8086" \
		-realtime-admin-addr "0.0.0.0:8087" \
		-realtime-origins "$(REALTIME_ALLOWED_ORIGINS)" \
		-settlement $(BIN)/settlement \
		-settlement-addr "0.0.0.0:8088" \
		-player $(BIN)/player \
		-player-addr "0.0.0.0:8089" \
		-player-grpc-addr "$(PLAYER_GRPC_ADDR)" \
		-spans $(SPANS_DIR) \
		-keycloak "http://localhost:$(KEYCLOAK_PORT)" \
		-redis "localhost:$(REDIS_PORT)" \
		-redis-pool $(LINE_LOAD_REDIS_POOL_SIZE) \
		-k6 $(K6) \
		-traces-endpoint "$(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT)" \
		-collector-health "http://127.0.0.1:$(OTELCOL_HEALTH_PORT)/" \
		-kafka "localhost:$(KAFKA_PORT)" \
		-node node \
		-site web/site/server/main.ts \
		-site-addr "0.0.0.0:8090" \
		-site-admin-addr "0.0.0.0:8091" \
		-proxy "http://127.0.0.1:$(WEB_PROXY_PORT)" \
		-e2e "pnpm --dir web run e2e $(if $(E2E_GREP),--grep $(E2E_GREP))" \
		-with-site "$(SITE)"

# `make e2e` runs the end-to-end tests of the web layer in Chromium through
# web-proxy of the stand, which `make up` starts (web/e2e): it is the
# profile e2e of the soak program, `make load PROFILE=e2e`. The harness
# starts the whole chain as for a load run — the feed with matches of a
# minute, the services, BFF trusting the proxy and the server of the site —
# runs a light load beside it, and starts Playwright (`pnpm --dir web run
# e2e`) as its child; it waits for the tests, then checks the money of every
# operation and searches for the canary (MEC-WEB, «e2e»). The output of
# Playwright is in load/reports/e2e-*-e2e.log, its traces in
# web/e2e/test-results. The browser comes from `pnpm --dir web/e2e exec
# playwright install chromium`, once. The tests sign the staff in with the
# password of the users of the realm; they read the counters of Redis and
# the log of the proxy through docker compose.
#
# `make e2e E2E_GREP=refused` runs only the tests whose names match the
# pattern, which has no space in it.
e2e:
	@$(MAKE) --no-print-directory load PROFILE=e2e

# `make demo` runs the whole system for you to try by hand, against the
# stand of `make up`: every service, the feed paced for people, the site of
# both brands and the back-office behind web-proxy. It loads nothing and
# judges nothing, prints where everything is and who signs in, and runs
# until Ctrl+C, then stops all it started. It is the profile demo of the
# soak program (load/healthz.budgets.json), so it starts the chain as a
# load run does; its logs are load/reports/demo-*.
demo:
	@$(MAKE) --no-print-directory load PROFILE=demo

# `bin/dlq` lists the messages of a dead-letter topic without their bodies
# and sends one of them, or all, back to the topic they came from, after the
# cause is fixed (DEC-100135): `bin/dlq list -topic bet.events.dlq`,
# `bin/dlq replay -topic bet.events.dlq -partition 3 -offset 17`. A group
# that already processed the message drops the copy by its inbox.
dlq: gen-ready
	go build -o $(BIN)/dlq ./cmd/dlq

# ----------------------------------------------------------------- infra ---

# The images of the kind stand, from the Dockerfile: one per Go service, the
# server of the site, and web-proxy with the build of the back-office. Their
# tag is the commit, and with changes not committed a hash of the tree as
# well (infra/image-tag.sh), so an image of uncommitted code never passes for
# the commit's. kind load puts them on the node: the cluster pulls nothing
# of its own. Every edit of the tree makes nine new images, a few hundred
# megabytes: once the third layer runs the new ones, infra-up takes the
# images of the stand with another tag away (infra_prune_images).
INFRA_GO_SERVICES := bff feed-simulator line player realtime settlement wallet
INFRA_IMAGES      := $(INFRA_GO_SERVICES) site web-proxy

# infra-up passes the tag it gives the third layer; a plain call takes the
# tree's.
INFRA_IMAGE_TAG ?=

infra-images: docker-ready $(KIND_STAMP)
	@tag="$(INFRA_IMAGE_TAG)"; \
	if [ -z "$$tag" ]; then tag=$$(infra/image-tag.sh) || exit 1; fi; \
	for service in $(INFRA_GO_SERVICES); do \
		docker build --target service --build-arg SERVICE=$$service --build-arg VERSION=$$tag --tag pocketbook/$$service:$$tag . || exit 1; \
	done; \
	for target in site web-proxy; do \
		docker build --target $$target --tag pocketbook/$$target:$$tag . || exit 1; \
	done; \
	for image in $(INFRA_IMAGES); do \
		$(KIND) load docker-image --name $(KIND_CLUSTER) pocketbook/$$image:$$tag || exit 1; \
	done

# Takes away the images of the stand whose tag is not $$tag, from Docker and
# from the node, for infra-up once the third layer runs the new ones: until
# then a pod that restarts needs its old image, and a failed layer or
# migration must not leave it without one. Only those images: a prune of the
# node would take the ones just loaded as well, if no container ran them yet.
# On the node, with ctr, the old names go, and with an image the commit
# changed every other name of it too: its ID, and the name kind load gives
# it beside its tag, import-<date>@sha256:<digest of its index>, which,
# left behind, holds the layers. crictl lists that name among the image's
# digests under docker.io/library/, where crictl rmi looks for it and does
# not find it; ctr takes it by its own name. An image the commit did not
# change, the site's for one, is the same ID under the new tag: of it only
# the old name goes. ctr only warns of a name it does not find.
define infra_prune_images
old=$$(docker images --format '{{.Repository}}:{{.Tag}}' 'pocketbook/*' | grep -v ":$$tag$$" || true); \
if [ -n "$$old" ]; then docker rmi $$old >/dev/null; fi; \
docker exec $(KIND_CLUSTER)-control-plane crictl images --no-trunc | \
	awk -v tag="$$tag" '$$1 !~ /^docker\.io\/pocketbook\// { next } \
		$$2 == tag { current[$$3] = 1; next } { old[$$1 ":" $$2] = $$3 } \
		END { for (name in old) print name, (old[name] in current ? "-" : old[name]) }' | \
	while read -r name id; do \
		refs=$$name; \
		if [ "$$id" != - ]; then \
			refs="$$refs $$id $$(docker exec $(KIND_CLUSTER)-control-plane crictl inspecti -o go-template \
				--template '{{range .status.repoDigests}}{{println .}}{{end}}' $$id | sed 's|^docker.io/library/||')"; \
		fi; \
		docker exec $(KIND_CLUSTER)-control-plane ctr --namespace k8s.io images rm $$refs >/dev/null 2>&1; \
	done
endef

# A minute of k6 through web-proxy of the kind stand (infra/smoke.js): the
# pages of the brands and the back-office, with no failed request allowed.
infra-smoke: $(K6_STAMP)
	$(K6) run --quiet --env PROXY_PORT=$(WEB_PROXY_PORT) infra/smoke.js

# Terraform takes the values of .env: the ports the stand publishes, the
# accounts of PostgreSQL, Redis, Keycloak and Grafana and the keys of the
# services, the same the compose stand runs with, so one set of connection
# strings reaches either stand. The passwords reach Terraform in the
# environment of the command, never on its command line. destroy needs them
# as well: Terraform asks for every variable without a default, whatever the
# command; and kind-load, whose profile scale applies the third layer again
# with other replicas of wallet-service.
infra-up infra-down kind-load: export TF_VAR_host_ports := {web_proxy=$(WEB_PROXY_PORT),keycloak=$(KEYCLOAK_PORT),grafana=$(GRAFANA_PORT),prometheus=$(PROMETHEUS_PORT),alertmanager=$(ALERTMANAGER_PORT),postgres=$(POSTGRES_PORT)}
infra-up infra-down kind-load: export TF_VAR_postgres_database := $(POSTGRES_DB)
infra-up infra-down kind-load: export TF_VAR_stand_postgres_user := $(POSTGRES_USER)
infra-up infra-down kind-load: export TF_VAR_stand_postgres_password := $(POSTGRES_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_wallet_postgres_password := $(WALLET_POSTGRES_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_settlement_postgres_password := $(SETTLEMENT_POSTGRES_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_player_postgres_password := $(PLAYER_POSTGRES_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_pgbouncer_stats_password := $(PGBOUNCER_STATS_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_line_redis_password := $(LINE_REDIS_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_line_load_redis_password := $(LINE_LOAD_REDIS_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_bff_redis_password := $(BFF_REDIS_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_admin_redis_password := $(ADMIN_REDIS_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_keycloak_admin_user := $(KEYCLOAK_ADMIN_USER)
infra-up infra-down kind-load: export TF_VAR_keycloak_admin_password := $(KEYCLOAK_ADMIN_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_keycloak_test_user_password := $(KEYCLOAK_TEST_USER_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_keycloak_load_client_secret := $(KEYCLOAK_LOAD_CLIENT_SECRET)
infra-up infra-down kind-load: export TF_VAR_keycloak_bff_admin_client_secret := $(KEYCLOAK_BFF_ADMIN_CLIENT_SECRET)
infra-up infra-down kind-load: export TF_VAR_keycloak_bff_signin_client_secret := $(KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET)
infra-up infra-down kind-load: export TF_VAR_keycloak_bff_staff_client_secret := $(KEYCLOAK_BFF_STAFF_CLIENT_SECRET)
infra-up infra-down kind-load: export TF_VAR_keycloak_player_access_token_lifespan := $(KEYCLOAK_PLAYER_ACCESS_TOKEN_LIFESPAN)
infra-up infra-down kind-load: export TF_VAR_keycloak_player_refresh_idle := $(KEYCLOAK_PLAYER_REFRESH_IDLE)
infra-up infra-down kind-load: export TF_VAR_keycloak_player_refresh_max := $(KEYCLOAK_PLAYER_REFRESH_MAX)
infra-up infra-down kind-load: export TF_VAR_grafana_admin_user := $(GRAFANA_ADMIN_USER)
infra-up infra-down kind-load: export TF_VAR_grafana_admin_password := $(GRAFANA_ADMIN_PASSWORD)
infra-up infra-down kind-load: export TF_VAR_telegram_bot_token := $(TELEGRAM_BOT_TOKEN)
infra-up infra-down kind-load: export TF_VAR_telegram_chat_id := $(TELEGRAM_CHAT_ID)
infra-up infra-down kind-load: export TF_VAR_trace_sampling_decision_wait := $(TRACE_SAMPLING_DECISION_WAIT)
infra-up infra-down kind-load: export TF_VAR_trace_sampling_slow_threshold_ms := $(TRACE_SAMPLING_SLOW_THRESHOLD_MS)
infra-up infra-down kind-load: export TF_VAR_trace_sampling_rest_percent := $(TRACE_SAMPLING_REST_PERCENT)
infra-up infra-down kind-load: export TF_VAR_feed_seed := $(FEED_SEED)
infra-up infra-down kind-load: export TF_VAR_realtime_allowed_origins := $(REALTIME_ALLOWED_ORIGINS)
infra-up infra-down kind-load: export TF_VAR_player_master_key := $(PLAYER_MASTER_KEY)
infra-up infra-down kind-load: export TF_VAR_player_blind_index_key := $(PLAYER_BLIND_INDEX_KEY)
infra-up infra-down kind-load: export TF_VAR_realtime_ticket_key := $(REALTIME_TICKET_KEY)

# Builds the kind stand, and returns 0 only when every layer is applied, kind
# lists the cluster and its node is Ready. In order: the cluster with its
# operators; the images, built and loaded into the node; the data and what
# watches it; the migrations, through the port of PostgreSQL on the host as
# on the compose stand; the topics, users and processes, which run the
# images by their tag.
#
# The provider waits for the node too, but kind only warns when the wait
# runs out and Terraform still succeeds; so the node is asked once more,
# with the kubectl inside it.
#
# First the command refuses what would stop the stand halfway: the compose
# stand running, since the two publish the same ports and share the memory
# of Docker; a port of the stand taken while the cluster does not hold it
# yet; less than INFRA_MIN_FREE_GIB free on the disk of Docker. It refuses
# as well a first layer whose state records a cluster kind does not list (a
# Docker reset removed it): the refresh would fail on the cluster's address,
# and only infra-down clears that state.
#
# Running the command again changes nothing and returns 0.
infra-up: docker-ready $(TERRAFORM_STAMP) $(KIND_STAMP)
	@if [ -n "$$(docker ps --quiet --filter label=com.docker.compose.project=pocketbook)" ]; then \
		echo "infra-up: the compose stand is running: stop it with make down, then run the command again"; \
		exit 1; \
	fi
	@clusters=$$($(KIND) get clusters) || exit 1; \
	if ! printf '%s\n' "$$clusters" | grep -qxF '$(KIND_CLUSTER)'; then \
		recorded=; \
		if [ -f $(INFRA_PLATFORM_LAYER)/terraform.tfstate ]; then \
			recorded=$$($(TERRAFORM) -chdir=$(INFRA_PLATFORM_LAYER) state list) || exit 1; \
		fi; \
		if [ -n "$$recorded" ]; then \
			echo "infra-up: the state of $(INFRA_PLATFORM_LAYER) records a cluster $(KIND_CLUSTER) that kind does not list"; \
			echo "Clear it with make infra-down, then run the command again"; \
			exit 1; \
		fi; \
		for port in $(INFRA_HOST_PORTS); do \
			if nc -z -w 1 127.0.0.1 $$port >/dev/null 2>&1; then \
				echo "infra-up: something already listens on 127.0.0.1:$$port, a port the stand publishes"; \
				exit 1; \
			fi; \
		done; \
	fi
	@$(call docker_disk_check,infra-up)
	@set -e; \
	tag=$$(infra/image-tag.sh); \
	echo "infra-up: $(INFRA_PLATFORM_LAYER)"; \
	$(call infra_apply,$(INFRA_PLATFORM_LAYER)); \
	echo "infra-up: the images $$tag"; \
	$(MAKE) --no-print-directory infra-images INFRA_IMAGE_TAG=$$tag; \
	echo "infra-up: $(INFRA_DATA_LAYER)"; \
	$(call infra_apply,$(INFRA_DATA_LAYER)); \
	$(MAKE) --no-print-directory migrate MIGRATE_STAND=kind; \
	echo "infra-up: $(INFRA_WORKLOADS_LAYER)"; \
	export TF_VAR_image_tag=$$tag; \
	$(call infra_apply,$(INFRA_WORKLOADS_LAYER)); \
	$(infra_prune_images)
	@clusters=$$($(KIND) get clusters) || exit 1; \
	if ! printf '%s\n' "$$clusters" | grep -qxF '$(KIND_CLUSTER)'; then \
		echo "infra-up: kind does not list the cluster $(KIND_CLUSTER)"; \
		exit 1; \
	fi
	docker exec $(KIND_CLUSTER)-control-plane kubectl --kubeconfig=/etc/kubernetes/admin.conf \
		wait --for=condition=Ready node --all --timeout=60s
	@echo "infra-up: the cluster $(KIND_CLUSTER) is up and its node is ready"
	infra/check.sh $(KIND_CLUSTER) $(WEB_PROXY_PORT) $(GRAFANA_PORT) $(PROMETHEUS_PORT) $(ALERTMANAGER_PORT)

# Takes the stand away, the layers in reverse order, and returns 0 only when
# kind no longer lists the cluster; with no cluster there is nothing to
# remove and the command returns 0 as well.
#
# Everything the layers made lives in the cluster, so the command deletes the
# cluster with kind first, then drops what lived in it from the states of
# the layers and destroys the record of the cluster, INFRA_CLUSTER_ADDRESS.
# Taken down resource by resource, the stand would wait on operators removed
# before their own resources: Helm removes the operator of Prometheus
# together with the Prometheus, whose finalizer only that operator lifts.
# `state rm`, apply and destroy keep copies of the state they changed,
# passwords of the stand included, and the copies describe a cluster that is
# gone: the command deletes them.
#
# -refresh=false: the provider cannot read a cluster that is gone and fails
# the refresh, while removing a missing cluster succeeds. A cluster removed
# behind Terraform's back, by a Docker reset, is taken down the same way.
#
# A layer that was never applied has no state file, and one with nothing in
# its state is left alone: infra-up that failed halfway, and a fresh clone,
# are taken down as well. `set -f`: the addresses of the state hold
# brackets, which the shell would take for a pattern. The third layer asks
# for the tag of its images even to destroy them; no image plays a part
# then.
INFRA_CLUSTER_ADDRESS := module.cluster.

infra-down: docker-ready $(TERRAFORM_STAMP) $(KIND_STAMP)
	@clusters=$$($(KIND) get clusters) || exit 1; \
	if printf '%s\n' "$$clusters" | grep -qxF '$(KIND_CLUSTER)'; then \
		$(KIND) delete cluster --name $(KIND_CLUSTER) --kubeconfig $(INFRA_PLATFORM_LAYER)/kubeconfig || exit 1; \
	fi; \
	layers=; \
	for layer in $(INFRA_LAYERS); do layers="$$layer $$layers"; done; \
	export TF_VAR_image_tag=none; \
	set -f; \
	for layer in $$layers; do \
		if [ ! -f "$$layer/terraform.tfstate" ]; then \
			echo "infra-down: $$layer was never applied"; \
			continue; \
		fi; \
		echo "infra-down: $$layer"; \
		$(TERRAFORM) -chdir=$$layer init -input=false || exit 1; \
		resources=$$($(TERRAFORM) -chdir=$$layer state list) || exit 1; \
		inside=$$(printf '%s\n' "$$resources" | grep -vF '$(INFRA_CLUSTER_ADDRESS)'); \
		if [ -n "$$inside" ]; then \
			$(TERRAFORM) -chdir=$$layer state rm $$inside >/dev/null || exit 1; \
		fi; \
		if printf '%s\n' "$$resources" | grep -qF '$(INFRA_CLUSTER_ADDRESS)'; then \
			$(TERRAFORM) -chdir=$$layer destroy -input=false -auto-approve -refresh=false || exit 1; \
		fi; \
		find "$$layer" -maxdepth 1 -name 'terraform.tfstate*.backup' -delete; \
	done
	@clusters=$$($(KIND) get clusters) || exit 1; \
	if printf '%s\n' "$$clusters" | grep -qxF '$(KIND_CLUSTER)'; then \
		echo "infra-down: kind still lists the cluster $(KIND_CLUSTER): the Terraform state has no record of it."; \
		echo "Remove it with: $(KIND) delete cluster --name $(KIND_CLUSTER) --kubeconfig $(INFRA_PLATFORM_LAYER)/kubeconfig"; \
		exit 1; \
	fi
	@echo "infra-down: the cluster $(KIND_CLUSTER) is gone"

# `make kind-load PROFILE=<profile>` loads the kind stand of make infra-up
# through web-proxy and judges the run against the profile of
# load/kind.budgets.json (load/kind): steady holds one rate for long and
# judges memory, goroutines, restarts, alerts and money; limit raises the
# rate of bets step by step to the last step the stand keeps; scale finds
# the limit at each count of wallet-service's replicas, applying the third
# layer again for each, and sets the count back; scenario, with NAME, breaks
# a part of the stand under a load. k6 runs as a Job in the cluster, with
# bets.js; the program reads Prometheus, Alertmanager and the database as
# the account of the stand, POSTGRES_USER of .env at POSTGRES_PORT, whose
# connection string reaches it in the environment, never on a command line. The report goes to
# load/reports/kind-*; the exit code is 0 when the run passed, 1 when it
# failed or could not be made, and 3 when it is void: other programs of
# the host took the cores during it. A run that could not set the stand
# back exits 1, void or not. KIND_BUDGETS runs a profile of another file, a
# short one to try the plumbing.
KIND_BUDGETS ?= load/kind.budgets.json
NAME ?=

kind-load: export STAND_POSTGRES_DSN := postgres://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@127.0.0.1:$(POSTGRES_PORT)/$(POSTGRES_DB)?sslmode=disable
kind-load: docker-ready gen-ready $(TERRAFORM_STAMP)
	@$(call docker_disk_check,kind-load)
	go build -o $(BIN)/kind-load ./load/kind
	$(BIN)/kind-load \
		-profile "$(PROFILE)" \
		-budgets "$(KIND_BUDGETS)" \
		-name "$(NAME)" \
		-cluster $(KIND_CLUSTER) \
		-prometheus "http://127.0.0.1:$(PROMETHEUS_PORT)" \
		-alertmanager "http://127.0.0.1:$(ALERTMANAGER_PORT)" \
		-disk-probe-image $(DISK_PROBE_IMAGE) \
		-terraform $(TERRAFORM) \
		-workloads-layer $(INFRA_WORKLOADS_LAYER)

# ----------------------------------------------------------------- tools ---

$(GOLANGCI_LINT_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	@rm -f $(BIN)/.golangci-lint-*
	@touch $@

$(BUF_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	@rm -f $(BIN)/.buf-*
	@touch $@

# The stamps of protoc-gen-go are removed by `-v*`: a plain `-*` would match
# the stamp of protoc-gen-go-grpc as well.
$(PROTOC_GEN_GO_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	@rm -f $(BIN)/.protoc-gen-go-v*
	@touch $@

$(PROTOC_GEN_GO_GRPC_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	@rm -f $(BIN)/.protoc-gen-go-grpc-*
	@touch $@

$(GOOSE_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION)
	@rm -f $(BIN)/.goose-*
	@touch $@

# With cgo, sqlc compiles the PostgreSQL parser from C and needs a C compiler
# on the machine. Without it, sqlc takes the same parser compiled to
# WebAssembly, and the build needs nothing but Go.
$(SQLC_STAMP):
	CGO_ENABLED=0 GOBIN="$(CURDIR)/$(BIN)" go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)
	@rm -f $(BIN)/.sqlc-*
	@touch $@

$(K6_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install go.k6.io/k6/v2@$(K6_VERSION)
	@rm -f $(BIN)/.k6-*
	@touch $@

$(KIND_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install sigs.k8s.io/kind@$(KIND_VERSION)
	@rm -f $(BIN)/.kind-*
	@touch $@

$(TFLINT_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install github.com/terraform-linters/tflint@$(TFLINT_VERSION)
	@rm -f $(BIN)/.tflint-*
	@touch $@

$(DUPL_STAMP):
	GOBIN="$(CURDIR)/$(BIN)" go install github.com/mibk/dupl@$(DUPL_VERSION)
	@rm -f $(BIN)/.dupl-*
	@touch $@

# Helm, as Terraform: the archive is checked before its binary reaches ./bin.
$(HELM_STAMP):
	@set -e; \
	platform="$$(go env GOHOSTOS)-$$(go env GOHOSTARCH)"; \
	case "$$platform" in \
		darwin-arm64) recorded=$(HELM_SHA256_DARWIN_ARM64) ;; \
		darwin-amd64) recorded=$(HELM_SHA256_DARWIN_AMD64) ;; \
		linux-arm64)  recorded=$(HELM_SHA256_LINUX_ARM64) ;; \
		linux-amd64)  recorded=$(HELM_SHA256_LINUX_AMD64) ;; \
		*) echo "helm: no checksum is recorded for $$platform"; exit 1 ;; \
	esac; \
	url="https://get.helm.sh/helm-$(HELM_VERSION)-$$platform.tar.gz"; \
	tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	echo "helm: downloading $$url"; \
	curl --fail --silent --show-error --location --output "$$tmp/helm.tar.gz" "$$url"; \
	if command -v sha256sum >/dev/null 2>&1; then \
		actual=$$(sha256sum "$$tmp/helm.tar.gz" | cut -d ' ' -f 1); \
	else \
		actual=$$(shasum -a 256 "$$tmp/helm.tar.gz" | cut -d ' ' -f 1); \
	fi; \
	if [ "$$actual" != "$$recorded" ]; then \
		echo "helm: the checksum of the downloaded archive does not match the recorded one"; \
		echo "  recorded in the Makefile: $$recorded"; \
		echo "  downloaded archive:       $$actual"; \
		echo "helm: nothing was installed"; \
		exit 1; \
	fi; \
	tar -xzf "$$tmp/helm.tar.gz" -C "$$tmp" "$$platform/helm"; \
	mkdir -p $(BIN); \
	mv "$$tmp/$$platform/helm" $(HELM); \
	rm -f $(BIN)/.helm-*; \
	touch $@

# promtool, as Helm: out of the archive of Prometheus, once it is checked.
$(PROMTOOL_STAMP):
	@set -e; \
	platform="$$(go env GOHOSTOS)-$$(go env GOHOSTARCH)"; \
	case "$$platform" in \
		darwin-arm64) recorded=$(PROMTOOL_SHA256_DARWIN_ARM64) ;; \
		darwin-amd64) recorded=$(PROMTOOL_SHA256_DARWIN_AMD64) ;; \
		linux-arm64)  recorded=$(PROMTOOL_SHA256_LINUX_ARM64) ;; \
		linux-amd64)  recorded=$(PROMTOOL_SHA256_LINUX_AMD64) ;; \
		*) echo "promtool: no checksum is recorded for $$platform"; exit 1 ;; \
	esac; \
	name="prometheus-$(PROMTOOL_VERSION).$$platform"; \
	url="https://github.com/prometheus/prometheus/releases/download/v$(PROMTOOL_VERSION)/$$name.tar.gz"; \
	tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	echo "promtool: downloading $$url"; \
	curl --fail --silent --show-error --location --output "$$tmp/prometheus.tar.gz" "$$url"; \
	if command -v sha256sum >/dev/null 2>&1; then \
		actual=$$(sha256sum "$$tmp/prometheus.tar.gz" | cut -d ' ' -f 1); \
	else \
		actual=$$(shasum -a 256 "$$tmp/prometheus.tar.gz" | cut -d ' ' -f 1); \
	fi; \
	if [ "$$actual" != "$$recorded" ]; then \
		echo "promtool: the checksum of the downloaded archive does not match the recorded one"; \
		echo "  recorded in the Makefile: $$recorded"; \
		echo "  downloaded archive:       $$actual"; \
		echo "promtool: nothing was installed"; \
		exit 1; \
	fi; \
	tar -xzf "$$tmp/prometheus.tar.gz" -C "$$tmp" "$$name/promtool"; \
	mkdir -p $(BIN); \
	mv "$$tmp/$$name/promtool" $(PROMTOOL); \
	rm -f $(BIN)/.promtool-*; \
	touch $@

# The archive goes to a temporary directory and the binary reaches ./bin only
# after its checksum matched the recorded one.
$(TERRAFORM_STAMP):
	@set -e; \
	platform="$$(go env GOHOSTOS)_$$(go env GOHOSTARCH)"; \
	case "$$platform" in \
		darwin_arm64) recorded=$(TERRAFORM_SHA256_DARWIN_ARM64) ;; \
		darwin_amd64) recorded=$(TERRAFORM_SHA256_DARWIN_AMD64) ;; \
		linux_arm64)  recorded=$(TERRAFORM_SHA256_LINUX_ARM64) ;; \
		linux_amd64)  recorded=$(TERRAFORM_SHA256_LINUX_AMD64) ;; \
		*) echo "terraform: no checksum is recorded for $$platform"; exit 1 ;; \
	esac; \
	url="https://releases.hashicorp.com/terraform/$(TERRAFORM_VERSION)/terraform_$(TERRAFORM_VERSION)_$$platform.zip"; \
	tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	echo "terraform: downloading $$url"; \
	curl --fail --silent --show-error --location --output "$$tmp/terraform.zip" "$$url"; \
	if command -v sha256sum >/dev/null 2>&1; then \
		actual=$$(sha256sum "$$tmp/terraform.zip" | cut -d ' ' -f 1); \
	else \
		actual=$$(shasum -a 256 "$$tmp/terraform.zip" | cut -d ' ' -f 1); \
	fi; \
	if [ "$$actual" != "$$recorded" ]; then \
		echo "terraform: the checksum of the downloaded archive does not match the recorded one"; \
		echo "  recorded in the Makefile: $$recorded"; \
		echo "  downloaded archive:       $$actual"; \
		echo "terraform: nothing was installed"; \
		exit 1; \
	fi; \
	mkdir -p $(BIN); \
	unzip -q -o "$$tmp/terraform.zip" terraform -d $(BIN); \
	rm -f $(BIN)/.terraform-*; \
	touch $@
