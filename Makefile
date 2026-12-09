# Commands of the project. CI calls these same targets.
#
# Tools are pinned below, installed into ./bin and called only from there, so
# the owner's machine and CI run the same versions and nothing is installed
# globally. All of them are built with `go install` except Terraform.

# Tool versions: one variable per tool, always an exact release.
GOLANGCI_LINT_VERSION := v2.15.0
BUF_VERSION           := v1.76.0
GOOSE_VERSION         := v3.30.2
K6_VERSION            := v2.4.0
KIND_VERSION          := v0.33.0
TFLINT_VERSION        := v0.66.0
TERRAFORM_VERSION     := 1.17.3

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

BIN := bin

GOLANGCI_LINT := $(BIN)/golangci-lint
BUF           := $(BIN)/buf
GOOSE         := $(BIN)/goose
K6            := $(BIN)/k6
KIND          := $(BIN)/kind
TFLINT        := $(BIN)/tflint
TERRAFORM     := $(BIN)/terraform

# A stamp file carries the version in its name: changing a version above makes
# the stamp a new target, and the tool is installed again.
GOLANGCI_LINT_STAMP := $(BIN)/.golangci-lint-$(GOLANGCI_LINT_VERSION)
BUF_STAMP           := $(BIN)/.buf-$(BUF_VERSION)
GOOSE_STAMP         := $(BIN)/.goose-$(GOOSE_VERSION)
K6_STAMP            := $(BIN)/.k6-$(K6_VERSION)
KIND_STAMP          := $(BIN)/.kind-$(KIND_VERSION)
TFLINT_STAMP        := $(BIN)/.tflint-$(TFLINT_VERSION)
TERRAFORM_STAMP     := $(BIN)/.terraform-$(TERRAFORM_VERSION)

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

# Seconds `make up` waits for the containers to become ready.
UP_TIMEOUT := 300

# Profile of `make load`: smoke or soak.
PROFILE ?= smoke

# The full stand is built in kind by Terraform, layer by layer. So far there
# is the first layer, and in it only the cluster.
INFRA_LAYER := infra/envs/local/01-platform

# Name of the kind cluster: the default of `cluster_name` in the layer. The
# checks of infra-up and infra-down look for the cluster by this name.
KIND_CLUSTER := pocketbook

# Terraform asks its vendor for newer versions on every command and keeps the
# answer in the home directory. The version is pinned here, so it does not.
export CHECKPOINT_DISABLE := 1

.PHONY: test lint proto migrate up down load infra-up infra-down docker-ready gen-ready

# ---------------------------------------------------------------- checks ---

# gen/, the Go code of the contracts, is not in the repository: it is written
# again before anything compiles it. buf.gen.yaml empties gen/ first, so the
# code there is always what the contracts in proto/ say now.
#
# The generation is written here and nowhere else: `make test`, `make lint`
# and `make proto` all start with this step, so the tests that read the
# generated code prove it for all three. The step itself checks nothing and
# needs no branch main.
#
# `make load` builds the service without this step: no service imports a
# generated package yet. The stage that makes one use the contracts adds the
# step there.
gen-ready: $(BUF_STAMP) $(PROTOC_GEN_GO_STAMP) $(PROTOC_GEN_GO_GRPC_STAMP)
	$(BUF) generate

# The tests in proto/ read the generated code and run buf themselves, to
# prove that it rejects a breaking change of a contract.
test: gen-ready $(BUF_STAMP)
	go test -race ./...

# The generated code comes first: the linter loads every package, the tests
# in proto/ among them, and they import it. The linter itself leaves gen/
# alone, because every file there starts with the "Code generated" line.
#
# The second step proves that the import boundaries are guarded: the fixture
# in testdata/boundaries breaks one, and a linter that accepts it guards
# nothing. Exit code 1 of golangci-lint means "issues found"; any other code
# is a failure of the linter itself.
#
# The last four steps check the Terraform code: its format, the layer as a
# whole (`validate` needs the provider, so `init` downloads it first) and the
# tflint rules in every directory under infra/.
lint: gen-ready $(GOLANGCI_LINT_STAMP) $(TERRAFORM_STAMP) $(TFLINT_STAMP)
	$(GOLANGCI_LINT) run ./...
	@out=$$($(GOLANGCI_LINT) run --enable-only depguard ./testdata/boundaries/... 2>&1); code=$$?; \
	if [ $$code -ne 1 ] || ! printf '%s\n' "$$out" | grep -q '(depguard)'; then \
		printf '%s\n' "$$out"; \
		echo "lint: the boundary fixture was not rejected by depguard (exit code $$code)"; \
		exit 1; \
	fi; \
	printf '%s\n' "$$out" | grep '(depguard)'; \
	echo "lint: boundary fixture rejected, as it must be"
	$(TERRAFORM) fmt -check -diff -recursive infra
	$(TERRAFORM) -chdir=$(INFRA_LAYER) init -input=false
	$(TERRAFORM) -chdir=$(INFRA_LAYER) validate
	cd infra && "$(CURDIR)/$(TFLINT)" --recursive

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
# With no such directory the command says so and succeeds without connecting
# to the database: goose itself fails on a missing directory.
migrate: $(GOOSE_STAMP)
	@found=0; \
	for dir in internal/*/migrations; do \
		[ -d "$$dir" ] || continue; \
		found=1; \
		if [ -z "$(POSTGRES_DSN)" ]; then \
			echo "migrate: POSTGRES_DSN is not set"; \
			exit 1; \
		fi; \
		service=$$(basename "$$(dirname "$$dir")"); \
		echo "migrate: service $$service"; \
		$(GOOSE) -dir "$$dir" -table "$$service.goose_db_version" -allow-missing postgres "$(POSTGRES_DSN)" up || exit 1; \
	done; \
	if [ $$found -eq 0 ]; then \
		echo "migrate: no migrations yet (RM-0003)"; \
	fi

# ----------------------------------------------------------------- stand ---

docker-ready:
	@docker info >/dev/null 2>&1 || { \
		echo "the Docker daemon is not running: start Docker and run the command again"; \
		exit 1; \
	}

# Returns 0 only when all nine containers are ready. Eight have a healthcheck
# and compose waits for them; the Collector is asked from the host, because
# its image has no shell to run a check in.
up: docker-ready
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
	@echo "up: the stand is ready"

# Removes the containers, their data and the network of the stand.
down: docker-ready
	$(COMPOSE) down --volumes --remove-orphans

# ------------------------------------------------------------------ load ---

# `make load` is the smoke profile, `make load PROFILE=soak` the soak run.
# Both need the stand (`make up`). The harness starts wallet-service itself,
# drives it with k6, judges the run against load/healthz.budgets.json, writes
# the report to load/reports/ and stops the service. The exit code is
# non-zero when a budget is exceeded.
load: $(K6_STAMP)
	go build -o $(BIN)/wallet ./cmd/wallet
	go build -o $(BIN)/soak ./load/soak
	$(BIN)/soak \
		-profile $(PROFILE) \
		-service $(BIN)/wallet \
		-k6 $(K6) \
		-traces-endpoint "$(OTEL_EXPORTER_OTLP_TRACES_ENDPOINT)" \
		-collector-health "http://127.0.0.1:$(OTELCOL_HEALTH_PORT)/"

# ----------------------------------------------------------------- infra ---

# Creates the kind cluster through Terraform and returns 0 only when kind
# lists the cluster and its node is Ready. The provider waits for the node
# too, but kind only warns when the wait runs out and Terraform still
# succeeds; so the node is asked once more, with the kubectl inside it.
#
# Running the command again changes nothing and returns 0.
infra-up: docker-ready $(TERRAFORM_STAMP) $(KIND_STAMP)
	$(TERRAFORM) -chdir=$(INFRA_LAYER) init -input=false
	$(TERRAFORM) -chdir=$(INFRA_LAYER) apply -input=false -auto-approve
	@clusters=$$($(KIND) get clusters) || exit 1; \
	if ! printf '%s\n' "$$clusters" | grep -qxF '$(KIND_CLUSTER)'; then \
		echo "infra-up: kind does not list the cluster $(KIND_CLUSTER)"; \
		exit 1; \
	fi
	docker exec $(KIND_CLUSTER)-control-plane kubectl --kubeconfig=/etc/kubernetes/admin.conf \
		wait --for=condition=Ready node --all --timeout=60s
	@echo "infra-up: the cluster $(KIND_CLUSTER) is up and its node is ready"

# Removes the cluster and returns 0 only when kind no longer lists it; with no
# cluster there is nothing to remove and the command returns 0 as well.
#
# -refresh=false: the provider cannot read a cluster that was removed behind
# Terraform's back (a Docker reset, for one) and fails the refresh, while
# removing a missing cluster succeeds. Without the refresh the command clears
# the state in that case too.
infra-down: docker-ready $(TERRAFORM_STAMP) $(KIND_STAMP)
	$(TERRAFORM) -chdir=$(INFRA_LAYER) init -input=false
	$(TERRAFORM) -chdir=$(INFRA_LAYER) destroy -input=false -auto-approve -refresh=false
	@clusters=$$($(KIND) get clusters) || exit 1; \
	if printf '%s\n' "$$clusters" | grep -qxF '$(KIND_CLUSTER)'; then \
		echo "infra-down: kind still lists the cluster $(KIND_CLUSTER): the Terraform state has no record of it."; \
		echo "Remove it with: $(KIND) delete cluster --name $(KIND_CLUSTER) --kubeconfig $(INFRA_LAYER)/kubeconfig"; \
		exit 1; \
	fi
	@echo "infra-down: the cluster $(KIND_CLUSTER) is gone"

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
