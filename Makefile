# Makefile of workflow-execution-service.
#
# Every check CI enforces has a target here, with the flags CI uses (race, coverage, build tags,
# the Go toolchain, package scope), so run these instead of calling `go test`, `golangci-lint` or
# `go-arch-lint` directly. `make help` lists the targets by group; `make check` is the full local
# gate; the pinned tools are installed into .tools/ by `make tools`.
#
# Layout of this file:
#   CONFIGURATION            environment, toolchain, pinned tool versions, paths, coverage floors
#   HELP                     the grouped target list
#   SETUP AND TOOLS          onboarding, tool installation, local infrastructure
#   CODE GENERATION          sqlc and mocks
#   BUILD AND RUN            binaries, migrations, the dev server
#   TESTS                    unit, integration, end-to-end, compatibility, merged coverage
#   COVERAGE                 reports and the per-package gate
#   BLACK-BOX CHECKS         Hurl scenarios and Schemathesis fuzzing against a running stack
#   CODE QUALITY             format, lint, architecture, vulnerabilities
#   CONTRACTS AND GOVERNANCE specs, event schemas, copied documents
#   OBSERVABILITY            metrics standard, alert rules
#   CONTAINERS AND DEPLOY    images, Dockerfile, Helm chart, workflows
#   FULL CHECK AND CLEAN     the aggregate gate and cleanup
#
# Typical flows:
#   first time        make tools && make setup && make docker-up && make migrate && make generate
#   before a push     make check
#   one test package  go test ./internal/core/service/... -run <Name> -race -count=1
#   contract change   make contract-breaking && make contract-check
#   metrics change    make metrics-lint     (make metrics-inventory regenerates the inventory)

# -----------------------------------------------------------------------------
# CONFIGURATION
# -----------------------------------------------------------------------------

# Environment: `.env` is loaded and exported so a target sees DATABASE_URL and friends without
# `source .env`. The test targets clear exactly those keys again (TEST_ENV below).
SHELL := /bin/bash

ifneq ($(wildcard .env),)
  include .env
  export
endif

# Go toolchain
# Every go command runs the Go version go.mod names, whatever Go is installed (CI's setup-go
# reads the same line), so local runs and CI build with one toolchain.
GO_VERSION   := $(shell sed -n 's/^go //p' go.mod)
export GOTOOLCHAIN := go$(GO_VERSION)

# Test environment
# Tests never see the .env values loaded above: they are local run settings, and a test that
# checks a default would otherwise read them. TEST_ENV clears exactly the keys .env defines.
DOTENV_KEYS  := $(if $(wildcard .env),$(shell sed -n 's/^\([A-Za-z_][A-Za-z0-9_]*\)=.*/\1/p' .env))
TEST_ENV     := env $(addprefix -u ,$(DOTENV_KEYS))

# Test timing and generated code
# Per-package test deadline. The Postgres integration package passes Go's 10-minute default
# on a busy machine.
GO_TEST_TIMEOUT ?= 30m

# The sqlc output is gitignored. Test targets depend on this stamp, so the queries are
# regenerated whenever a query, migration or the sqlc config is newer than the last run.
SQLC_OUT     := internal/adapter/outbound/postgres/db
SQLC_STAMP   := $(SQLC_OUT)/.generated
SQLC_INPUTS  := sqlc.yaml $(wildcard db/queries/*.sql db/migrations/*.sql db/sqlc_schema_ref/*)

# Pinned tool versions: `make tools` installs exactly these into .tools/, so every machine and CI
# run the same linters, scanners and generators. Bump one here and run `make tools` again.
SQLC_VERSION         := v1.31.1
OASDIFF_VERSION      := v1.32.1
MOCKGEN_VERSION      := v0.6.0
GOLANGCI_VERSION     := v2.16.0
GOVULNCHECK_VERSION  := v1.11.0
GOARCHLINT_VERSION   := v1.15.0
HADOLINT_VERSION     := v2.12.0
TRIVY_VERSION        := 0.71.2
KUBECONFORM_VERSION  := 0.8.0
ACTIONLINT_VERSION   := v1.7.12

# Container images the testcontainers-based tests start (warm the cache with `make tools-integration`).
# Docker images pulled by integration tests via testcontainers-go.
# Run `make tools-integration` once to warm the local Docker image cache.
TESTCONTAINERS_POSTGRES_IMAGE    := postgres:19.0-alpine@sha256:cac45fb483caee3668946088a1c0532db89d5285c28dbfeac889b4068296e06f
TESTCONTAINERS_FLOCI_IMAGE       := floci/floci:2.6.0-compat
TESTCONTAINERS_VALKEY_IMAGE      := valkey/valkey:9.2-alpine
TESTCONTAINERS_TEMPORAL_IMAGE    := temporalio/temporal:1.10.1

# Paths and build metadata
TOOLS_DIR          := .tools
BIN_DIR            := bin
COVERAGE_DIR       := .coverage
MODULE             := github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service

SQLC               := $(TOOLS_DIR)/sqlc
OASDIFF            := $(TOOLS_DIR)/oasdiff
MOCKGEN            := $(TOOLS_DIR)/mockgen
GOLANGCI           := $(TOOLS_DIR)/golangci-lint
GOVULNCHECK        := $(TOOLS_DIR)/govulncheck
GOARCHLINT         := $(TOOLS_DIR)/go-arch-lint
HADOLINT           := $(TOOLS_DIR)/hadolint
TRIVY              := $(TOOLS_DIR)/trivy
KUBECONFORM        := $(TOOLS_DIR)/kubeconform
ACTIONLINT         := $(TOOLS_DIR)/actionlint
HELM               ?= helm

BUILD_VERSION      ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS            := -X main.version=$(BUILD_VERSION)

# Coverage: where the profiles go, what the gate leaves out, and the per-package floors the gate enforces.
COVER_PROFILE      := $(COVERAGE_DIR)/coverage.out
COVER_HTML         := $(COVERAGE_DIR)/coverage.html
# Exclude generated packages (sqlc db/, mockgen mocks/) and the two
# composition roots with no tests of their own (cmd/server, cmd/worker) from
# the coverage denominator.
COVER_EXCLUDE_PKG  := /postgres/db$$\|/mocks$$\|/obstest$$\|/cmd/server$$\|/cmd/worker$$
COVER_EXCLUDE_FILE := /postgres/db/\|/mocks/\|/obstest/\|/cmd/server/\|/cmd/worker/
COVER_THRESHOLD    := 95
# Per-package floors: packages not listed must meet COVER_THRESHOLD.
# internal/workflow (the Temporal interpreter) sits at ~91.3% isolated
# unit-test coverage — SLA-timer/replay-only paths make the last few points
# expensive to close without a live Temporal test environment. Floored a few
# points under the measured level, not at it. Add an entry here only for a
# package that's genuinely hard to exercise at the global bar, never to
# paper over a gap in new code.
# cmd/connector-worker (~58.9%) holds its dispatch logic, unit-tested, beside
# its composition root (buildDeps, main, the read/reclaim/heartbeat loops,
# the health server), which only `make test-e2e` exercises.
# internal/observability (~92%) keeps the error-wrapping branches of the
# telemetry initialisation, which fail only when a platform library refuses
# its own identity, and the Search Attribute upsert failure.
COVER_PKG_FLOORS   := internal/workflow:88 cmd/connector-worker:55 internal/observability:90

# -----------------------------------------------------------------------------
# HELP
# -----------------------------------------------------------------------------
#
# `make` with no target runs `all`; `make help` lists every target with its description.
# A target is documented by the `## name: description` line above it, and `##@ Group` lines head the groups.
#

.DEFAULT_GOAL := all

##@ Help

.PHONY: help
## help: List the targets by group, the variables you can override and the typical flows
help:
	@printf '\033[1mworkflow-execution-service\033[0m — usage: make <target> [VARIABLE=value]\n'
	@awk '/^##@ /{printf "\n\033[1m%s\033[0m\n", substr($$0,5); next} \
	     /^## [A-Za-z0-9_-]+: /{t=$$2; sub(/:$$/,"",t); d=$$0; sub(/^## [^:]+: /,"",d); printf "  %-28s %s\n", t, d}' $(MAKEFILE_LIST)
	@printf '\n\033[1mVariables you can override\033[0m (make <target> VAR=value, or set it in .env)\n'
	@printf '  %-28s %s\n' \
	  'GO_TEST_TIMEOUT' 'per-package test deadline (default $(GO_TEST_TIMEOUT))' \
	  'DEFINITION_SERVICE_DIR' 'Definition Service checkout for test-compat and blackbox (default ../definition_service)' \
	  'EVENT_CONSUMER_DIR' 'Workflow-Events Consumer checkout for test-compat (default ../event_consumer)' \
	  'DESIGN_DIR' 'design repository checkout for design-sync-check (else GH_TOKEN reads it)' \
	  'CONTRACT_BASE_REF' 'git ref contract-breaking compares against (default origin/main)' \
	  'CONTRACT_SRC_REF / _DIR' 'source ref or checkout for contract-check' \
	  'IMAGE_TAG' 'tag of the images docker-build builds (default $(IMAGE_TAG))' \
	  'GLUE_REGISTRY_NAME' 'registry schema-register and schema-prune act on' \
	  'EXECUTE=true' 'make schema-prune delete instead of report' \
	  'FUZZ_SEED' 'Schemathesis seed (default $(FUZZ_SEED))' \
	  'API_BASE / METRICS_BASE' 'where hurl and the fuzz runs find the stack (default $(API_BASE), $(METRICS_BASE))'
	@printf '\n\033[1mTypical flows\033[0m\n'
	@printf '  %-28s %s\n' \
	  'first time' 'make tools setup docker-up migrate generate' \
	  'before a push' 'make check' \
	  'contract change' 'make contract-breaking contract-check' \
	  'metrics change' 'make metrics-lint (metrics-inventory regenerates the inventory)' \
	  'full stack checks' 'make blackbox (needs hurl, uv and a Definition Service checkout)' \
	  'one package' 'go test ./internal/core/service/... -run <Name> -race -count=1'

# -----------------------------------------------------------------------------
# SETUP AND TOOLS
# -----------------------------------------------------------------------------
#
# First-time onboarding, the pinned dev tooling and the local infrastructure (docker-compose.yml).
# Host ports are offset from definition_service's compose file so both stacks run side by side.
#

##@ Setup and tools

.PHONY: setup install-hooks tools tools-integration docker-up docker-down

## setup: First-time onboarding — copy .env.example → .env and install git hooks
setup:
	@test -f .env || cp .env.example .env
	@$(MAKE) --no-print-directory install-hooks
	@echo "✓ Environment ready (.env) and git hooks installed"

## install-hooks: (Re)install the pre-commit and pre-push hooks — run after .githooks/* changes
install-hooks:
	@mkdir -p .git/hooks
	@for hook in pre-commit pre-push; do \
		cp .githooks/$$hook .git/hooks/$$hook && chmod +x .git/hooks/$$hook; \
	done
	@echo "✓ Installed git hooks (pre-commit, pre-push)"

## tools: Install all dev tooling into .tools/
tools:
	@mkdir -p $(TOOLS_DIR)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install github.com/oasdiff/oasdiff@$(OASDIFF_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install go.uber.org/mock/mockgen@$(MOCKGEN_VERSION)
	@curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/HEAD/install.sh \
		| sh -s -- -b $(PWD)/$(TOOLS_DIR) $(GOLANGCI_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install github.com/fe3dback/go-arch-lint@$(GOARCHLINT_VERSION)
	GOBIN=$(PWD)/$(TOOLS_DIR) go install github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)
	@OS=$$(uname -s); ARCH=$$(uname -m); \
	if [ "$$OS" = "Darwin" ]; then \
	    if command -v brew >/dev/null 2>&1; then \
	        brew install hadolint >/dev/null && cp "$$(brew --prefix)/bin/hadolint" $(TOOLS_DIR)/hadolint; \
	    else \
	        echo "hadolint: brew not found on macOS — install manually: brew install hadolint"; exit 1; \
	    fi; \
	else \
	    curl -sSfLo $(TOOLS_DIR)/hadolint \
	      "https://github.com/hadolint/hadolint/releases/download/$(HADOLINT_VERSION)/hadolint-$$OS-$$ARCH" && \
	    chmod +x $(TOOLS_DIR)/hadolint; \
	fi
	@OS=$$(uname -s); ARCH=$$(uname -m); \
	if [ "$$OS" = "Darwin" ] && [ "$$ARCH" = "arm64" ]; then TRIVY_OS_ARCH="macOS-ARM64"; \
	elif [ "$$OS" = "Darwin" ]; then TRIVY_OS_ARCH="macOS-64bit"; \
	elif [ "$$ARCH" = "aarch64" ] || [ "$$ARCH" = "arm64" ]; then TRIVY_OS_ARCH="Linux-ARM64"; \
	else TRIVY_OS_ARCH="Linux-64bit"; fi; \
	curl -sSfLo /tmp/trivy.tar.gz \
	  "https://github.com/aquasecurity/trivy/releases/download/v$(TRIVY_VERSION)/trivy_$(TRIVY_VERSION)_$$TRIVY_OS_ARCH.tar.gz" && \
	tar -xzf /tmp/trivy.tar.gz -C $(TOOLS_DIR) trivy && rm /tmp/trivy.tar.gz
	@OS=$$(uname -s | tr '[:upper:]' '[:lower:]'); ARCH=$$(uname -m); \
	if [ "$$ARCH" = "aarch64" ]; then ARCH="arm64"; fi; \
	if [ "$$ARCH" = "x86_64" ]; then ARCH="amd64"; fi; \
	curl -sSfLo /tmp/kubeconform.tar.gz \
	  "https://github.com/yannh/kubeconform/releases/download/v$(KUBECONFORM_VERSION)/kubeconform-$$OS-$$ARCH.tar.gz" && \
	tar -xzf /tmp/kubeconform.tar.gz -C $(TOOLS_DIR) kubeconform && rm /tmp/kubeconform.tar.gz
	@echo "✓ tools installed to $(TOOLS_DIR)/"

## tools-integration: Pre-pull Docker images used by integration tests (testcontainers-go)
tools-integration:
	docker pull $(TESTCONTAINERS_POSTGRES_IMAGE)
	docker pull $(TESTCONTAINERS_FLOCI_IMAGE)
	docker pull $(TESTCONTAINERS_VALKEY_IMAGE)
	docker pull $(TESTCONTAINERS_TEMPORAL_IMAGE)
	@echo "✓ Docker images ready for integration tests"

## docker-up: Start local infra (Postgres + Valkey + Floci + PgBouncer + Temporal dev server)
# Host ports are offset from definition_service's docker-compose.yml so both
# stacks can run side by side for local cross-service testing.
docker-up:
	docker compose up -d
	@echo "postgres on :5433, valkey on :6380, floci on :4567 (console :4501), pgbouncer on :6433, temporal on :7233 (UI :8233)"

## docker-down: Stop local infra
docker-down:
	docker compose down

# -----------------------------------------------------------------------------
# CODE GENERATION
# -----------------------------------------------------------------------------
#
# sqlc output (internal/adapter/outbound/postgres/db/) and the GoMock stubs are gitignored. The test targets
# depend on a stamp file, so sqlc reruns by itself whenever a query, a migration or sqlc.yaml changed.
#

##@ Code generation

.PHONY: generate generate-sqlc mock

## generate: Run sqlc (queries → postgres/db/)
generate: generate-sqlc

generate-sqlc:
	@echo "→ sqlc generate"
	$(SQLC) generate
	@touch $(SQLC_STAMP)
	@echo "sqlc output written to $(SQLC_OUT)/"

$(SQLC_STAMP): $(SQLC_INPUTS)
	@$(MAKE) --no-print-directory generate-sqlc

## mock: Regenerate GoMock stubs for all core/port interfaces
mock:
	@mkdir -p internal/core/port/mocks
	$(MOCKGEN) -destination=internal/core/port/mocks/repository.go -package=mocks \
		$(MODULE)/internal/core/port InstanceRepository,TaskRepository,TaskAssignmentRepository
	$(MOCKGEN) -destination=internal/core/port/mocks/outbox.go -package=mocks \
		$(MODULE)/internal/core/port OutboxRepository
	$(MOCKGEN) -destination=internal/core/port/mocks/processed_event.go -package=mocks \
		$(MODULE)/internal/core/port ProcessedEventRepository
	$(MOCKGEN) -destination=internal/core/port/mocks/transactor.go -package=mocks \
		$(MODULE)/internal/core/port Transactor

# -----------------------------------------------------------------------------
# BUILD AND RUN
# -----------------------------------------------------------------------------
#
# The three binaries (cmd/server, cmd/worker, cmd/connector-worker). No binary migrates at boot: run `make migrate`.
#

##@ Build and run

.PHONY: all build migrate dev

## all: Generate the sqlc code and build every binary (the default target)
all: generate build

## build: Compile the server, worker, and connector-worker binaries to bin/
build:
	@mkdir -p $(BIN_DIR)
	go build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/server ./cmd/server
	go build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/worker ./cmd/worker
	go build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/connector-worker ./cmd/connector-worker
	@echo "✓ binaries: $(BIN_DIR)/server, $(BIN_DIR)/worker, $(BIN_DIR)/connector-worker"

## migrate: Apply DB schema migrations (outbox + domain) and exit. Run before the server/worker.
migrate:
	go run ./cmd/server migrate

## dev: Run the server locally (requires .env to be populated).
dev:
	go run ./cmd/server

# -----------------------------------------------------------------------------
# TESTS
# -----------------------------------------------------------------------------
#
# Every test target runs the Go version go.mod names, clears the .env values, regenerates sqlc when needed and gives each
# package GO_TEST_TIMEOUT. Integration, e2e and compat start their own containers with testcontainers-go.
#

##@ Tests

.PHONY: test test-integration test-e2e test-compat merge-coverage test-ci

## test: Run unit tests with race detector and coverage (internal + cmd + test/unit + test/workflow + test/contract)
test: $(SQLC_STAMP)
	@mkdir -p $(COVERAGE_DIR)
	$(TEST_ENV) go test -race -count=1 -timeout $(GO_TEST_TIMEOUT) \
	    -coverpkg=$$(go list ./internal/... ./cmd/... | grep -v '$(COVER_EXCLUDE_PKG)' | tr '\n' ',' | sed 's/,$$//') \
	    -coverprofile=$(COVERAGE_DIR)/unit.out -covermode=atomic \
	    ./internal/... ./cmd/... ./test/unit/... ./test/workflow/... ./test/contract/...
	@grep -v '$(COVER_EXCLUDE_FILE)' $(COVERAGE_DIR)/unit.out > $(COVERAGE_DIR)/unit.out.filtered && mv $(COVERAGE_DIR)/unit.out.filtered $(COVERAGE_DIR)/unit.out
	@go tool cover -func=$(COVERAGE_DIR)/unit.out | awk '/^total:/{print "total:", $$NF}'

## test-integration: Run integration tests — spins up containers via testcontainers-go (no make docker-up needed)
test-integration: $(SQLC_STAMP)
	@mkdir -p $(COVERAGE_DIR)
	$(TEST_ENV) \
	AWS_ACCESS_KEY_ID=test \
	AWS_SECRET_ACCESS_KEY=test \
	AWS_EC2_METADATA_DISABLED=true \
	TESTCONTAINERS_RYUK_DISABLED=true \
	go test -race -count=1 -timeout $(GO_TEST_TIMEOUT) -tags integration \
	    -coverpkg=$$(go list ./internal/... | grep -v '$(COVER_EXCLUDE_PKG)' | tr '\n' ',' | sed 's/,$$//') \
	    -coverprofile=$(COVERAGE_DIR)/integration.out \
	    -covermode=atomic \
	    ./test/integration/... ./cmd/server/... ./cmd/worker/...
	@grep -v '$(COVER_EXCLUDE_FILE)' $(COVERAGE_DIR)/integration.out > $(COVERAGE_DIR)/integration.out.filtered && mv $(COVERAGE_DIR)/integration.out.filtered $(COVERAGE_DIR)/integration.out
	@go tool cover -func=$(COVERAGE_DIR)/integration.out | tail -1

## test-e2e: Run the real instantiate -> dispatch -> complete round trip against live Temporal + Postgres + HTTP, plus cmd/connector-worker's own real dispatch/completion round trip against live Valkey too (needs the Temporal image too — slower than test-integration, kept separate)
test-e2e: $(SQLC_STAMP)
	$(TEST_ENV) \
	AWS_ACCESS_KEY_ID=test \
	AWS_SECRET_ACCESS_KEY=test \
	AWS_EC2_METADATA_DISABLED=true \
	TESTCONTAINERS_RYUK_DISABLED=true \
	go test -race -count=1 -tags e2e -timeout 5m ./test/e2e/... ./cmd/connector-worker/...

## test-compat: Run the Definition Service (DEFINITION_SERVICE_DIR, default ../definition_service), this repository's connector worker and the Workflow-Events Consumer (EVENT_CONSUMER_DIR, default ../event_consumer) as real binaries against this service's real API, worker and stores
test-compat: $(SQLC_STAMP)
	$(TEST_ENV) \
	AWS_EC2_METADATA_DISABLED=true \
	TESTCONTAINERS_RYUK_DISABLED=true \
	DEFINITION_SERVICE_DIR="$(DEFINITION_SERVICE_DIR)" \
	EVENT_CONSUMER_DIR="$(EVENT_CONSUMER_DIR)" \
	go test -count=1 -tags compat -timeout 15m ./test/compat/...

## merge-coverage: Merge unit + integration profiles into coverage.out (max-count-per-block strategy)
merge-coverage:
	@python3 .github/scripts/merge_coverage.py $(COVERAGE_DIR)/unit.out $(COVERAGE_DIR)/integration.out > $(COVER_PROFILE)
	@echo "✓ $(COVER_PROFILE) merged from unit + integration suites"

## test-ci: Run unit + integration suites and merge coverage
test-ci:
	@$(MAKE) -j2 $(if $(filter 3.%,$(MAKE_VERSION)),,--output-sync=target) test test-integration
	@$(MAKE) merge-coverage
	@go tool cover -func=$(COVER_PROFILE) | awk '/^total:/{print "total:", $$NF}'

# -----------------------------------------------------------------------------
# COVERAGE
# -----------------------------------------------------------------------------
#
# Reports read the merged profile `make test-ci` writes. The gate is per package: a package listed in COVER_PKG_FLOORS
# must meet its floor, every other package the global COVER_THRESHOLD.
#

##@ Coverage

.PHONY: cover cover-func cover-gaps cover-html cover-check-pkg cover-check

## cover: Print total coverage from last test run (run 'make test-ci' first)
cover:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	@go tool cover -func=$(COVER_PROFILE) | awk '/^total:/{print "total:", $$NF}'

## cover-func: Print per-function coverage breakdown (run 'make test-ci' first)
cover-func:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	@go tool cover -func=$(COVER_PROFILE)

## cover-gaps: Show uncovered and partially-covered functions (run 'make test-ci' first)
cover-gaps:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	@.github/scripts/uncovered.sh $(COVER_PROFILE)

## cover-html: Open HTML coverage report in the browser (run 'make test-ci' first)
cover-html:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	go tool cover -html=$(COVER_PROFILE) -o $(COVER_HTML)
	@echo "✓ report: $(COVER_HTML)"
	@open $(COVER_HTML) 2>/dev/null || xdg-open $(COVER_HTML) 2>/dev/null || true

## cover-check-pkg: Per-package coverage gate — each package must meet its floor (run 'make test-ci' first)
cover-check-pkg:
	@[ -f $(COVER_PROFILE) ] || { echo "no profile — run 'make test-ci' first"; exit 1; }
	@awk \
	  -v module="$(MODULE)/" \
	  -v floors="$(subst \,,$(COVER_PKG_FLOORS))" \
	  -v global="$(COVER_THRESHOLD)" \
	  'BEGIN { \
	    n=split(floors,pairs," "); \
	    for(i=1;i<=n;i++){split(pairs[i],kv,":");thresh[kv[1]]=kv[2]+0} \
	  } \
	  /^mode:/{next} \
	  { \
	    key=$$1; stmts=$$2+0; count=$$3+0; \
	    blk_stmts[key]=stmts; blk_count[key]+=count; \
	    path=key; sub(/:.*$$/,"",path); sub(module,"",path); sub(/\/[^\/]+$$/,"",path); \
	    blk_pkg[key]=path \
	  } \
	  END { \
	    for(key in blk_stmts){ \
	      pkg=blk_pkg[key]; \
	      tot[pkg]+=blk_stmts[key]; \
	      if(blk_count[key]>0) cov[pkg]+=blk_stmts[key] \
	    } \
	    fail=0; \
	    for(pkg in tot){ \
	      if(tot[pkg]==0)continue; \
	      pct=cov[pkg]*100/tot[pkg]; \
	      floor=(pkg in thresh)?thresh[pkg]:global; \
	      if(pct<floor){printf "✗  %-58s %5.1f%% (need %d%%)\n",pkg,pct,floor; fail=1} \
	      else{printf "✓  %-58s %5.1f%%\n",pkg,pct} \
	    } \
	    exit fail \
	  }' $(COVER_PROFILE)

## cover-check: Per-package coverage gate (runs unit + integration tests automatically)
cover-check: test-ci cover-check-pkg
	@go tool cover -func=$(COVER_PROFILE) | awk '/^total:/{print "total (informational):", $$NF}'
	@echo "✓ coverage ok"

# -----------------------------------------------------------------------------
# BLACK-BOX CHECKS
# -----------------------------------------------------------------------------
#
# Run against the stack .github/scripts/blackbox-stack.sh starts (Execution and Definition infrastructure, the IAM peers from their images, both services).
# `make blackbox` starts it, runs hurl and both fuzz runs, and stops it; the CI test job runs the same. They write data, so
# use throwaway databases (the compose ones are).
#

##@ Black-box checks

.PHONY: blackbox blackbox-up blackbox-down hurl fuzz-api fuzz-internal-api

# Black-box checks against the stack .github/scripts/blackbox-stack.sh starts. `make blackbox` runs all three; the CI test job runs it.
API_BASE        ?= http://localhost:8080
METRICS_BASE    ?= http://localhost:9091
DEFINITION_BASE ?= http://localhost:8082
SCENARIO_TENANT ?= 11111111-1111-4111-8111-111111111111
SCENARIO_USER   ?= 018f2d3c-0000-7000-8000-0000000000a1
SCHEMATHESIS_VERSION := 4.33.2
FUZZ_SEED ?= 1
PUBLIC_HEADERS   := -H 'x-tenant-id: $(SCENARIO_TENANT)' -H 'x-user-id: $(SCENARIO_USER)' \
                    -H 'x-tenant-roles: tenant_admin' -H 'x-plan: enterprise'
INTERNAL_HEADERS := -H 'x-user-id: $(SCENARIO_USER)' -H 'x-tenant-roles: iam-system'
HURL_VARIABLES   := --variable host=$(API_BASE) --variable metrics=$(METRICS_BASE) \
                    --variable definition=$(DEFINITION_BASE) --variable tenant=$(SCENARIO_TENANT) \
                    --variable user=$(SCENARIO_USER)

## blackbox-up: Build and start the stack the black-box checks run against (Execution and Definition infrastructure, the IAM peers from their images, both services)
blackbox-up:
	@.github/scripts/blackbox-stack.sh up

## blackbox-down: Stop the black-box stack
blackbox-down:
	@.github/scripts/blackbox-stack.sh down

## blackbox: Start the stack, run hurl, fuzz-api and fuzz-internal-api against it, stop it (DEFINITION_SERVICE_DIR names the Definition checkout)
blackbox:
	@trap '$(MAKE) --no-print-directory blackbox-down' EXIT; \
	$(MAKE) --no-print-directory blackbox-up && \
	$(MAKE) --no-print-directory hurl && \
	$(MAKE) --no-print-directory fuzz-api && \
	$(MAKE) --no-print-directory fuzz-internal-api

## hurl: Run the Hurl scenarios in test/hurl against the running stack; they write data (needs hurl and python3)
hurl:
	@command -v hurl >/dev/null || { echo "hurl is not installed: brew install hurl"; exit 1; }
	@command -v python3 >/dev/null || { echo "python3 is not installed: brew install python"; exit 1; }
	@mkdir -p $(COVERAGE_DIR)
	@set -ex; run=$$(date +%s); \
	hurl --jobs 1 $(HURL_VARIABLES) --variable run=$$run $(PUBLIC_HEADERS) \
	    --output $(COVERAGE_DIR)/hurl-published.json test/hurl/setup/*.hurl; \
	version_id=$$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["version_id"])' \
	    $(COVERAGE_DIR)/hurl-published.json); \
	hurl --test --jobs 1 $(HURL_VARIABLES) --variable run=$$run --variable version_id=$$version_id \
	    $(PUBLIC_HEADERS) test/hurl/*.hurl; \
	hurl --test --jobs 1 $(HURL_VARIABLES) --variable run=$$run --variable version_id=$$version_id \
	    $(INTERNAL_HEADERS) test/hurl/internal/*.hurl; \
	hurl --test --jobs 1 $(HURL_VARIABLES) --variable run=$$run --variable version_id=$$version_id \
	    test/hurl/auth/*.hurl

## fuzz-api: Fuzz every route of the public spec with Schemathesis against a running local stack; it writes data, so use a throwaway database (needs uv)
fuzz-api:
	@command -v uvx >/dev/null || { echo "uv is not installed: brew install uv"; exit 1; }
	@mkdir -p $(COVERAGE_DIR)/schemathesis
	uvx --from schemathesis==$(SCHEMATHESIS_VERSION) schemathesis run docs/swagger/openapi.yaml \
	    --url $(API_BASE) $(PUBLIC_HEADERS) \
	    --max-examples 20 --workers 1 --seed $(FUZZ_SEED) --generation-deterministic \
	    --phases examples,coverage,fuzzing --report junit --report-dir $(COVERAGE_DIR)/schemathesis

## fuzz-internal-api: Fuzz every route of the internal spec with Schemathesis as the system caller; it writes data, so use a throwaway database (needs uv)
fuzz-internal-api:
	@command -v uvx >/dev/null || { echo "uv is not installed: brew install uv"; exit 1; }
	@mkdir -p $(COVERAGE_DIR)/schemathesis
	uvx --from schemathesis==$(SCHEMATHESIS_VERSION) schemathesis run api/internal-openapi.yaml \
	    --url $(API_BASE) $(INTERNAL_HEADERS) \
	    --max-examples 20 --workers 1 --seed $(FUZZ_SEED) --generation-deterministic \
	    --phases examples,coverage,fuzzing --report junit --report-dir $(COVERAGE_DIR)/schemathesis

# -----------------------------------------------------------------------------
# CODE QUALITY
# -----------------------------------------------------------------------------
#
# Read-only checks fail on a violation; `fix` and `lint-fix` apply the automatic fixes. Lint runs with every test build tag
# (integration, e2e, compat) so tagged test files are linted too.
#

##@ Code quality

.PHONY: tidy fmt-check fix lint lint-fix arch-lint platform-guards vuln

## tidy: Run go mod tidy
tidy:
	go mod tidy

## fmt-check: Verify gofmt formatting (read-only; exits non-zero on violations)
fmt-check:
	@files=$$(gofmt -l cmd/ internal/ test/); if [ -n "$$files" ]; then echo "gofmt violations (run 'make fix'):"; echo "$$files"; exit 1; fi

## fix: Auto-fix formatting (gofmt) and lint issues (golangci-lint --fix)
fix:
	@echo "==> gofmt (auto-fix)"
	gofmt -w cmd/ internal/ test/
	@echo "==> lint (auto-fix)"
	$(GOLANGCI) run --fix --build-tags=integration,e2e,compat ./cmd/... ./internal/... ./test/...
	@echo "✓ formatting and lint fixes applied"

## lint: Run golangci-lint (read-only; exits non-zero on violations)
lint:
	$(GOLANGCI) run --build-tags=integration,e2e,compat ./cmd/... ./internal/... ./test/...

## lint-fix: Run golangci-lint with auto-fix
lint-fix:
	$(GOLANGCI) run --fix --build-tags=integration,e2e,compat ./cmd/... ./internal/... ./test/...

## arch-lint: Enforce Clean Architecture import direction via go-arch-lint
arch-lint:
	$(GOARCHLINT) check --project-path .

## platform-guards: Source scans that keep database access, events and the outbox on the platform libraries (complements the depguard and forbidigo lint rules)
platform-guards:
	@bash .github/scripts/check-database-access.sh
	@bash .github/scripts/check-events-platform.sh
	@bash .github/scripts/check-forbidden-events-bypass.sh
	@bash .github/scripts/check-outbox-access.sh

## vuln: Run govulncheck to detect known vulnerabilities in dependencies
vuln:
	$(GOVULNCHECK) ./...

# -----------------------------------------------------------------------------
# CONTRACTS AND GOVERNANCE
# -----------------------------------------------------------------------------
#
# Specs, event schemas and documents kept in other repositories. Every route and event change is a contract change:
# parity tests and these gates fail when the specs and the code differ.
#

##@ Contracts and governance

.PHONY: contract-check contract-check-test contract-breaking schema-freeze-step-test extract-schemas schema-validate schema-diff schema-register schema-prune design-sync-check design-sync-check-test

## contract-check: Fail if a copied contract in api/contracts differs from its source; the source ref is the same-named branch of the source repo if it exists, else main (CONTRACT_SRC_REF overrides, CONTRACT_SRC_DIR=<checkout> reads it locally)
contract-check:
	@OASDIFF=$(OASDIFF) .github/scripts/contract-check.sh

## contract-check-test: Test the contract-check script against throwaway repositories
contract-check-test:
	@OASDIFF=$(OASDIFF) .github/scripts/contract-check_test.sh

## contract-breaking: Report (never fail on) the breaking changes to api/internal-openapi.yaml against CONTRACT_BASE_REF (default origin/main)
contract-breaking:
	@OASDIFF=$(OASDIFF) .github/scripts/contract-breaking.sh

## schema-freeze-step-test: Run the schema registration workflow's freeze check step under bash -e for every freeze and force combination
schema-freeze-step-test:
	@.github/scripts/schema-freeze-step_test.sh

# platform-schemagov — event-schema governance (extract/validate/diff/register/prune)
# against api/asyncapi.yaml + internal/eventschema/ (LLD §6.8). Structurally
# copied from definition_service's Makefile (iam-user-profile agrees on shape).
SCHEMA_GOV_IMAGE ?= ghcr.io/bcbp-solutions-fzc-llc/platform-schemagov:0.4

## extract-schemas: Derive internal/eventschema/*.json from api/asyncapi.yaml
extract-schemas:
	docker run --rm -v "$(CURDIR)":/workspace "$(SCHEMA_GOV_IMAGE)" extract \
	  --asyncapi   api/asyncapi.yaml \
	  --schema-dir internal/eventschema

## schema-validate: Structural/lifecycle/drift checks against api/asyncapi.yaml + internal/eventschema (no AWS required)
schema-validate: extract-schemas
	docker run --rm -v "$(CURDIR)":/workspace "$(SCHEMA_GOV_IMAGE)" validate \
	  --asyncapi   api/asyncapi.yaml \
	  --schema-dir internal/eventschema

## schema-diff: Diff two JSON Schema files — usage: make schema-diff CURRENT=<current.json> PROPOSED=<proposed.json> [SCHEMA_NAME=<name>]
schema-diff:
	@test -n "$(CURRENT)" && test -n "$(PROPOSED)" || { \
	  echo "Usage: make schema-diff CURRENT=<current.json> PROPOSED=<proposed.json> [SCHEMA_NAME=<name>]"; \
	  exit 1; \
	}
	docker run --rm -v "$(CURDIR)":/workspace "$(SCHEMA_GOV_IMAGE)" diff \
	  --current     "$(CURRENT)" \
	  --proposed    "$(PROPOSED)" \
	  --schema-name "$(or $(SCHEMA_NAME),$(notdir $(basename $(PROPOSED))))"

## schema-register: Register schemas in AWS Glue (requires AWS creds or Floci via AWS_ENDPOINT_URL)
schema-register:
	@test -n "$(GLUE_REGISTRY_NAME)" || { \
	  echo "GLUE_REGISTRY_NAME is not set — add it to .env or pass on the command line"; \
	  exit 1; \
	}
	docker run --rm -v "$(CURDIR)":/workspace \
	  -e AWS_REGION -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_ENDPOINT_URL \
	  "$(SCHEMA_GOV_IMAGE)" register \
	  --registry   "$(GLUE_REGISTRY_NAME)" \
	  --schema-dir internal/eventschema

## schema-prune: Report orphaned Glue schemas (set EXECUTE=true to actually delete)
schema-prune:
	@test -n "$(GLUE_REGISTRY_NAME)" || { \
	  echo "GLUE_REGISTRY_NAME is not set — add it to .env or pass on the command line"; \
	  exit 1; \
	}
	docker run --rm -v "$(CURDIR)":/workspace \
	  -e AWS_REGION -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_ENDPOINT_URL \
	  "$(SCHEMA_GOV_IMAGE)" prune \
	  --registry "$(GLUE_REGISTRY_NAME)" \
	  $(if $(filter true,$(EXECUTE)),--execute,)

## design-sync-check: Fail if a document kept in the design repository too differs (DESIGN_DIR=<checkout> reads it locally, else GH_TOKEN reads Haroon-BCBP/design)
design-sync-check:
	@.github/scripts/design-sync-check.sh

## design-sync-check-test: Test the design-sync-check script against throwaway directories
design-sync-check-test:
	@.github/scripts/design-sync-check_test.sh

# -----------------------------------------------------------------------------
# OBSERVABILITY
# -----------------------------------------------------------------------------
#
# The Enterprise Platform Observability Standard: collector construction and naming, the registry, alert rules and the
# generated inventory (docs/observability/).
#

##@ Observability

.PHONY: alerts-test metrics-lint metrics-inventory

PROMTOOL_IMAGE ?= prom/prometheus:v3.15.0

## alerts-test: Unit-test the alert rules with promtool (a local promtool, else the Prometheus image)
alerts-test:
	@if command -v promtool >/dev/null 2>&1; then promtool test rules deploy/monitoring/app-alerts.test.yml; \
	else docker run --rm --entrypoint promtool -v "$(CURDIR)/deploy/monitoring:/rules:ro" -w /rules \
		$(PROMTOOL_IMAGE) test rules app-alerts.test.yml; fi

## metrics-lint: Observability standard: collector naming, metricslint on a real scrape, alert and doc references, inventory drift
metrics-lint:
	@bash .github/scripts/check-metric-naming.sh
	@bash .github/scripts/metricslint.sh

## metrics-inventory: Regenerate docs/observability/metric-registry.md from the registry and a real scrape
metrics-inventory:
	@METRICS_INVENTORY_WRITE=1 bash .github/scripts/metricslint.sh

# -----------------------------------------------------------------------------
# CONTAINERS AND DEPLOY
# -----------------------------------------------------------------------------
#
# Three images from one multi-stage Dockerfile (server, worker, connector-worker), the chart in deploy/helm and the GitHub
# workflows. Base images are pinned by digest with `make pin-base-images`, never by hand.
#

##@ Containers and deploy

.PHONY: docker-build docker-build-server docker-build-worker docker-build-connector-worker docker-lint docker-trivy docker-check lint-workflows helm-lint pin-base-images

IMAGE_TAG ?= local

## docker-build: Build all three container images (requires GO_PRIVATE_TOKEN in env)
docker-build: docker-build-server docker-build-worker docker-build-connector-worker

## docker-build-server: Build only the cmd/server image (--target server)
docker-build-server:
	docker buildx build \
	  --target server \
	  --secret id=go_private_token,env=GO_PRIVATE_TOKEN \
	  --build-arg BUILD_VERSION=$(IMAGE_TAG) \
	  --load \
	  -t execution-service-server:$(IMAGE_TAG) .

## docker-build-worker: Build only the cmd/worker image (--target worker)
docker-build-worker:
	docker buildx build \
	  --target worker \
	  --secret id=go_private_token,env=GO_PRIVATE_TOKEN \
	  --build-arg BUILD_VERSION=$(IMAGE_TAG) \
	  --load \
	  -t execution-service-worker:$(IMAGE_TAG) .

## docker-build-connector-worker: Build only the cmd/connector-worker image (--target connector-worker)
docker-build-connector-worker:
	docker buildx build \
	  --target connector-worker \
	  --secret id=go_private_token,env=GO_PRIVATE_TOKEN \
	  --build-arg BUILD_VERSION=$(IMAGE_TAG) \
	  --load \
	  -t execution-service-connector-worker:$(IMAGE_TAG) .

## docker-lint: Lint Dockerfile with Hadolint (run 'make tools' to install)
docker-lint:
	$(HADOLINT) --config .hadolint.yaml Dockerfile
	@.github/scripts/dockerfile-credentials-check.sh

## docker-trivy: Scan source and dependencies for HIGH/CRITICAL CVEs (run 'make tools' to install)
docker-trivy:
	$(TRIVY) fs . \
	  --severity HIGH,CRITICAL \
	  --ignore-unfixed \
	  --exit-code 1 \
	  --skip-dirs vendor \
	  --skip-dirs platform-libs

## docker-check: Run Dockerfile lint + dependency CVE scan (no image build required)
docker-check: docker-lint docker-trivy
	@echo "✓ all container checks passed"

## lint-workflows: Lint GitHub Actions workflow YAML (shellcheck of run: steps included)
lint-workflows:
	$(ACTIONLINT)

HELM_LINT_VALUES := --set-string secret.secretValues.DATABASE_URL=placeholder \
	  --set-string secret.secretValues.MIGRATION_DATABASE_URL=placeholder \
	  --set-string secret.secretValues.TEMPORAL_HOST_PORT=placeholder \
	  --set-string secret.secretValues.OUTBOX_RELAY_DATABASE_URL=placeholder \
	  --set-string secret.secretValues.SNS_TOPIC_ARN=placeholder \
	  --set-string secret.secretValues.OPENBAO_TOKEN=placeholder \
	  --set-string secret.secretValues.VALKEY_ADDR=placeholder \
	  --set-string env.eligibilityBaseURL=http://eligibility.invalid \
	  --set-string env.tokenServiceBaseURL=http://token-service.invalid

# The render goes to a file first: piped straight into kubeconform, a failed
# render reached it as empty input and passed.
HELM_CHART ?= deploy/helm
## helm-lint: Lint the Helm chart and validate its rendered manifests against the Kubernetes API schema
helm-lint:
	$(HELM) lint $(HELM_CHART) $(HELM_LINT_VALUES)
	@mkdir -p $(TOOLS_DIR)
	$(HELM) template $(HELM_CHART) $(HELM_LINT_VALUES) > $(TOOLS_DIR)/helm-rendered.yaml
	@for t in serviceaccount secret; do \
		$(HELM) template $(HELM_CHART) $(HELM_LINT_VALUES) -s templates/$$t.yaml | grep -q '"helm.sh/hook-weight": "-10"' \
			|| { echo "helm-lint: templates/$$t.yaml is not a pre-install hook, so the migration job cannot start on a first install"; exit 1; }; \
	done
	$(KUBECONFORM) -strict -skip AuthorizationPolicy,PrometheusRule,ServiceMonitor,PodMonitor $(TOOLS_DIR)/helm-rendered.yaml
	@echo "✓ helm chart valid"

## pin-base-images: Resolve current digests for Dockerfile base images and pin them (writes .docker-digests)
pin-base-images:
	@GOLANG_DIGEST=$$(docker buildx imagetools inspect golang:1.27-alpine | awk '/^Digest:/{print $$2; exit}'); \
	DISTROLESS_DIGEST=$$(docker buildx imagetools inspect gcr.io/distroless/static-debian12:nonroot | awk '/^Digest:/{print $$2; exit}'); \
	sed -E -i.bak "s|^(FROM golang:1\.27-alpine)(@sha256:[0-9a-f]+)?( AS [A-Za-z0-9_-]+)?|\\1@$$GOLANG_DIGEST\\3|" Dockerfile; \
	sed -E -i.bak "s|^(FROM gcr\.io/distroless/static-debian12:nonroot)(@sha256:[0-9a-f]+)?( AS [A-Za-z0-9_-]+)?|\\1@$$DISTROLESS_DIGEST\\3|" Dockerfile; \
	rm -f Dockerfile.bak; \
	printf 'golang:1.27-alpine@%s\ngcr.io/distroless/static-debian12:nonroot@%s\n' "$$GOLANG_DIGEST" "$$DISTROLESS_DIGEST" > .docker-digests; \
	echo "Pinned base images — see .docker-digests"

# -----------------------------------------------------------------------------
# FULL CHECK AND CLEAN
# -----------------------------------------------------------------------------
#
# `check` is the local equivalent of the CI gates: format, lint, vet, architecture, observability, contracts, merged coverage.
#

##@ Full check and clean

.PHONY: check clean

## check: Verify formatting/lint (read-only), run vet, tests, and coverage gate — full local CI pass
check:
	@echo "==> gofmt"
	@$(MAKE) fmt-check
	@echo "==> lint"
	$(GOLANGCI) run --build-tags=integration,e2e,compat ./cmd/... ./internal/... ./test/...
	@echo "==> go vet"
	go vet ./cmd/... ./internal/...
	@echo "==> arch-lint"
	$(MAKE) arch-lint
	@echo "==> platform-guards"
	$(MAKE) platform-guards
	@echo "==> metrics-lint"
	$(MAKE) metrics-lint
	@echo "==> alerts-test"
	$(MAKE) alerts-test
	@echo "==> contract-breaking"
	$(MAKE) contract-breaking
	@echo "==> design-sync-check-test"
	$(MAKE) design-sync-check-test
	@echo "==> contract-check-test"
	$(MAKE) contract-check-test
	@echo "==> schema-freeze-step-test"
	$(MAKE) schema-freeze-step-test
	@echo "==> test-ci (unit + integration, merged coverage gate)"
	$(MAKE) cover-check
	@echo "✓ all checks passed"

## clean: Remove build output, generated files, and coverage reports
clean:
	rm -rf $(BIN_DIR)
	rm -rf $(COVERAGE_DIR)
	rm -rf internal/adapter/outbound/postgres/db/
	rm -rf internal/core/port/mocks/
