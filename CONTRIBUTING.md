# Contributing to workflow-execution-service

This guide covers how to set up, where code goes, how to extend the service, what a change must include, and how it reaches `main` and a release. The architecture is in [ARCHITECTURE.md](ARCHITECTURE.md), the behaviour in the execution LLD ([docs/lld/](docs/lld/)), the repository conventions that tools and reviewers hold you to in [.claude/CLAUDE.md](.claude/CLAUDE.md), and the commands in `make help`.

- [Prerequisites](#prerequisites)
- [Development setup](#development-setup)
- [Project layout](#project-layout)
- [Extending the service](#extending-the-service)
- [Testing requirements](#testing-requirements)
- [Linting](#linting)
- [Guardrails and forbidden patterns](#guardrails-and-forbidden-patterns)
- [Documentation update checklist](#documentation-update-checklist)
- [Branch naming](#branch-naming)
- [Pull request checklist](#pull-request-checklist)
- [Commit style](#commit-style)
- [Releases and deployment](#releases-and-deployment)

---

## Prerequisites

| Tool | Install |
| --- | --- |
| Go 1.27.5 (`go.mod` names the toolchain; the Makefile pins `GOTOOLCHAIN` to it) | [go.dev/dl](https://go.dev/dl) |
| Docker with Compose, for integration tests and local infrastructure | [docs.docker.com](https://docs.docker.com/get-docker/) |
| Private module access | `go env -w GOPRIVATE=github.com/BCBP-SOLUTIONS-FZC-LLC/*` and SSH access to the organisation (`git config --global url."ssh://git@github.com/".insteadOf "https://github.com/"`) |
| The pinned dev tools (sqlc, golangci-lint, go-arch-lint, oasdiff, mockgen, govulncheck, hadolint, trivy, kubeconform, actionlint) | `make tools` installs them into `.tools/` at the versions the Makefile pins |
| `hurl` and `uv`, for the black-box checks | `brew install hurl uv` (only needed for `make blackbox`) |
| `helm`, for `make helm-lint` | `brew install helm` |

## Development setup

```bash
make tools && make setup          # tooling, .env from .env.example, the git hooks
make docker-up && make migrate && make generate
go run ./cmd/server               # API :8080, metrics :9091
go run ./cmd/worker               # health :8081, metrics :8082
go run ./cmd/connector-worker     # health and metrics :8081
make check                        # what CI gates on, locally
```

- `make docker-up` starts Postgres 19 (5433), Valkey 9 (6380), Floci for SNS, SQS and Glue (4567, console 4501), PgBouncer (6433) and a Temporal dev server (7233, UI 8233). The ports are offset so the Definition Service's stack can run beside it.
- `APP_ENV` is required with no default and is one of `local`, `dev`, `test`, `staging`, `prod`; `dev` and `local` are the only relaxed modes. `.env.example` is the annotated reference.
- The sqlc output (`internal/adapter/outbound/postgres/db/`) and the mocks (`internal/core/port/mocks/`) are gitignored. The test targets regenerate sqlc when a query, a migration or `sqlc.yaml` changed; `make mock` regenerates the mocks. A confusing build error under `postgres/db/` is almost always stale generated code: `make clean generate`.
- Two git hooks live in `.githooks/` and `make setup` (or `make install-hooks`, after a hook changes) installs them:
  - **pre-commit** runs `make tidy`, `fmt-check`, `lint`, `arch-lint` and `platform-guards`, so a commit that would fail the quality gate is stopped locally.
  - **pre-push** runs `make docker-trivy`, a Trivy scan of the source and its dependencies for HIGH and CRITICAL CVEs that have a fix, the same check CI runs. It needs `make tools` (the pinned Trivy), not Docker. Skip it once with `SKIP_TRIVY=1 git push` or `git push --no-verify`; a push that only deletes remote refs is skipped on its own.
- `make help` lists every target by group, with the variables you can override.
- Never commit `.env`, a token or a DSN.
- **Claude Code users:** `.claude/settings.json` installs a guard hook that blocks an edit CI would reject (generated code, an edit to a migration already on main, the platform-library rules) and a gofmt hook, and `.claude/agents/` has four read-only reviewers (`invariant-reviewer`, `contract-checker`, `docs-consistency-reviewer`, and `activity-idempotency-reviewer` for Temporal Activity retry safety and workflow determinism) that take a diff file. `.claude/key-files.md` maps the files that carry the critical logic. The hook needs `jq`.

## Project layout

```text
cmd/server, cmd/worker, cmd/connector-worker   composition roots (wiring only, no business logic)
internal/core/domain                           entities, statuses, sentinel errors, event type names; imports nothing
internal/core/port                             interfaces the services need; port/mocks is mockgen output
internal/core/service                          business logic; imports only domain, port, observability
internal/workflow                              the deterministic Temporal workflow function; never imports an adapter
internal/adapter/inbound/http                  Gin router, handlers, middleware
internal/adapter/outbound/                     postgres (sqlc), temporal (Activities), temporalclient, eventbus, glue,
                                               signalrelay, valkey, valkeystream, http (clients), openbao, and the small
                                               logger and pool adapters pglogger, pgpool, temporallogger
internal/observability                         collectors, telemetry init, Temporal interceptors, Search Attributes
internal/config                                environment loading and validation
internal/eventschema                           embedded JSON Schemas of the produced events
db/migrations, db/queries, db/sqlc_schema_ref  schema, sqlc queries, stubs of library-owned tables
api/, docs/swagger/                            internal OpenAPI, AsyncAPI, copied contracts; public OpenAPI
deploy/helm, deploy/monitoring                 chart and Prometheus rules
test/{unit,workflow,contract,integration,e2e,compat,hurl,fixtures,wflclock}
```

Dependency direction is `domain ← port ← service ← adapter`, with `internal/workflow` and `internal/observability` as peer leaves. `.go-arch-lint.yml` enforces it (`make arch-lint`). A peer-leaf component that has its own external (`_test`) test package needs a self-reference in `deps:`.

---

## Extending the service

### Adding a new use case (service method)

1. Add the method to the relevant interface in `internal/core/port/` if it introduces a new repository or outbound capability, then `make mock`.
2. Implement it in `internal/core/service/`. Every write runs through `Transactor.RunInTx` (or `RunInTxWithRetry` for serializable work): the business row, the outbox event and every side effect that must be atomic share **one** transaction.
3. A service call that composes several repository calls in one transaction sets the tenant GUC on the context **before** it opens the transaction (the service package carries its own copy of the wrapper, `withTenantGUC`). A repository call with an explicit `tenantID` sets it only for itself.
4. Do not hold a transaction open across an upstream HTTP call: read the Definition Service, eligibility and Entitlements **before** `RunInTx`.
5. Add unit tests in `test/unit/service/` against the mocks, and integration coverage in `test/integration/postgres/` if the behaviour depends on real SQL or row-level security.

### Adding a new HTTP endpoint

1. Add the handler in `internal/adapter/inbound/http/handler/`. A handler translates between HTTP and a service input and holds no business logic. Bind the body with the strict binder for a public route and the tolerant one for an internal route; validate UUIDs, `limit` and `cursor` as the neighbouring handlers do.
2. Register the route in `internal/adapter/inbound/http/router.go` on the right group (`/api/v1` public, `/api/v1/internal` for the system caller). Wrap a mutating route in `h.Idempotent(...)`.
3. Answer errors through `errResponse` / `writeProblem`; never write a body by hand (see [a new error code](#adding-a-new-error-code)).
4. Update the spec in the same change: `docs/swagger/openapi.yaml` (public) or `api/internal-openapi.yaml` (internal), with the request and response schemas and every status the handler can return. The parity tests in `internal/adapter/inbound/http` and `test/contract` fail when the router and the specs differ.
5. For the internal API run `make contract-breaking`; a breaking change must be agreed with its callers and recorded in the CHANGELOG.
6. Add a Hurl scenario in `test/hurl` when the route is part of a user-visible flow.
7. Update the route tables in `README.md` and the LLD (§5.2) and, for a new route group member, the Helm `AuthorizationPolicy` routes.

### Adding a new error code

1. Add the `ErrCode` constant and its title in `handler/errors.go`, and the sentinel-to-status row in `refusals` (or a `mapErr` case) so the answer is deterministic.
2. A code the shared library does not define becomes an `execution/<slug>` type through `problem.MustType` automatically; a platform code (`BAD_REQUEST`, `UNAUTHORIZED`, …) uses the platform type. Do not add a custom body, serializer or middleware: the problem format belongs to `platform-gincommon`.
3. The detail is a fixed sentence; never put a cause, SQL, a secret or tenant data in it. The wrapped cause is attached with `c.Error` and logged once.
4. Add the code to the `errorCode` description in both specs and to the LLD catalogue (§5.10), and cover it in `test/unit/handler`.

### Adding a new Temporal Activity or changing the workflow

1. An Activity lives in `internal/adapter/outbound/temporal/` and is registered in `cmd/worker`; `internal/workflow` calls it by name and never imports the adapter.
2. Temporal runs Activities at-least-once, so an Activity that inserts a row derives the row id deterministically from stable inputs (`deterministicTaskID`) and looks the row up by that id in the same transaction before inserting. If the same business key can be legitimately revisited within one execution (a gateway back-edge, a force-back), thread the interpreter's visit counter into the id. An audit-only Activity checks for an existing record (`OutboxRepository.ExistsForTask`) before enqueueing. An Activity's `context.Context` is not a real Temporal context in unit tests: do not call `activity.GetInfo` for uniqueness.
3. Pick the retry class (database writes or external reads) deliberately; `ScheduleToCloseTimeout` stays unset.
4. Workflow code is deterministic: no `time.Now()`, `rand`, goroutines outside the SDK, or direct I/O outside an Activity. A change to what a running instance replays needs a versioned code path; discuss it before merging.
5. Add a test in `test/workflow` (the Temporal test environment with the controllable clock in `test/wflclock`) and, for a retry-safety claim, an Activity test that calls it twice.

### Adding a new repository migration

1. Add `NNNNNN_description.up.sql` and `.down.sql` to `db/migrations/`. Numbering is monotonic: never reuse or reorder a number (an environment may have applied it). The embedded filesystem is rebuilt on the next build.
2. Never create `outbox_events`, `outbox_dead_letters` or `processed_events` here: `platform-events` owns them. A service-owned index or policy on one of them is fine; `db/sqlc_schema_ref/` carries a stub purely so sqlc can type-check a query.
3. A new tenant-scoped table enables **and forces** row-level security with a policy that calls the tenant function (`app_tenant_id()` / `rls_check_tenant`), never an inlined `current_setting(...)`, and gets a negative-path test in `test/integration/postgres`.
4. A table that takes optimistic locking has a `record_version` the database owns; every update carries `WHERE id = $1 AND record_version = $2`, and client code never sets it.
5. Write the down migration so it really reverses the up migration, and run `make migrate` against `make docker-up` to prove both apply cleanly.
6. Add the query in `db/queries/*.sql`, run `make generate`, and add the repository method behind a port interface.
7. Add a CHANGELOG entry that names the schema change.

### Adding a new domain event

1. Add the event type name to `internal/core/domain/events.go` and the payload schema to `api/asyncapi.yaml` (a flat, self-contained `<Name>Payload` schema), then `make extract-schemas` to derive `internal/eventschema/*.json`. Commit both.
2. Build it with `events.NewEnvelope` in the service and enqueue it with the outbox **in the same transaction** as the state change; never publish first and commit later. The payload is validated against the embedded schema before it is enqueued, and `outbox.Enqueue` rejects over 240 KB, so an event references rows by id.
3. A dashboard-rendered event carries `recipients` (`{kind, id}`, `kind` of `user` or `department`).
4. The parity tests compare the AsyncAPI messages with the produced and handled event types; `make schema-validate` runs the structural and drift checks.
5. Update the LLD outbound catalogue (§6.4) and the README events section. A consumed event also needs its consumer string, its handler under `/api/v1/internal/events/*` and its dedup claim (see §6.3 of the LLD).

### Adding a new environment variable

1. Read and validate it in `internal/config/config.go` (a default, a unit in the name or a typed helper, and a validation error that names the variable); a binary validates only what it uses.
2. Add it to `.env.example` with a comment on purpose and accepted values.
3. Add it to the README environment table, and to the Helm values or secret (`deploy/helm`) if the chart sets it.
4. Add a test in `internal/config` for the default and for a refused value.

### Adding a new metric or alert

1. Build the collector in `internal/observability` with a `platform-gincommon` constructor (the identity labels, the name and the suffix are validated there). Tier 3 names are `workflow_execution_service_*`; do not invent a `platform_*` or `workflow_*` shared metric: those need registry approval.
2. Never use `*_id`, `email` or `*_ip` as a label.
3. `make metrics-lint` must pass; `make metrics-inventory` regenerates `docs/observability/metric-registry.md`.
4. A new alert goes in `deploy/monitoring/app-alerts.yml` and the Helm `PrometheusRule`, carries a `runbook` annotation that names an entry in `docs/observability/runbooks.md`, and gets a case in `app-alerts.test.yml` (`make alerts-test`).

---

## Testing requirements

| Tier | Location | Docker | Command | Notes |
| --- | --- | --- | --- | --- |
| Unit | `internal/**/_test.go`, `test/unit/` | No | `make test` | Mocks from `port/mocks`, fakes for loggers and caches; runs with the race detector |
| Workflow | `test/workflow/` | No | `make test` | The interpreter under Temporal's test environment; delayed signals never share an instant (`test/wflclock`) |
| Contract | `test/contract/` | No | `make test` | Real router against the specs; the Definition client against its copy |
| Integration | `test/integration/`, `cmd/server`, `cmd/worker` (tag `integration`) | Yes | `make test-integration` | Postgres, Valkey, Floci and Temporal through testcontainers; RLS, repositories, HTTP routes, telemetry |
| End to end | `test/e2e/`, `cmd/connector-worker` (tag `e2e`) | Yes | `make test-e2e` | API, worker and connector worker over HTTP against live stores |
| Compatibility | `test/compat/` (tag `compat`) | Yes | `make test-compat` | The real Definition Service and Workflow-Events Consumer binaries (`DEFINITION_SERVICE_DIR`, `EVENT_CONSUMER_DIR`) |
| Black box | `test/hurl/` and Schemathesis | Yes | `make blackbox` | Throwaway databases only; deterministic fuzzing |

- **A fix starts with a failing test** of the correct behaviour, then the change. A new behaviour is covered in the tier where it lives: SQL and row-level security in the integration tier, a handler's refusals in `test/unit/handler`, a workflow decision in `test/workflow`.
- **Test names read as sentences**: `TestStartInstance_AVersionTheDefinitionServiceDoesNotKnowAnswers404`. Table tests name each case.
- **A refusal test also asserts what did not happen**: the service was not called, nothing was written, the cause is absent from the body.
- **No test sleeps for timing**; use the controllable clock, a channel or a polling wait with a deadline.
- **Tests never read your `.env`**: the Makefile clears its keys. Run `make test`, not a bare `go test`, for anything CI enforces.

### Coverage gate

Coverage is gated per package, not by one flat number: `make cover-check-pkg` enforces the floors in the Makefile's `COVER_PKG_FLOORS`, and a package not listed must clear the global `COVER_THRESHOLD` (95). Generated code, mocks and the two composition roots without tests of their own are left out. Add a package-specific floor only for code that is genuinely hard to exercise at that bar, documented inline in the Makefile; never to paper over a gap in new code. `make cover-gaps` lists the uncovered functions after `make test-ci`.

### Testcontainers note

The integration tiers start their own containers; `make tools-integration` pre-pulls the images so the first run does not wait. The Postgres suite shares one container and gives each test its own copy of a migrated template database. If a run hangs on the first attempt, the images are still downloading.

### PgBouncer protocol note

With `PG_BOUNCER_MODE=true` pgx uses the simple protocol and the tenant GUC is injected transaction-locally. Migrations and the advisory-lock pool need a direct Postgres URL (`MIGRATION_DATABASE_URL`, `LOCK_DATABASE_URL`), never one through the pooler.

---

## Linting

```bash
make lint          # golangci-lint, read-only, every test build tag
make fix           # gofmt and golangci-lint --fix
make arch-lint     # the import graph
make platform-guards  # source scans: database, events and the outbox only through the platform libraries
make metrics-lint  # the observability standard
```

`.golangci.yml` enforces `errcheck`, `staticcheck`, `revive`, `gocritic`, `wrapcheck`, `nolintlint` and others, with `depguard` and `forbidigo` rules that keep the platform libraries the only way to log, measure, trace, reach the database and publish events (see below). Lint runs with the `integration`, `e2e` and `compat` build tags, so tagged test files are linted too. A `//nolint` directive names the linter and explains itself.

- Prefer self-documenting code: clear names, small functions, obvious control flow. Add a comment only when the *why* is genuinely non-obvious (a hidden constraint, a deliberate scope limit, a workaround). Cite written rationale by document and section (for example "execution LLD §2.5"), not by restating it.
- Keep functions and files small and as simple as makes sense.

## Guardrails and forbidden patterns

- **No `replace` directive** in `go.mod`, and **no import from a local path**: always the full `github.com/BCBP-SOLUTIONS-FZC-LLC/...` module path.
- **Logs, metrics and traces go through `platform-gincommon` only.** No `log`, `log/slog`, `zap`; no `otel/sdk`, `otel/exporters` or `otel.SetTracerProvider`; no `prometheus/client_golang` outside `internal/observability`. Every binary calls `observability.InitTelemetry` before it creates a pool or a collector. A dependency that needs its own logger interface gets a small adapter package under `internal/adapter/outbound/` (`pglogger`, `temporallogger`), called from the composition root.
- **Every database connection, setting and operation goes through `platform-pgcommon` only.** No `database/sql`, `lib/pq`, `sqlx`, `pgx/stdlib`, no `pgxpool.New*`, `pgx.Connect*` or `sql.Open`. Every pool's config starts from `pgpool.Base`.
- **Every event type, envelope, outbox and dedup goes through `platform-events` only.** No AWS `sns` or `sqs` SDK, no hand-built envelope, no hand-written SQL that mutates `outbox_events`.
- **Every HTTP error is the shared RFC 9457 problem** from `platform-gincommon`; no service-specific error struct, writer or middleware. Treat every route and event change as a contract change.
- **Never write a session-scoped GUC.** The tenant is bound transaction-locally by the pool's `GUCProvider`; a session `SET` breaks row-level security under PgBouncer.
- **Never bypass row-level security** from application code, and never use the relay role for a tenant request. Only the relay role holds `BYPASSRLS`.
- **One transaction per state change and its event**: no dual writes, no publish-then-commit.
- **Optimistic locking**: every update of a versioned row includes the `record_version` predicate; the database owns the column.
- **`cmd/connector-worker` never imports `go.temporal.io/sdk`**: it reaches the workflow through the API's internal endpoints. A repeated callback is guarded by a status check plus a `SetNX` reservation; do not remove either guard.
- **Prometheus `*Vec` collectors with open-ended labels emit nothing until `WithLabelValues` is called**: pre-initialise label combinations only when every label has a closed, documented vocabulary, and do not assert on zero-value scrape output for the others.
- **No secrets, tokens or DSNs in code, tests, logs or images.** The Dockerfile reads the private-module token as a build secret.
- **Never pin base images by hand**: `make pin-base-images`.
- **`make platform-guards` backs the lint rules with plain source scans** (`.github/scripts/check-database-access.sh`, `check-events-platform.sh`, `check-forbidden-events-bypass.sh`, `check-outbox-access.sh`): no other database driver or direct pool construction, `pgcommon.NewPool` only in the three composition roots, `pgcommon.Config{}` only through `pgpool.Base`, the outbox and inbox packages imported from one place each, no AWS SNS or SQS SDK, no hand-built `events.Envelope`, and no SQL that writes `outbox_events` or touches `processed_events`. When you add a legitimate new call site, update the allow-list in the script and say why in the pull request.
- **Tooling comes from the Makefile**: add a new tool as a pinned version in the Makefile's block and install it through `make tools`, never ad hoc.

---

## Documentation update checklist

When a change touches a contract or a flow, update the matching documents in the same pull request.

| What changed | Update |
| --- | --- |
| HTTP route or its request, response or error | `docs/swagger/openapi.yaml` or `api/internal-openapi.yaml` · the README route tables · LLD §5 · a Hurl scenario |
| Error code | `handler/errors.go` · the `errorCode` description in both specs · LLD §5.10 |
| Produced or consumed event | `api/asyncapi.yaml` · `make extract-schemas` and `internal/eventschema/` · README events · LLD §6 |
| Environment variable | `internal/config` · `.env.example` · README environment table · Helm values or secret |
| Migration or table | the migration pair · `db/queries` · LLD §4 · CHANGELOG |
| Metric, alert or SLO | `internal/observability` · `make metrics-inventory` · `deploy/monitoring` and the Helm rule · `docs/observability/runbooks.md` |
| Request, write or event flow; a new port or client | `ARCHITECTURE.md` (the matching flow, package map or dependency table) |
| A new package, Makefile target or convention | `README.md` and `.claude/CLAUDE.md` |
| Anything a caller or an operator can see | `CHANGELOG.md` `[Unreleased]` |

The LLD is also kept in the design repository. After changing `docs/lld/execution_service.md`, a spec or an event schema, run `make design-sync-check` (`DESIGN_DIR=<checkout>`, or `GH_TOKEN`) and copy the newer file over the older in both repositories. CI does not read that repository, so this check is local.

`.claude/CLAUDE.md` carries guidance only, not code specifics: add to it only when a genuinely new critical rule is needed.

---

## Branch naming

Branch from the latest `main`:

- `feat/<short-topic>`: a new capability
- `fix/<short-topic>`: a bug fix
- `docs/<short-topic>`: documentation only
- `test/<short-topic>`: tests only
- `ci/<short-topic>`: workflows and pipelines
- `chore/<short-topic>`: dependencies, tooling, refactors without a behavioural change

Long-running integration branches are for coordinated multi-service work only; check with the maintainers before targeting anything other than `main`.

## Pull request checklist

Open the pull request as a draft while you iterate, and fill every section of the [template](.github/pull_request_template.md). Before marking it ready:

- [ ] `make check` passes locally. It runs gofmt, lint, vet, arch-lint, metrics-lint, alerts-test, contract-breaking, the script tests and the per-package coverage gate.
- [ ] You ran the targets `make check` does not: `make test-e2e` and `make test-compat` when you touched the flows they cover, `make helm-lint` for the chart, `make lint-workflows` for a workflow, `make vuln` after a dependency change.
- [ ] A new behaviour has a test in the right tier, and a fix has the test that failed first.
- [ ] No data race: the unit and integration targets run with `-race`.
- [ ] Routes, events and error codes are reflected in the specs and `make contract-breaking` reports no break, or each reported break is agreed with its callers and recorded in the CHANGELOG.
- [ ] A new tenant-scoped table is row-level-security forced, has a negative-path test, and workflow code is deterministic and Activities are idempotent.
- [ ] No secret, DSN or session-scoped GUC was introduced.
- [ ] The documentation checklist above is reviewed.
- [ ] `CHANGELOG.md` has an entry under `[Unreleased]`. The `Changelog Check` workflow fails a pull request that touches `internal/`, `api/`, `cmd/` or `deploy/` without one.
- [ ] The **Deployment Notes** of the template name anything an operator must do (a migration, a new required variable, a changed setting), and say if only one of `cmd/server`, `cmd/worker` or `cmd/connector-worker` is affected: they deploy separately.

The repository's code owners (`.github/CODEOWNERS`) review every change. Fix real review findings in new commits; do not force-push over a review in progress.

## Commit style

Use a short imperative subject (72 characters or fewer) in the form `type(scope): subject`, and describe the *why* in the body. Reference the LLD section or invariant when it clarifies the change. Pull requests are squash-merged, and the subject gains the pull request number.

```text
feat(entitlements): count a 404 apart from outages
fix(execution): start-up, lifecycle and force-route defects
fix(ci): the schema and release workflows read the private images they pull
test(workflow): delayed signals never share an instant
ci(release): publish the images and GitHub Release without a cluster
chore(release): 0.1.0
docs: describe the shared problem format in the LLD
```

Types in use: `feat`, `fix`, `test`, `docs`, `ci`, `chore`, `refactor`. The body, when there is one, states the problem, the decision and anything a reviewer should check, and cites the LLD section or invariant where that helps.

---

## Releases and deployment

The service is not deployed to any live environment yet. A release is a Git tag `vMAJOR.MINOR.PATCH` (pre-releases `-rc.N`); [VERSIONING.md](VERSIONING.md) defines what each bump means: MAJOR for a breaking change to a public contract (the two HTTP APIs, the event contract, the DSL version the workers accept), MINOR for a backward-compatible capability, PATCH for a fix, a dependency bump or a documentation correction. Database schema is migrated forward only and is not part of the public contract.

1. Move `[Unreleased]` in `CHANGELOG.md` to a `## [X.Y.Z] — YYYY-MM-DD` heading and merge to `main`.
2. Tag the merged commit (`git tag vX.Y.Z && git push origin vX.Y.Z`). Tags are never cut inside a pull request.
3. The `Release` workflow refuses a tag with no CHANGELOG entry, then builds, signs and pushes the three images (`server`, `worker`, `connector-worker`) and creates the GitHub Release. The post-deploy health gate runs only when the repository variable `DEPLOY_GATE_ENABLED` is `true`.

**On a pull request and on `main`**, `ci.yml` runs code generation, `validate-quality` (format, tidy, lint, vulnerability, metrics, contracts, chart and workflow lint, base-image pins) and `validate-test` (unit and integration with merged coverage, the per-package gate, arch-lint, end to end, compatibility and the black-box checks) and `validate-dependencies` (the OWASP Dependency-Check scan of `go.mod`, failing at CVSS 7; suppressions only in `config/dependency-check-suppressions.xml`), then image builds, a Trivy scan and a smoke test of start-up and `migrate`. `make check` is the closest local predictor of a green run.

**Deploying.** The Helm chart in `deploy/helm` has one Deployment per binary. Run the migration job first: `go run ./cmd/server migrate`, as a pre-install and pre-upgrade hook, on `MIGRATION_DATABASE_URL`. Roll one process back with `kubectl rollout undo deployment/<name>`, not `helm rollback`: Helm's history is release-scoped and would revert every Deployment even when only one process regressed. Tell the platform team when a migration or a breaking contract change ships.
