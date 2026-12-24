# workflow-execution-service

The runtime control plane of the BCBP Workflow Engine: it starts, tracks and drives workflow instances to completion on Temporal, and dispatches tasks to human assignees and connectors.

**Repository:** `github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service`  
**Module:** Go 1.27.5 · private module · three containerised binaries not yet deployed to any live environment

---

## Mental model

The engine has two halves. The Definition Service is the design half: it owns templates and their compiled plans. This service is the runtime half: it reads a compiled plan once per instance and interprets it on Temporal.

```text
Frontend ──REST──► API server ──Temporal──► Worker ──► PostgreSQL (outbox) ──relay──► SNS
                       │                       ▲
                       └── Valkey Stream ──► Connector worker ──internal HTTP──► API server
Definition Service ◄── compiled plan, connector aliases
```

| Binary | What it owns | What it does NOT own |
| --- | --- | --- |
| **API server** (`cmd/server`) | The public and internal HTTP API, the Temporal client, the outbox relay (events to SNS, delegation signals to Temporal), the compiled-plan cache, the RLS-violation exporter and the operational gauges | Interpreting a plan: the worker does |
| **Worker** (`cmd/worker`) | The Temporal workflow function and its Activities, one worker per active tenant task queue | Any business HTTP surface; it serves health and metrics only |
| **Connector worker** (`cmd/connector-worker`) | Consuming connector-typed tasks from a Valkey Stream and running them through `workflow-connectors` | The Temporal SDK: it reports outcomes over the API server's internal HTTP endpoints. It keeps the Drive document registry and send-email intents in PostgreSQL and document references in S3 and Valkey |

| Concern | Owner |
| --- | --- |
| Workflow instances, tasks, assignments, overrides, delegation reroute | This service |
| Compiled plans and the connector alias registry | Definition Service |
| Event consumption from SQS, dedup and forwarding | The shared Workflow-Events Consumer |
| Eligibility, membership, tenant lifecycle, automation principal | IAM and Org & Membership |

**Source of truth for two contracts:** the internal API in [api/internal-openapi.yaml](api/internal-openapi.yaml) and the 18 produced events in [api/asyncapi.yaml](api/asyncapi.yaml).

---

## Why this service exists

A published template can run for days across departments and humans. Keeping the interpreter, the task and assignment state, and the outbound event stream in one service gives a single owner of instance truth: Temporal holds the durable execution, PostgreSQL holds the queryable state, and every state change leaves one transactional outbox row that is published to SNS.

---

## Contents

- [Quick start](#quick-start) and [Local development](#local-development)
- [Project layout](#project-layout) and [Architecture](#architecture)
- [API overview](#api-overview), [Input validation](#input-validation) and [Errors](#errors)
- [Integrating with other services](#integrating-with-other-services)
- [Testing domain events locally](#testing-domain-events-locally)
- [Configuration](#configuration) and [Environment variables](#environment-variables)
- [Cross-service dependencies](#cross-service-dependencies)
- [Docker](#docker), [Deployment](#deployment), [Observability](#observability), [Security](#security)
- [Testing](#testing), [CI](#ci), [Versioning and releases](#versioning-and-releases)
- [Out of scope](#out-of-scope), [Contributing](#contributing) and [See also](#see-also)

## Private Module Access

This service consumes private Go modules from the `github.com/BCBP-SOLUTIONS-FZC-LLC/*` organization (`platform-events/v2`, `platform-pgcommon/v2`, `platform-gincommon/v2`, `workflow-models`, `workflow-connectors`).

```bash
go env -w GOPRIVATE=github.com/BCBP-SOLUTIONS-FZC-LLC/*
git config --global url."ssh://git@github.com/".insteadOf "https://github.com/"
```

CI authenticates with a read-only token held in the repository secrets.

---

## Quick start

```bash
make tools          # pinned dev tooling
make setup          # .env from .env.example, pre-commit and pre-push hooks
make docker-up      # Postgres 19, Valkey 9, Floci (SNS, SQS, Glue), PgBouncer, Temporal dev server
make migrate        # no binary migrates at boot
make generate       # sqlc
go run ./cmd/server
go run ./cmd/worker
go run ./cmd/connector-worker
```

AWS stubs are active by default in `dev` and `local`; any other `APP_ENV` requires the real SNS topic and Glue registry. Temporal's Web UI is at <http://localhost:8233>.

---

## Local development

### Prerequisites

| Tool | Why |
| --- | --- |
| Go 1.27.5 (`go.mod` names the toolchain) | build and test |
| Docker with Compose | Postgres 19, Valkey 9, Floci, PgBouncer and a Temporal dev server |
| Private module access | see [Private Module Access](#private-module-access) |
| `sqlc`, `golangci-lint`, `go-arch-lint`, `oasdiff` and the rest | installed into `.tools/` by `make tools`, at the pinned versions |

### Setup

```bash
make tools                       # pinned dev tooling into .tools/
make setup                       # .env from .env.example, pre-commit and pre-push hooks
make docker-up                   # postgres :5433, valkey :6380, floci :4567 (console :4501), pgbouncer :6433, temporal :7233 (UI :8233)
make migrate                     # go run ./cmd/server migrate — no binary migrates at boot
make generate                    # sqlc output (gitignored; regenerate after a query or migration change)
go run ./cmd/server              # API :8080, metrics :9091
go run ./cmd/worker              # health :8081, metrics :8082
go run ./cmd/connector-worker    # health and metrics :8081 (needs Valkey, OpenBao and a Definition Service)
```

The host ports are deliberately offset from the stock ones so this stack can run beside the Definition Service's. `APP_ENV=dev` (the `.env.example` default) relaxes the required settings and turns the AWS stubs on.

### Common commands

| Command | What it does |
| --- | --- |
| `make dev` | `go run ./cmd/server` |
| `make test` | unit, workflow and contract tests with the race detector and coverage |
| `make test-integration` | Postgres, Valkey and Temporal through testcontainers |
| `make check` | everything CI gates on, locally |
| `make help` | every target with its description |

The [Testing](#testing) section lists the full set; `make help` lists every target by group, with the variables you can override.

### Running a single test

```bash
go test ./internal/core/service/... -run TestStartInstance -race -count=1
go test -tags=integration ./test/integration/postgres/... -run TestW24b -count=1
```

Prefer the Makefile targets for anything CI enforces: they carry the flags (race, coverage, build tags, `GOTOOLCHAIN`).

### Calling the API locally

The API trusts the gateway's identity headers, so locally you send them yourself. Admin operations need `x-tenant-roles` to contain `tenant_admin` or `tenant_owner`.

```bash
TENANT=11111111-1111-4111-8111-111111111111
USER=22222222-2222-4222-8222-222222222222
H=(-H "x-tenant-id: $TENANT" -H "x-user-id: $USER" -H "x-tenant-roles: tenant_admin" -H "Content-Type: application/json")

# Start an instance of a PUBLISHED, valid workflow version (the Definition Service owns it)
curl -s "${H[@]}" -H "Idempotency-Key: $(uuidgen)" -X POST localhost:8080/api/v1/instances \
  -d '{"subject_id":"TND-2026-0042","business_key":"prequalification","workflow_version_id":"<version-uuid>","context_json":{"tender_id":"TND-2026-0042"}}'

# List my tasks, then claim and complete one (record_version comes from the task)
curl -s "${H[@]}" 'localhost:8080/api/v1/tasks?limit=20'
curl -s "${H[@]}" -X POST localhost:8080/api/v1/tasks/<task-id>/claim    -d '{"record_version":1}'
curl -s "${H[@]}" -X POST localhost:8080/api/v1/tasks/<task-id>/complete -d '{"record_version":2}'

# The instance's audit trail (read from the outbox)
curl -s "${H[@]}" localhost:8080/api/v1/instances/<instance-id>/events
```

An internal route takes the system caller instead (`x-tenant-roles: iam-system` and an `x-user-id`):

```bash
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" \
  "localhost:8080/api/v1/internal/workflows/delegate-impact?tenant_id=$TENANT&delegate_user_id=<delegate-uuid>"

# Find the instance a caller started for one of its records, then pause it as the calling service
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" \
  "localhost:8080/api/v1/internal/instances?tenant_id=$TENANT&subject_id=<subject>&business_key=<key>"
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" -X POST localhost:8080/api/v1/internal/instances/<instance-id>/pause \
  -d "{\"tenant_id\":\"$TENANT\",\"record_version\":3,\"reason\":\"stage retry\"}"

# Move the date its relative due dates count from; open tasks get new dates and timers
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" -X POST localhost:8080/api/v1/internal/instances/<instance-id>/base-date \
  -d "{\"tenant_id\":\"$TENANT\",\"record_version\":3,\"base_date\":\"2027-01-15T09:00:00Z\"}"

# A user's open tasks, the same before and after a membership vacate
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" \
  "localhost:8080/api/v1/internal/tasks?tenant_id=$TENANT&assignee_user_id=<user-uuid>&include_vacated=true"

# One task with every assignment, active and ended
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" \
  "localhost:8080/api/v1/internal/tasks/<task-id>?tenant_id=$TENANT"

# Answer a receive step of an instance started with "subject_type":"tender"
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" -X POST \
  "localhost:8080/api/v1/internal/instances/<instance-id>/nodes/finance%2FReceive_Bid/complete" \
  -d "{\"tenant_id\":\"$TENANT\",\"variables\":{\"bid\":\"received\"}}"

# Complete a task of such an instance for the person who decided
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" -X POST localhost:8080/api/v1/internal/tasks/<task-id>/complete \
  -d "{\"tenant_id\":\"$TENANT\",\"completed_by_user_id\":\"<user-uuid>\",\"record_version\":2,\"result_json\":{\"decision\":\"approve\"}}"
```

To exercise the real Definition Service and a full stack, use `make blackbox-up` (see [Black-box checks](#black-box-checks)).

### Developer tools

| Tool | Where |
| --- | --- |
| Temporal Web UI | <http://localhost:8233>: workflow executions, history, Search Attributes (`InstanceStatus`, `TenantId`) |
| Floci UI | <http://localhost:4501>: browse the SNS topic, the SQS queues (with live message counts) and the Glue registry; it does not show message bodies |
| AsyncAPI page | `GET /asyncapi` when `APP_ENV` is `dev` or `local` |
| Metrics | `:9091/metrics` (API), `:8082/metrics` (worker), `:8081/metrics` (connector worker) |
| Hurl scenarios | `test/hurl`, run by `make hurl` against a running stack |
| Schemathesis | `make fuzz-api`, `make fuzz-internal-api` |

## Project layout

```text
cmd/server, cmd/worker, cmd/connector-worker   composition roots
internal/core/{domain,port,service}            entities, interfaces, business logic
internal/workflow                              the Temporal workflow function and Activities
internal/adapter/{inbound,outbound}            HTTP handlers; Postgres, Temporal, Valkey, SNS, OpenBao, HTTP clients
internal/observability                         metrics, telemetry init, Temporal interceptors, search attributes
internal/eventschema                           embedded JSON Schemas of the 18 produced events
internal/config                                environment loading and validation
db/migrations, db/queries                      schema and sqlc queries
api/, docs/swagger/                            internal OpenAPI, AsyncAPI, public OpenAPI
deploy/helm, deploy/monitoring                 chart and Prometheus rules
test/{fixtures,unit,integration,e2e,workflow,contract}
```

## Architecture

Clean Architecture, dependency direction `domain ← port ← service ← adapter`. `internal/workflow` and `internal/observability` are peer leaves: the workflow package never imports an adapter, and the two connect only through registration in `cmd/worker`. `.go-arch-lint.yml` enforces the graph in CI.

Platform libraries and what each owns:

| Library | Owns |
| --- | --- |
| `platform-gincommon` | Logging, tracing, HTTP middleware, every metric constructor, the metrics identity |
| `platform-pgcommon/v2` | The pgx pool, RLS GUC injection, transactions, migrations, `platform_db_*` metrics |
| `platform-events/v2` | The event envelope, the outbox and its relay, the SNS publisher, `platform_library_info` |
| `workflow-models/v2` | The compiled-plan DSL (`pkg/dsl`) and stage enums |
| `workflow-connectors/v2` | The connector implementations the connector worker runs, with the retry decision, document references and send-intent store |

---

## API overview

| Surface | Spec | Callers |
| --- | --- | --- |
| Public REST under `/api/v1` | [docs/swagger/openapi.yaml](docs/swagger/openapi.yaml) | The frontend, through the gateway |
| Internal HTTP under `/api/v1/internal` | [api/internal-openapi.yaml](api/internal-openapi.yaml) | The Definition Service, IAM, the Workflow-Events Consumer, the connector worker, the Tender Service, the Tender Reporting Service; the system caller identity (`x-tenant-roles: iam-system` and an `x-user-id`) required |
| Produced events | [api/asyncapi.yaml](api/asyncapi.yaml) | Subscribers of the `wf-workflow-events` SNS topic |
| Consumed events | the same file | The Workflow-Events Consumer forwards each to `/api/v1/internal/events/{delegation,user-profile,tenant,workflow-task}` |

Tests fail when a router operation is missing from its spec or the reverse, and when the AsyncAPI messages differ from the produced and handled event types. `make design-sync-check` fails when a spec, the LLD or an event schema differs from its copy in the design repository.

Every public request carries the gateway's `x-tenant-id` and `x-user-id` (UUIDs). Optional headers: `x-tenant-roles`, `x-departments`, `x-plan`, `x-feature-flags`, `x-request-id` and `traceparent`. A mutating route accepts an `Idempotency-Key`.

### Public routes (20) — `/api/v1/*`, plus the two probes

| Method and path | Purpose | Success | Notes |
| --- | --- | --- | --- |
| `POST /instances` | Start an instance of a published workflow version | `201` | `subject_id`, `business_key`, `workflow_version_id` required; `context_json`, `override_map`, `base_date` and `subject_type` optional |
| `GET /instances` | List instances | `200` | filters, cursor pagination |
| `GET /instances/{id}` | Instance detail with its tasks | `200` | |
| `GET /instances/{id}/events` | The instance's audit trail | `200` | read from the outbox |
| `POST /instances/{id}/pause`, `/resume` | Pause or resume (admin) | `202` | `record_version` |
| `POST /instances/{id}/cancel` | Graceful cancel (admin) | `202` | `reason`, `record_version` |
| `POST /instances/{id}/terminate` | Hard terminate (admin) | `200` | `reason` |
| `POST /instances/{id}/force-forward` | Skip to a target node (admin) | `202` | `target_node_key`, `record_version` |
| `POST /instances/{id}/force-back` | Regress to the previous completed step (admin) | `202` | `record_version` |
| `POST /instances/{id}/nodes/{node}/override` | Override a node's assignee (admin) | `200` | `new_user_id`, `record_version`; audited in `assignee_overrides` |
| `POST /instances/{id}/nodes/{node}/complete` | An outside party's answer completes a receive task | `202` | `variables` merged into the instance |
| `POST /instances/{id}/nodes/{node}/boundaries/{boundary}/fire` | An outside message fires a message boundary | `202` | |
| `GET /tasks` | List tasks (assignee, department or admin visibility) | `200` | each item carries its active assignments |
| `GET /tasks/{id}` | Task detail | `200` | every assignment the task has had, past ones included |
| `POST /tasks/{id}/claim` | Claim a task assignment | `202` | `record_version` |
| `POST /tasks/{id}/complete` | Complete a task assignment | `202` | signal; `record_version` |
| `POST /tasks/{id}/defer` | Send a task back | `200` | |
| `POST /tasks/{id}/reassign` | Reassign to another user (admin) | `202` | `new_user_id`, `record_version` |
| `GET /workflows/active-by-user` | A user's active assignments (admin, IAM reconciliation) | `200` | |
| `GET /healthz`, `/readyz` | Probes (no identity) | `200` | readiness folds in Postgres, Temporal and cache state |

### Internal routes (21) — `/api/v1/internal/*`, system caller only

| Method and path | Caller | Purpose |
| --- | --- | --- |
| `GET /workflows/{workflow_id}/active-instances` | Definition Service | Count a workflow's unfinished instances (template archive guard) |
| `GET /workflows/delegate-impact` | Org & Membership | Preview the blast radius of a delegation |
| `POST /workflows/reassign-delegate` | Org & Membership | Bulk-reassign a delegate's active assignments |
| `POST /workflows/cancel-by-delegate` | Org & Membership | Bulk-cancel a delegate's active assignments |
| `POST /users/{user_id}/pause-tasks` | Org & Membership | Pause instances holding a removed member's tasks |
| `POST /events/delegation` | Workflow-Events Consumer | `DelegationStarted`, `DelegationEnded` |
| `POST /events/user-profile` | Workflow-Events Consumer | `UserDeleted`, `UserAvailabilityChanged`, `MembershipRevoked` |
| `POST /events/tenant` | Workflow-Events Consumer | `TenantStateChanged`, `TenantMembershipsPurged` |
| `POST /events/workflow-task` | The service itself (event echo) | `WorkflowTaskCreated`: hands a connector task to the connector worker |
| `POST /connector-tasks/{id}/complete` | Connector worker | Resolve a connector task as completed |
| `POST /connector-tasks/{id}/fail` | Connector worker | Resolve a connector task as failed |
| `GET /instances` | Tender Service | List a tenant's instances (`tenant_id` query); `subject_id` with `business_key` finds a Stage's instance |
| `GET /instances/{id}` | Tender Service | Instance detail with its tasks (`tenant_id` query) |
| `POST /instances/{id}/pause`, `/resume` | Tender Service | Pause or resume as the calling service (initiator `service`); a `service` resume lifts only a `service` pause |
| `POST /instances/{id}/cancel` | Tender Service | Graceful cancel as the calling service; `tenant_id`, `reason`, `record_version` in the body |
| `POST /instances/{id}/base-date` | Tender Service | Move the date relative due dates count from |
| `POST /instances/{id}/nodes/{node}/complete`, `/boundaries/{boundary}/fire` | Tender Service | Answer a receive task or message boundary of a `tender` instance |
| `GET /tasks` | Tender Service, Tender Reporting Service | List a tenant's tasks (`tenant_id` query) with their active assignments, and each task's instance `subject_id` and `business_key` (the Tender id and the Stage id) |
| `POST /tasks/{id}/complete` | Tender Service | Complete a task of a `tender` instance for the person who decided |

### Produced events

`WorkflowInstance{Started, Paused, Resumed, Cancelled, Terminated, Degraded, Failed, Finished, ForceRouted}` and `WorkflowTask{Created, Claimed, Completed, Deferred, Reassigned, Superseded, Failed, SlaWarning, SlaBreached}` on the `wf-workflow-events` SNS topic, Glue schema-registry encoded. The 16 events the Dashboard Stream Gateway renders carry `recipients` (`{kind, id}` with `kind` `user` or `department`).

## Input validation

Validation happens in the handlers, before any service call, and a refused request changes nothing.

| Rule | Behaviour |
| --- | --- |
| Public bodies are strict | an unknown field, or a field named in another letter case, is `400 VALIDATION_FAILED` listing them all in `validationErrors` ("is not a known field", nested ones by path, up to twenty) |
| Internal bodies are tolerant | an unknown field is accepted, so a rolling deploy never has a producer refused by a consumer that has not caught up; field names still match exactly, case included |
| Content type | a body that is not `application/json` is `415 UNSUPPORTED_MEDIA_TYPE` |
| Body size | over 10 MB is `413 PAYLOAD_TOO_LARGE` |
| Trailing data | a second JSON value after the first is `400` |
| UUIDs | a value that is not a UUID, in a body, a query or a path, is `400` naming the field with the message "is not valid" (a path parameter is named as one); the all-zero UUID is refused too on the internal active-instances, pause-tasks and delegate-impact calls |
| NUL characters | a NUL (`\u0000`) in any body string, key, query value or path segment is `400`, since the store cannot keep one |
| Pagination | `limit` above 100 is clamped to 100; zero, negative or non-numeric is `400`; a `cursor` is a token the previous page returned, anything else is `400` |
| Optimistic lock | `record_version` is required on a state change; a stale one is `409 RECORD_VERSION_CONFLICT` |

### Notable validation rules

- `subject_id` and `business_key` are 2 to 64 characters; the pair must be unique among the tenant's instances that are not `COMPLETED`, `TERMINATED` or `FAILED` (`409 DUPLICATE_BUSINESS_KEY`).
- `workflow_version_id` must name a published, valid version (`409 VERSION_NOT_PUBLISHED`, `409 VERSION_INVALID`, `404 VERSION_NOT_FOUND`).
- `target_node_key` of a force-forward is bounded to 255 characters; a target that does not exist or cannot be reached is `409 TARGET_NODE_NOT_FOUND`.
- A `reason` (cancel, terminate, node override) must contain a non-whitespace character.
- `context_json` must be a JSON object and is immutable after creation.
- `base_date` is an RFC 3339 date-time and `subject_type` is `tender` or absent; a repeated start with another value of either is `409 DUPLICATE_BUSINESS_KEY`.
- An `override_map` or a node's default assignee that no longer satisfies the node's eligibility (department and level) is `422 ASSIGNEE_INELIGIBLE` or `422 OVERRIDE_MAP_INVALID`; the failing nodes are listed in `validationErrors`.
- A start for a tenant whose recorded status is in `START_REFUSED_STATUSES` (default `suspended`, `trial_expired`, `cancelled`; always `offboarded`) is `409 TENANT_NOT_ACTIVE` before anything is read or written.

## Errors

Every HTTP error is an RFC 9457 problem (`application/problem+json`) written by `platform-gincommon` v2:

```json
{
  "type": "https://errors.company.com/execution/record-version-conflict",
  "title": "Record Version Conflict",
  "status": 409,
  "detail": "task record_version mismatch; refresh and retry",
  "instance": "/api/v1/tasks/3fa85f64-5717-4562-b3fc-2c963f66afa6/claim",
  "traceId": "4bf92f3577b34da6a3ce929d0e0e4736",
  "errorCode": "RECORD_VERSION_CONFLICT",
  "tenantId": "11111111-1111-4111-8111-111111111111",
  "timestamp": "2026-12-02T09:30:00Z"
}
```

- `errorCode` is the stable machine-readable code, one per business rule; branch on it, never on `detail`.
- Codes the library defines (`BAD_REQUEST`, `VALIDATION_FAILED`, `UNAUTHORIZED`, `FORBIDDEN`, `NOT_FOUND`, `ROUTE_NOT_FOUND`, `METHOD_NOT_ALLOWED`, `PAYLOAD_TOO_LARGE`, `UNSUPPORTED_MEDIA_TYPE`, `INTERNAL_ERROR`) use `https://errors.company.com/platform/<slug>`; this service's own use `https://errors.company.com/execution/<slug>`. The codes and their titles are constants in `internal/adapter/inbound/http/handler/codes.go`.
- A request body that cannot be read or fails validation is `400 VALIDATION_FAILED`, written by the library's binding error: its fixed detail (`The request body is not valid JSON.`, `The request body is empty.`, and on a public route `The request body must be an object.`) or its fixed message per field (`is required`, `must be at most 500 characters`, `must be a string`, `is not a known field`).
- `validationErrors` (`{field, message}`) names every offending field or node on a validation failure.
- The `ProblemDetails` and `ValidationError` schemas of both OpenAPI documents are platform-gincommon's own copy; a contract test fails when they differ.
- `traceId` equals `X-Trace-ID` when the request carried a `traceparent`, otherwise the request id; the request id is the `X-Request-ID` response header only. Quote both when reporting a failure.
- A `500` has no `detail`; a wrapped cause never reaches a body and is logged once with the request id, trace id, route and status.
- An unrouted path is `404 ROUTE_NOT_FOUND`, and a method the path does not serve is `405 METHOD_NOT_ALLOWED` with an `Allow` header; a trailing-slash variant is never redirected.

The full catalogue of codes, with status and meaning, is in the LLD (§5.10).

## Integrating with other services

### 1. Prerequisites

- A **published, valid workflow version** in the Definition Service. This service never authors or validates a template.
- The gateway headers on every public call: `x-tenant-id`, `x-user-id`, and `x-tenant-roles` for an admin operation.
- For an event consumer: access to the `wf-workflow-events` SNS topic and the Glue schema registry named by `GLUE_REGISTRY_NAME`.

### 2. Starting an instance

`POST /api/v1/instances` with `subject_id`, `business_key` and `workflow_version_id`. The answer is `201` with the instance and its `record_version`. The instance runs on Temporal from that point; poll `GET /instances/{id}` or subscribe to `WorkflowInstance*` and `WorkflowTask*` events instead of waiting on the call. A start is answered `503 UPSTREAM_UNAVAILABLE` with no instance created when the Definition Service or Temporal cannot serve it, and is safe to retry with the same `Idempotency-Key`.

### 3. Acting on tasks

1. `GET /tasks` lists the caller's tasks; each carries a `record_version`.
2. `POST /tasks/{id}/claim`, then `POST /tasks/{id}/complete` (or `defer`) with that `record_version`.
3. `complete`, `pause`, `resume`, `cancel`, `force-*` and reassignment are **signals**: the answer is `202` and the state change lands a moment later. Read the task or the instance again, or wait for the event.
4. A task whose `record_version` moved on is `409 RECORD_VERSION_CONFLICT`: re-read and retry.

### 4. Admin operations

Pause, resume, cancel, terminate, force-forward, force-back, node override and reassign require `tenant_admin` or `tenant_owner`. All but terminate also admit `tender_admin` on an instance started with `subject_type` `tender`. Such an instance is started and acted on through the Tender Service only (`TENDER_CALLERS`, told by `X-Forwarded-Client-Cert`); any other caller gets `403`. Each is audited (the outbox, plus `assignee_overrides` for a node override). `DEGRADED` instances (a failed parallel branch) are resolved with force-forward or force-back.

### 5. Outside answers

A workflow can wait for an outside party. Answer with `POST /instances/{id}/nodes/{node}/complete` (or the boundary `fire` route) and a `variables` object; it is merged into the instance's variables and the workflow continues. A gateway right after the receive task reads those variables as its result. An answer sent before the instance waits there is refused `409 NOT_WAITING`. The Tender Service sends the same answers for its own instances on the internal routes.

### 6. Delegation and membership (Org & Membership)

Org & Membership calls `delegate-impact` before a removal or delegation change, and `reassign-delegate`, `cancel-by-delegate` and `users/{id}/pause-tasks` to move or stop work. Delegation reroute is driven by `DelegationStarted` and `DelegationEnded` through the events consumer; the reroute target is p99 ≤ 4 s from envelope time to commit.

### 7. Subscribing to events

Subscribe a queue to the `wf-workflow-events` topic with a filter policy on the message attributes `EventType`, `TenantID`, `Source`, `EventID` and `Subject`. Messages are Glue schema-registry encoded; the schemas are in [api/asyncapi.yaml](api/asyncapi.yaml) and `internal/eventschema`. Delivery is at-least-once: deduplicate on the envelope `id` (`processed_events` with a `(event_id, consumer)` key is the platform's pattern).

### 8. Handling errors

| Status | Meaning | What to do |
| --- | --- | --- |
| `400`, `413`, `415`, `422` | the request is wrong | fix it; do not retry unchanged |
| `401`, `403` | identity or role | check the gateway headers and roles |
| `404` | the resource does not exist for this tenant | check the id and the tenant |
| `409` | state or version conflict | re-read, then retry with the new `record_version` |
| `503 UPSTREAM_UNAVAILABLE` | a dependency (Temporal, Definition Service, IAM, Token Service) could not serve it | retry with backoff and the same `Idempotency-Key` |
| `500` | a defect | report the `traceId` |

### 9. Idempotency and retries

Send an `Idempotency-Key` on every mutating call. The first answer is stored for `IDEMPOTENCY_TTL` (24 h); a repeat returns it, and the same key with a different body is `409 IDEMPOTENCY_KEY_REPLAY`. Valkey outages fail open: the write proceeds and its own guards (`record_version`, status checks) still hold.

### 10. Background reconcilers you may observe

| Loop | Effect |
| --- | --- |
| Outbox relay | publishes events, and delivers `WorkflowSignalPending` records to Temporal |
| Delegation, out-of-office, tenant-lifecycle and user safety-net reconcilers | re-drive state an event may have missed, so a lost delivery converges |
| Queue topology poller (worker) | starts a Temporal worker for every newly registered tenant task queue |
| Retention sweep | prunes published outbox rows, `processed_events` and RLS-violation rows |
| Tenant purger | deletes an offboarded tenant's history after `TENANT_HISTORY_RETENTION` |
| RLS-violation exporter and operational gauge sampler | feed the metrics |

## Testing domain events locally

### How the pipeline works

```text
service transaction ──► outbox_events ──► outbox relay (API process) ──► SNS wf-workflow-events ──► subscribers
                                                   └── WorkflowSignalPending ──► Temporal signal
```

Every state change writes its event into `outbox_events` in the same transaction; the relay publishes it. With `AWS_USE_STUB=true` (the default in `dev` and `local`) the publisher is a stub, so nothing leaves the process but the outbox rows are written and marked published.

### Step 1 — Start infrastructure

```bash
make docker-up && make migrate && go run ./cmd/server
```

### Step 2 — Publishing through Floci (optional)

Floci is an open-source AWS emulator that includes SNS, SQS and the Glue Schema Registry, so the real event wire format runs locally. On start, `scripts/init-floci.sh` creates the `wf-workflow-events` topic, the `wf-workflow-events` Glue registry and the 18 produced event schemas from `internal/eventschema`; the compose healthcheck waits until the last one exists. To publish through it:

```bash
export AWS_USE_STUB=false AWS_ENDPOINT_URL=http://localhost:4567 AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
export SNS_TOPIC_ARN=arn:aws:sns:us-east-1:000000000000:wf-workflow-events GLUE_REGISTRY_NAME=wf-workflow-events
# a queue to read what is published
aws --endpoint-url $AWS_ENDPOINT_URL sqs create-queue --queue-name wf-events-probe
aws --endpoint-url $AWS_ENDPOINT_URL sns subscribe --topic-arn $SNS_TOPIC_ARN --protocol sqs \
  --notification-endpoint arn:aws:sqs:us-east-1:000000000000:wf-events-probe
```

Restart the API. Floci treats a region as an isolation boundary, so keep every call in `us-east-1`. Floci rewrites the host in the queue URLs it returns to `floci` (so the console can reach them), so pass the queue URL to the CLI as `http://localhost:4567/000000000000/<queue>` yourself. To see the message count of the probe queue and what the topic fans out to, open the Floci UI (<http://localhost:4501>). Without this step the default stub publisher keeps the outbox rows and publishes nothing.

### Step 3 — Trigger an event and inspect the outbox

```bash
# start an instance (see "Calling the API locally"), then:
docker exec wf-execution-postgres psql -U wfexec -d workflow_execution -c \
  "SELECT event_type, tenant_id, published_at, attempts, last_error FROM outbox_events ORDER BY created_at DESC LIMIT 10;"
docker exec wf-execution-postgres psql -U wfexec -d workflow_execution -c "SELECT * FROM outbox_dead_letters LIMIT 5;"
# with Floci and a subscribed queue (step 2):
aws --endpoint-url http://localhost:4567 sqs receive-message --queue-url http://localhost:4567/000000000000/wf-events-probe
```

The `outbox_events` table is created by `platform-events`; the `payload` column holds the whole envelope, and the business fields are under its `data` key.

### Step 4 — Send an event in

The inbound routes take the platform envelope directly, as the system caller:

```bash
curl -s -H "x-tenant-roles: iam-system" -H "x-user-id: $USER" -H "Content-Type: application/json" \
  -X POST localhost:8080/api/v1/internal/events/tenant -d @tenant-state-changed.json
```

The same event id is applied once: a second delivery is answered `200` and applies nothing.

### Troubleshooting events

| Symptom | Likely cause |
| --- | --- |
| Rows in `outbox_events` with `published_at IS NULL` that keep growing | the relay is not running (an exited relay ends the API process), or SNS is unreachable: check `platform_outbox_oldest_pending_age_seconds` and the relay logs |
| Rows in `outbox_dead_letters` | a record exhausted its attempts; list and reprocess them through the runner's operations |
| `503 UPSTREAM_UNAVAILABLE` on an inbound event | the dedup claim could not be recorded; the sender retries |
| The relay sees zero rows | `OUTBOX_RELAY_DATABASE_URL` is the RLS-enforced application role; it must bypass row-level security |
| An event is rejected before enqueue | its payload fails the embedded JSON Schema (fail-closed) |

## Configuration

`ENTITLEMENTS_BASE_URL` is optional in every environment: when set, an instance start asks Entitlements whether the tenant holds the `dedicated_workflow_queue` grant and chooses the tenant's own task queue from the answer (cache `ENTITLEMENTS_CACHE_TTL`, last answer kept up to `ENTITLEMENTS_FRESHNESS_BOUND`, read bounded by `ENTITLEMENTS_CLIENT_TIMEOUT`); when it is empty, or the grant cannot be read, the queue registry decides.

`.env.example` lists every variable, including the ones with a product decision behind them: `START_REFUSED_STATUSES` (tenant statuses whose instance starts are refused: `suspended`, `trial_expired` and `cancelled` by default), the tenant purge settings (`TENANT_PURGE_ENABLED`, `TENANT_HISTORY_RETENTION`), `WORKFLOW_CACHE_SIZE` (sizing) and `LOCK_DATABASE_URL`; the chart also sets `GOMEMLIMIT` per process. `APP_ENV` is required and has no default: each binary, and `server migrate`, refuses to start when it is unset, empty or not one of `local`, `dev`, `test`, `staging`, `prod`; outside `dev` and `local` each binary refuses to start without the settings it needs:

| Binary | Required outside dev |
| --- | --- |
| API server | `DATABASE_URL`, `OUTBOX_RELAY_DATABASE_URL` (its role must bypass row-level security), `VALKEY_ADDR`, `TEMPORAL_HOST_PORT`, `TEMPORAL_NAMESPACE`, `DEFINITION_SERVICE_URL`, `ELIGIBILITY_BASE_URL`, `TOKEN_SERVICE_BASE_URL`, `SNS_TOPIC_ARN`, `GLUE_REGISTRY_NAME`, `AWS_USE_STUB=false`, `LOCK_DATABASE_URL` when `PG_BOUNCER_MODE` is true; `TOKEN_SERVICE_BASE_URL` in every environment |
| Worker | `DATABASE_URL`, `TEMPORAL_HOST_PORT`, `TEMPORAL_NAMESPACE`, `DEFINITION_SERVICE_URL` |
| Connector worker | `DATABASE_URL`, `VALKEY_ADDR`, `DEFINITION_SERVICE_URL`, `EXECUTION_SERVICE_INTERNAL_ADDR`, `OPENBAO_TOKEN`, `CONNECTOR_DOCS_BUCKET`; `OPENBAO_ADDR` and `EXECUTION_SERVICE_INTERNAL_ADDR` in every environment, dev included |

`TEMPORAL_TLS_CERT_PATH` and `TEMPORAL_TLS_KEY_PATH` are set together or not at all; with both, the API and worker present that client certificate to Temporal. `SHUTDOWN_DRAIN_DELAY` (default 5s, below 15s) is how long the API answers `/readyz` 503 before closing its listener on SIGTERM. `GLUE_SCHEMA_MAX_STALENESS` (default 1h) bounds how long the last known event schema id is served while the schema registry is unreachable.

Every binary also refuses to start on a zero or negative timeout, interval, retention, schema cache TTL or connector pool size, a `DEFINITION_SERVICE_URL` that is not an absolute http or https URL, a `NaN` trace sampling ratio, two equal listen ports, or a `.env` file it cannot parse; the error names the variable.

---

## Environment variables

Defaults are the values in `internal/config`; `.env.example` is the annotated reference. "All" means every binary reads it.

| Variable | Default | Used by | Purpose |
| --- | --- | --- | --- |
| `APP_ENV` | — (required) | all | `local`, `dev`, `test`, `staging`, `prod`; `dev` and `local` are the only relaxed modes |
| `BUILD_VERSION` | `dev` | all | the `version` label of `platform_build_info` |
| `HTTP_PORT` / `METRICS_PORT` | `8080` / `9091` | API | listeners |
| `WORKER_HEALTH_PORT` / `WORKER_METRICS_PORT` | `8081` / `8082` | worker | listeners |
| `SHUTDOWN_DRAIN_DELAY` | `5s` | API | how long `/readyz` answers 503 before the listener closes on SIGTERM (below 15 s) |
| `OTEL_SERVICE_NAME` | `workflow-execution-service` | all | tracing identity |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER`, `OTEL_EXPORTER_OTLP_INSECURE`, `OTEL_TRACES_SAMPLER_RATIO` | empty (export off), insecure | all | trace export |
| `DATABASE_URL` | — | all | application role (row-level security applies) |
| `PG_MAX_CONNS` / `PG_MIN_CONNS` | `10` / `2` | all | pool size |
| `PG_BOUNCER_MODE` | `false` | all | simple protocol and transaction-local GUCs behind PgBouncer |
| `PG_SLOW_QUERY_THRESHOLD_MS` | `200` | all | slow-query log threshold |
| `MIGRATION_DATABASE_URL` | — | `migrate` | DDL role, direct to Postgres (required when `PG_BOUNCER_MODE` is true) |
| `OUTBOX_RELAY_DATABASE_URL` | — | API, connector worker | a role that bypasses row-level security; required outside dev |
| `LOCK_DATABASE_URL` | — | API | direct connection for session advisory locks; required outside dev when `PG_BOUNCER_MODE` is true |
| `VALKEY_ADDR` / `VALKEY_PASSWORD` | `localhost:6379` / — | API, connector worker | idempotency, plan cache, connector stream |
| `VALKEY_DIAL_TIMEOUT` / `_READ_TIMEOUT` / `_WRITE_TIMEOUT` | `2s` / `1s` / `1s` | API, connector worker | |
| `IDEMPOTENCY_TTL` | `24h` | API | stored answers for an `Idempotency-Key` |
| `TEMPORAL_HOST_PORT` / `TEMPORAL_NAMESPACE` | `localhost:7233` / `default` (dev) | API, worker | required outside dev |
| `TEMPORAL_TASK_QUEUE` | `wf-queue-default` | API, worker | the shared default queue |
| `TEMPORAL_TLS_CERT_PATH` / `_KEY_PATH` | — | API, worker | set together or not at all |
| `QUEUE_TOPOLOGY_POLL_INTERVAL` | `60s` | worker | how often the registry of tenant queues is polled |
| `WORKFLOW_CACHE_SIZE` | SDK default | worker | sticky workflow cache entries; `0` keeps the SDK default |
| `AWS_USE_STUB` | `true` | API | `false` outside dev requires the real topic and registry |
| `AWS_REGION` / `AWS_ENDPOINT_URL` / `SNS_TOPIC_ARN` | `us-east-1` / — / — | API | publisher |
| `GLUE_REGISTRY_NAME` | — | API | schema registry for the event wire format |
| `GLUE_SCHEMA_CACHE_TTL` / `GLUE_SCHEMA_MAX_STALENESS` | `5m` / `1h` | API | schema id cache and how long the last id is served when the registry is down |
| `OUTBOX_POLL_INTERVAL` / `OUTBOX_BATCH_SIZE` | `500ms` / `50` | API | relay |
| `OUTBOX_RETENTION` | `7 years` | API | published outbox rows (the audit trail) |
| `PROCESSED_EVENT_RETENTION` | `16 days` | API | inbound dedup rows; at least as long as a queue can redeliver |
| `RETENTION_SWEEP_INTERVAL` / `RETENTION_SWEEP_BATCH` | `24h` / batch size | API | the sweep |
| `TENANT_PURGE_ENABLED` / `TENANT_HISTORY_RETENTION` | `true` / `7 years` | API | purge of an offboarded tenant's history |
| `START_REFUSED_STATUSES` | `suspended,trial_expired,cancelled` | API | tenant statuses whose instance starts are refused |
| `RLS_VIOLATION_EXPORT_INTERVAL` / `RLS_VIOLATION_RETENTION` | `30s` / `7 days` | API | violation exporter |
| `OPERATIONAL_STATS_INTERVAL` | `30s` | API | operational gauge sampler |
| `DEFINITION_SERVICE_URL` / `DEFINITION_CLIENT_TIMEOUT` | — / `5s` | all | compiled-plan and alias reads |
| `ELIGIBILITY_BASE_URL` / `ELIGIBILITY_CLIENT_TIMEOUT` | — / `5s` | API | IAM / Org & Membership eligibility checks |
| `TOKEN_SERVICE_BASE_URL` / `TOKEN_SERVICE_CLIENT_TIMEOUT` | — / `5s` | API | automation principal (required in every environment) |
| `ENTITLEMENTS_BASE_URL`, `_CLIENT_TIMEOUT`, `_CACHE_TTL`, `_FRESHNESS_BOUND` | empty (off), `5s`, `60s`, `10m` | API | `dedicated_workflow_queue` grant |
| `CONNECTOR_STREAM_KEY` / `_GROUP` / `_CONSUMER_NAME` | `connector-tasks` / `connector-worker` / host | API, connector worker | the Valkey Stream |
| `CONNECTOR_STREAM_BLOCK_TIMEOUT` / `_CLAIM_MIN_IDLE` | `5s` / `30s` | connector worker | read and reclaim |
| `CONNECTOR_STREAM_DEAD_LETTER_KEY` / `_DEAD_LETTER_RETENTION` | `connector-tasks-dead` / `30 days` | connector worker | poison entries |
| `OPENBAO_ADDR` / `_TOKEN` / `_MOUNT` / `_TIMEOUT` | — / — / `secret` / `5s` | connector worker | per-tenant credentials |
| `CONNECTOR_POOL_SIZE_*`, `CONNECTOR_TIMEOUT_*` | per kind | connector worker | `STORAGE`, `SEND_EMAIL`, `DOCUMENT_EXTRACT`, `REST_CALL`, `SQL_QUERY`, `CHAT_NOTIFY` |
| `CONNECTOR_RETRY_MAX_ATTEMPTS`, `_INITIAL_BACKOFF`, `_MAX_BACKOFF` | —, `500ms`, `10s` | connector worker | retry budget |
| `EXECUTION_SERVICE_INTERNAL_ADDR` / `CONNECTOR_COMPLETION_TIMEOUT` | — / `5s` | connector worker | where outcomes are reported |
| `CONNECTOR_DOCS_BUCKET` / `CONNECTOR_AUDIT_RETENTION` | — / `90 days` | connector worker | document store and audit prune |

pgcommon also reads its own `PG_*` settings (`PG_MAX_CONN_LIFETIME`, `PG_MAX_CONN_IDLE_TIME`, `PG_HEALTH_CHECK_PERIOD`, `PG_STATEMENT_TIMEOUT`, `PG_LOCK_TIMEOUT`); see `.env.example`.

## Cross-service dependencies

### 1. Synchronous outbound calls (this service → other services)

| Service | Call | Used for | If it fails |
| --- | --- | --- | --- |
| Definition Service | compiled-plan read; connector alias list | an instance start; connector alias resolution | `503 UPSTREAM_UNAVAILABLE`, no instance created |
| IAM / Org & Membership | eligibility checks | node-eligibility re-validation at start and reassignment | the affected operation does not commit |
| Token Service | automation principal read | connector tasks | `503`, nothing written |
| Entitlements (Commercial) | effective feature flags | the `dedicated_workflow_queue` grant | falls back to the registry; a `404` is counted apart from outages |
| OpenBao | secret read | connector credentials | the connector task fails and is retried within its budget |

### 2. Inbound callers (other services → this service)

| Caller | Routes | Identity |
| --- | --- | --- |
| Frontend through the gateway | public `/api/v1/*` | gateway tenant and user headers |
| Definition Service | `active-instances`, user routes | system caller |
| Org & Membership | `delegate-impact`, `reassign-delegate`, `cancel-by-delegate`, `pause-tasks` | system caller |
| Workflow-Events Consumer | `/internal/events/*` | system caller |
| Connector worker | `/internal/connector-tasks/*` | system caller |
| Tender Reporting Service | `/internal/tasks` (the list only) | system caller |

### 3. Async event dependencies

| Direction | Topic / queue | Events | Dedup consumer |
| --- | --- | --- | --- |
| Produced | SNS `wf-workflow-events` | 18 workflow events | consumers' own |
| Consumed | `membership-workflow-q` | `TenantStateChanged`, `MembershipRevoked`, `TenantMembershipsPurged` | `membership-execution` |
| Consumed | `user-wf-q` | `UserDeleted`, `UserAvailabilityChanged` | `user-execution` |
| Consumed | `delegation-workflow-q` | `DelegationStarted`, `DelegationEnded` | `membership-execution` |
| Self | `/internal/events/workflow-task` | `WorkflowTaskCreated` | `connector-stream-execution` |

Every consumed queue is read by the shared Workflow-Events Consumer, which forwards each envelope over HTTP; this service has no SQS consumer of its own.

### 4. Infrastructure dependencies

| Dependency | Role | Required |
| --- | --- | --- |
| PostgreSQL 19 | state, outbox, dedup | yes (a relay role that bypasses RLS, and a direct role for migrations and locks) |
| Temporal | durable execution | yes |
| Valkey 9 | idempotency, plan cache, connector stream | degrades to fail-open, except connector callbacks |
| SNS + Glue schema registry | event publishing | outside dev |
| S3 and OpenBao | connector documents and credentials | connector worker |

## Docker

### What the bundled `docker-compose.yml` starts

| Service | Container | Host port |
| --- | --- | --- |
| Postgres 19 (user, password and database `wfexec` / `wfexec` / `workflow_execution`) | `wf-execution-postgres` | 5433 |
| Valkey 9 | | 6380 |
| Floci (SNS, SQS, Glue Schema Registry; creates the topic, registry and schemas on start) | `wf-execution-floci` | 4567 |
| Floci UI, the web console for Floci | `wf-execution-floci-ui` | 4501 |
| PgBouncer | | 6433 |
| Temporal dev server (and Web UI) | | 7233 (UI 8233) |

`make docker-up` starts them and `make docker-down` stops them. The offset ports keep the stack beside the Definition Service's.

### Building the service images

```bash
make docker-build                 # server, worker and connector-worker
make docker-build-server          # or one of them
make docker-check                 # Dockerfile lint and a Trivy scan
```

One multi-stage `Dockerfile`, distroless and non-root, base images pinned by digest with `make pin-base-images`.

### Health and readiness

| Probe | Meaning |
| --- | --- |
| `GET /healthz` | the process is alive |
| `GET /readyz` | `200` when Postgres and Temporal answer; `503` names the first unreachable dependency. A Valkey outage keeps it at `200` and adds `cache: degraded`. After SIGTERM it answers `503` with `shutting_down: true` for `SHUTDOWN_DRAIN_DELAY` |

The worker and connector worker serve the same probes on their own ports.

### Minimum required environment variables

```bash
# PostgreSQL
DATABASE_URL=postgres://wfexec:wfexec@localhost:5433/workflow_execution?sslmode=disable
# Temporal, Valkey, upstreams (dev defaults exist for the first two)
TEMPORAL_HOST_PORT=localhost:7233  VALKEY_ADDR=localhost:6379
DEFINITION_SERVICE_URL=http://<definition-host>:<port>  TOKEN_SERVICE_BASE_URL=http://<token-service-host>:<port>
# Outside dev only
OUTBOX_RELAY_DATABASE_URL=...  ELIGIBILITY_BASE_URL=...  SNS_TOPIC_ARN=...  GLUE_REGISTRY_NAME=...  AWS_USE_STUB=false
```

## Deployment

Three images from one multi-stage `Dockerfile` (`server`, `worker`, `connector-worker`), base images pinned by digest (`make pin-base-images`). The Helm chart in `deploy/helm` has one Deployment per binary, each with its own PDB and NetworkPolicy, HPAs for the API and the worker, a migration job, and an optional `ServiceMonitor` and `PrometheusRule`. `deploy/monitoring` holds the static twins for clusters without the Prometheus Operator. `make helm-lint` renders the chart and validates it with `kubeconform`; a test checks that every Deployment sets the variables its binary requires.

The release runs in `workflow-app`, inside the Istio mesh with mTLS: Org & Membership and the Token Service admit Workflow callers by that namespace. The API's NetworkPolicy allows egress to both in `iam` on 8080, and the route-level `SecurityPolicy` sets `mergeType: StrategicMerge` (Envoy Gateway 1.8 or later) so it keeps the gateway's JWT validation and authorisation filter; on an older gateway, keep it disabled.

Roll one process back with `kubectl rollout undo deployment/<name>`, not `helm rollback`, which reverts the whole release. The Services and ServiceAccounts have fixed names (`fullnameOverride: workflow-execution-service`: `workflow-execution-service-api`, `-worker`, `-connector-worker`), so install one release per namespace. mTLS between pods is the service mesh's job (`PeerAuthentication` is Platform's); a caller without a mesh identity is refused on the internal paths. The NetworkPolicies are L3/L4 only and admit the gateway, the event consumer, the Definition Service, Org & Membership and the connector worker onto the API port. The chart refuses to render with `authorizationPolicy.enabled: false` when `env.appEnv` is `staging` or `prod`, unless `authorizationPolicy.allowDisabled: true`.

---

## Observability

Logs, metrics and traces go through `platform-gincommon`; every binary calls the same telemetry initialisation. Every series carries `domain` (`workflow`), `service` (`workflow-execution-service`) and `environment` (`APP_ENV`).

| Tier | Names | Source |
| --- | --- | --- |
| Platform-shared | `platform_http_*`, `platform_db_*`, `platform_outbox_*`, `platform_messages_*`, `platform_build_info`, `platform_library_info` | The platform libraries |
| Workflow domain-shared | none defined yet | Registry |
| Service-specific | `workflow_execution_service_*` | This service |

[docs/observability/metric-registry.md](docs/observability/metric-registry.md) is generated from the registry and a real scrape. `make metrics-lint` fails on a collector built outside `internal/observability`, a name or label the standard rejects, an alert naming a retired metric, a stale inventory, and a test checks that every metric an alert rule names is exported. Every alert carries a `runbook` annotation naming its entry in [docs/observability/runbooks.md](docs/observability/runbooks.md), and a test keeps the annotations, the entries and the chart in step. Tracing exports over OTLP and propagates through Temporal and outbound HTTP calls. The API server exports sampled `rls_violation_log` rows and samples the DEGRADED and READY-task gauges through the outbox relay role.

---

## Security

- **Tenant isolation:** row-level security is forced on every tenant table, with a policy that checks the tenant GUC through a function that logs sampled violations.
- **Internal API:** a request is admitted only when `x-tenant-roles` lists `iam-system` and `x-user-id` is set, else `401 UNAUTHORIZED`. The headers are not a credential: mutual TLS in the mesh names the caller and the chart's Istio `AuthorizationPolicy` admits, per route group (`authorizationPolicy.internalRoutes`: events, Definition calls, Org & Membership workflow-client routes, connector-task callbacks), only that group's named caller service accounts on `/api/v1/internal/*`. With the policy off, the header check is the only gate besides the NetworkPolicy; the public gateway route exposes no internal path. A local run has no mesh and trusts the headers. Request bodies are capped at 10 MiB.
- **Connector credentials:** read from OpenBao per tenant; a plan-supplied credential field is never trusted.
- **Servers:** read-header, read, write and idle timeouts on every listener; the request timeout sits inside the observability middleware.
- **Container:** distroless, non-root, read-only root filesystem, all capabilities dropped.

---

## Testing

| Directory | Content | Command |
| --- | --- | --- |
| `internal/**/*_test.go`, `test/unit/` | Unit tests | `make test` |
| `test/workflow/` | Temporal workflow tests on the test environment | `make test` |
| `test/contract/` | Internal API and Definition client contract tests, chart environment check | `make test` |
| `test/integration/`, and the `integration`-tagged tests in `cmd/server/` and `cmd/worker/` | Postgres, Valkey, Temporal via testcontainers; the server and worker binaries' startup, migration, shutdown and readiness | `make test-integration` |
| `test/e2e/` | The API and worker against real Temporal, Postgres and Valkey, driven over HTTP | `make test-e2e` |
| `test/compat/` | The Definition Service (`DEFINITION_SERVICE_DIR`, default `../definition_service`), this repository's connector worker and the Workflow-Events Consumer (`EVENT_CONSUMER_DIR`, default `../event_consumer`) as real binaries against this service's real API, worker and stores, with Floci SNS and SQS | `make test-compat` |

Every test target runs the Go version `go.mod` names (`GOTOOLCHAIN`), clears the variables `.env` sets so tests see their own defaults, regenerates the sqlc output when a query, migration or `sqlc.yaml` changed, and gives each package 30 minutes (`GO_TEST_TIMEOUT`). The Postgres integration suite shares one Postgres container and gives each test its own copy of a migrated template database.

`make check` runs formatting, lint (build tags `integration`, `e2e` and `compat` included), vet, arch-lint, metrics-lint, the breaking-change report, the design-sync script's test and the merged-coverage gate.

| Command | What it does |
| --- | --- |
| `make tools` / `make setup` | Install tooling, `.env` and the git hooks (pre-commit: tidy, format, lint, arch-lint, platform-guards; pre-push: Trivy scan) |
| `make docker-up` / `make docker-down` | Local infrastructure |
| `make migrate` / `make generate` / `make mock` | Schema, sqlc, mocks |
| `make test` / `make test-integration` / `make test-ci` | Unit, integration, both with merged coverage |
| `make test-e2e` / `make test-compat` | End to end, and compatibility with the Definition Service |
| `make lint` / `make fix` | golangci-lint read-only or fixing |
| `make arch-lint` / `make metrics-lint` / `make metrics-inventory` | Import graph, observability standard, regenerate the inventory |
| `make contract-check` / `make contract-breaking` | Copied Definition contract (read from the Definition Service's same-named branch, else `main`; passes when equal, or when it differs only in ways that cannot break the routes this service calls), internal spec breaking-change report (lists every break against `origin/main` as a warning, never fails on one) |
| `make design-sync-check` / `make design-sync-check-test` | Fail when a document kept here and in the design repository differs (`DESIGN_DIR=<checkout>`, or `GH_TOKEN` reads `Haroon-BCBP/design`); local only, because CI does not read the personal design repository |
| `make docker-build` / `make pin-base-images` / `make lint-workflows` | The three images, base-image digests, `actionlint` on the workflows |
| `make helm-lint` / `make vuln` / `make docker-check` | Chart, dependency vulnerabilities, Dockerfile lint and scan |
| `make blackbox` | Starts the stack, runs the Hurl scenarios and both Schemathesis runs against it, stops it (also the last steps of the CI `test` job) |
| `make check` | Everything CI gates on, locally |

### Black-box checks

`make blackbox` starts the stack (`.github/scripts/blackbox-stack.sh up`: Postgres, Valkey and Temporal for Execution and Postgres and Valkey for Definition from their compose files (no Flocick, so the 2 GB image is not pulled), Org & Membership and Catalog Admin from their published images (the Definition checkout's `peers.sh`; private, so a local run needs a GHCR login with `read:packages`), the Definition Service, a token service stub in `test/hurl/stub/tokenservice`, because that service publishes no image, then the Execution API and worker), runs the three checks below against it and stops it. `DEFINITION_SERVICE_DIR` names the Definition Service checkout (default `../definition_service`). The whole run takes about 40 seconds on a laptop (the stack 15 to 20 seconds of it, Hurl 7, the two fuzz runs 15) and runs as the last steps of the `test` job of the CI test workflow (Validate / Test).

`make hurl` runs the Hurl scenarios in `test/hurl` against the running stack: health, the instance lifecycle, the task flow and the problem-document contract through the public API, the inbound event and connector callback routes as the system caller (`test/hurl/internal`), and, with each request stating its own identity, the authentication boundary and the Tender Service's instance calls as the system caller (`test/hurl/auth`). `make fuzz-api` and `make fuzz-internal-api` run Schemathesis against the public and the internal spec.

The fuzz runs are deterministic so CI cannot flake: a fixed seed (`FUZZ_SEED`), one worker, deterministic generation, and the examples, coverage and fuzzing phases only; the stateful phase is left out because the sequences it builds from earlier responses change from run to run. `make blackbox-up` and `make blackbox-down` start and stop the stack on their own; `API_BASE`, `METRICS_BASE`, `DEFINITION_BASE`, `SCENARIO_TENANT` and `SCENARIO_USER` override the local addresses and identity.

All three write instances, tasks and events into the databases of the stack they run against, so use throwaway databases (the compose ones are).

Known fuzz artefacts (the Schemathesis settings are in `schemathesis.toml`, each limited to one operation or one parameter; the findings below are behaviour a schema cannot express):

- Cursors: a cursor is a token the previous page returned, any other value answers 400, so the fuzzer sends it empty.
- A `reason` of only Unicode whitespace such as U+0085: the schema pattern is `\S`, the fuzzer counts that character as text and the service does not, so 400 is intended (cancel, terminate, node override).
- An empty query value means the filter is not given, so `GET /instances?status=` answers 200 although the empty string is not a status; any other value that is not a status answers 400.
- Strings with a NUL character: valid JSON, answered 400 because the store cannot keep one, so the fuzzer does not generate them.
- The four `/internal/events/*` routes: the payload is opaque to the schema, so a payload that does not decode (400), an unhandled type (200) and a frame that is not a schema-registry frame (502, retryable) are intended.
- `reassign-delegate`: `new_delegate_id` equal to `old_delegate_id` answers 400, a rule across two fields.
- The task lists (`GET /tasks` and `GET /internal/tasks`): `include_vacated` without `assignee_user_id` answers 400, a rule across two parameters.
- `connector-tasks/{id}/fail`: an `error_class` over 100 bytes answers 400; the bound is in the description only, because a schema limit there is a breaking change to the contract check.

---

## CI

Pull requests and pushes run `ci.yml`: draft pull requests skip every job. It runs `validate-quality`, `validate-test`, `validate-dependencies` (the OWASP Dependency-Check scan of `go.mod`, failing at CVSS 7; suppressions only in `config/dependency-check-suppressions.xml`), image builds, a Trivy scan and a smoke test. `validate-test` also validates the event schemas and runs the end-to-end tier and the compatibility suite against the Definition Service (the branch of the same name, or `main`), which that repository's CI runs against this one too. Each job restores the generated sqlc and mock code from the cache. Draft pull requests and those labelled `skip-ci` report every required check as skipped (which counts as passed) instead of running it. In a stack of pull requests, label every pull request except the top one `skip-ci`: CI then runs in full only on the top one, which holds every change below it, and the stack is merged from the top. Adding or removing the label re-runs CI. `validate-quality` requires a CHANGELOG entry on every pull request that touches code or contracts.

## Versioning and releases

Releases are Git tags `vMAJOR.MINOR.PATCH`, cut on the merged commit after the CHANGELOG `[Unreleased]` section moves to a versioned heading. The `Release` workflow refuses a tag with no CHANGELOG entry. It builds, signs and pushes the three images, then runs the post-deploy health gate only when the repository variable `DEPLOY_GATE_ENABLED` is `true`; the gate needs a `KUBECONFIG_B64` secret, and optionally `K8S_NAMESPACE` and `PROMETHEUS_URL` variables, in the `production` environment. With the variable unset, a tag publishes the images and the GitHub Release without a deploy, since no cluster exists yet; a gate that runs and fails stops the release. See [VERSIONING.md](VERSIONING.md) and [CHANGELOG.md](CHANGELOG.md).

---

## Out of scope

| Concern | Owner |
| --- | --- |
| Authoring, validating and compiling templates | Definition Service |
| Consuming SQS and forwarding events | The shared Workflow-Events Consumer |
| Identity, tokens, tenant resolution, eligibility | IAM and Org & Membership |
| DSL types | `workflow-models` |
| Connector implementations | `workflow-connectors` |

This repository carries no `LICENSE` file: it is private and proprietary to BCBP Solutions.

## Contributing

The full rules are in [CONTRIBUTING.md](CONTRIBUTING.md); the repository conventions that tools and reviewers hold you to are in [.claude/CLAUDE.md](.claude/CLAUDE.md). In short:

- Branch from `main`, run `make check` before pushing, and open a pull request; the pre-commit hook runs tidy, format, lint, arch-lint and the platform guards, and the pre-push hook runs a Trivy scan (`SKIP_TRIVY=1 git push` skips it once).
- Treat every route and event change as a contract change: update the spec in the same change (parity tests fail otherwise), and run `make contract-breaking` for the internal API.
- Logs, metrics and traces go through `platform-gincommon`, database access through `platform-pgcommon`, events, outbox and dedup through `platform-events`; lint rules enforce it.
- Add a CHANGELOG `[Unreleased]` entry for anything a caller or an operator can see.
- Never add a `replace` directive or a local-path import to `go.mod`.

## License / ownership

Private and proprietary to BCBP Solutions; there is no `LICENSE` file. Owned by `@BCBP-SOLUTIONS-FZC-LLC/platform-engineers` (see `.github/CODEOWNERS`). Report a vulnerability as [SECURITY.md](.github/SECURITY.md) describes.

## See also

- [ARCHITECTURE.md](ARCHITECTURE.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](.github/SECURITY.md) · [VERSIONING.md](VERSIONING.md) · [CHANGELOG.md](CHANGELOG.md)
- The execution-service LLD in [docs/lld/](docs/lld/), content-identical to the design repository copy
