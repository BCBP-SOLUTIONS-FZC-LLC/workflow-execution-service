# Architecture

This document describes the internal structure, dependency rules and runtime data flows of `workflow-execution-service`.

`workflow-execution-service` is a **private Go service** (`github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service`, Go 1.27.5). It is the Temporal-backed runtime of the BPMN Workflow Engine platform: it starts, tracks and drives workflow instances to completion, and dispatches tasks to human assignees and to automation connectors along the way. It is the execution-time counterpart of the Definition Service, which owns design-time authoring and compilation of workflow templates; Execution consumes the Definition Service's *compiled plan* and never sees a BPMN diagram. The behaviour of the engine is specified in the execution LLD ([`docs/lld/execution_service.md`](docs/lld/execution_service.md)); this document describes how the code realises it.

It ships as **three binaries from one image**: `cmd/server` (the HTTP API, the Temporal client, the transactional outbox relay and four background loops), `cmd/worker` (the Temporal worker: the workflow function and its Activities, one `worker.Worker` per active task queue) and `cmd/connector-worker` (runs connector-typed tasks from a Valkey Stream and reports each outcome back over HTTP). A fourth entry, `migrate`, is a sub-command of `cmd/server` run once per release as a Helm hook Job.

Temporal is the **system of record for in-flight execution state**. Postgres holds the dashboard-facing projection (instances, tasks, assignments), the audit trail (the outbox) and the operational registries. The API process and the worker process share one Postgres schema (`workflow_execution`) — a same-domain exception to database-per-service — but never call each other directly; all coordination between them is mediated by the Temporal cluster and that shared database.

---

## Contents

1. [Processes](#processes)
2. [Layer model](#layer-model)
3. [Package map](#package-map)
4. [Dependency rules and how they are enforced](#dependency-rules-and-how-they-are-enforced)
5. [Request flow](#request-flow)
6. [Instance start flow](#instance-start-flow)
7. [Task flow: claim, complete, defer](#task-flow-claim-complete-defer)
8. [The workflow function](#the-workflow-function)
9. [Worker topology and task queues](#worker-topology-and-task-queues)
10. [State machines](#state-machines)
11. [Write flow and transactional outbox](#write-flow-and-transactional-outbox)
12. [Inbound event flow and dedup](#inbound-event-flow-and-dedup)
13. [Connector task flow](#connector-task-flow)
14. [Data model](#data-model)
15. [Row-level security and GUC injection](#row-level-security-and-guc-injection)
16. [Tenant lifecycle and retention](#tenant-lifecycle-and-retention)
17. [Idempotency and the cache](#idempotency-and-the-cache)
18. [Integrations and dependency degradation](#integrations-and-dependency-degradation)
19. [Observability](#observability)
20. [Configuration](#configuration)
21. [Failure domains and consistency invariants](#failure-domains-and-consistency-invariants)
22. [Key invariants](#key-invariants)
23. [Specifications and contract governance](#specifications-and-contract-governance)
24. [Deployment](#deployment)
25. [Testing strategy](#testing-strategy)
26. [Developer tools](#developer-tools)
27. [Documentation assets](#documentation-assets)

---

## Processes

| Binary | Role | Listeners |
| --- | --- | --- |
| `cmd/server` | HTTP API (public and internal), Temporal client, outbox relay, RLS-violation exporter, operational gauge sampler, retention sweeper, tenant purger | API `:8080`, metrics `:9091` |
| `cmd/worker` | Temporal worker: the workflow function and its Activities; one `worker.Worker` per active task queue; the queue-topology poller | health `:8081`, metrics `:8082` |
| `cmd/connector-worker` | Consumes connector tasks from a Valkey Stream, runs each connector once, reports the outcome to the API's internal endpoints; stream trim and alias refresh maintenance loops | health and metrics `:8081` |

All three call `observability.InitTelemetry` before they create any pool or collector, so every binary exports the same identity labels (`domain`, `service`, `environment`) and the same tracing pipeline.

**What runs where.** The split is deliberate: the API process is the only one with a public surface and the only one that runs the outbox relay; the worker process has no HTTP business traffic, no outbox relay and no Valkey dependency; the connector worker never imports the Temporal SDK.

| Concern | `cmd/server` | `cmd/worker` | `cmd/connector-worker` |
| --- | :-: | :-: | :-: |
| Public and internal HTTP API | yes | — | — |
| Temporal client (start, signal, query) | yes | yes (registers workers) | **never** |
| Workflow function and Activities | — | yes | — |
| Outbox relay (`outbox.Runner`) | yes | — | — |
| Inbound event handlers (`/internal/events/*`) | yes | — | — |
| Valkey (idempotency, plan cache, claims) | yes | — | yes (stream, dedup) |
| Postgres pools | app, inbox, relay, lock | worker | app, prune |
| Retention sweep and tenant purge | yes | — | — |

**Graceful shutdown (`cmd/server`).** On `SIGTERM` the process fails `/readyz` first, sleeps `SHUTDOWN_DRAIN_DELAY` so load balancers stop sending traffic, stops the exporter loops, drains the HTTP and metrics servers, stops the outbox relay, drains the inbox pool and flushes tracing last. A relay that exits with an error ends the process with a non-zero status after the listeners stop gracefully.

---

## Layer model

The service follows Clean Architecture. Inner layers have no knowledge of outer layers; dependencies point inward. The Temporal interpreter is a *peer* of the adapter layer, not a dependent of it.

```mermaid
graph TD
    subgraph cmd["Composition roots — cmd/"]
        server["server/\nwire.go · infra.go · app.go\nHTTP API, relay, loops, migrate"]
        worker["worker/\nmain.go · topology.go\nworkers per task queue"]
        cworker["connector-worker/\ndeps.go · dispatch.go\nno Temporal SDK"]
    end

    subgraph inbound["Inbound adapters — internal/adapter/inbound/"]
        http["http/\nrouter · handler/ · middleware/\nGin, gincommon identity, problem+json"]
    end

    subgraph outbound["Outbound adapters — internal/adapter/outbound/"]
        pg["postgres/ + db/ (sqlc)\nrepositories over pgcommon"]
        tmp["temporal/\nActivities: tasks, instances, assignments, audit, plans"]
        tc["temporalclient/ · temporallogger/"]
        eb["eventbus/ · glue/ · signalrelay/\nSNS publisher, Glue codec, schema validator, inbox"]
        vk["valkey/ · valkeystream/\ncache, idempotency, connector stream"]
        hx["http/ · openbao/\nDefinition, eligibility, entitlements,\ntoken service, secret reader"]
        pl["pglogger/ · pgpool/"]
    end

    subgraph peer["Peer of adapters"]
        wf["internal/workflow/\nthe interpreter — never imports an adapter"]
    end

    subgraph core["Core — internal/core/"]
        svc["service/\nInstance · Task · ConnectorTask services,\nreconcilers, sweeper, purger, gauge sampler"]
        port["port/ (+ mocks/)\ninterfaces the services need"]
        dom["domain/\nentities · sentinel errors · event type names"]
    end

    obs["observability/ — leaf, importable by any layer\ncollectors, telemetry, Search Attributes, Temporal interceptors"]
    cfg["config/ — environment loading and validation"]
    spec["api/ · eventschema/ — embedded specs and JSON schemas"]

    cmd --> inbound & outbound & wf & svc & cfg
    inbound --> svc & port & dom
    outbound --> port & dom & obs
    svc --> port & dom & obs
    port --> dom
    wf --> obs & dom
```

**Rules of thumb.**

- `internal/core/domain` holds entities, sentinel errors and event type names. It imports nothing from the project.
- `internal/core/port` holds the interfaces the service layer needs (`port.Logger`, `port.Transactor`, `port.OutboxRepository`, `port.TemporalClient`, `port.CacheStore`, …). Its `mocks/` sub-package is mockgen output and is gitignored.
- `internal/core/service` holds the business logic. It imports only domain, port and observability. It cannot import any adapter, which is why a few one-line helpers (the tenant GUC wrapper) exist as deliberate copies.
- `internal/workflow` is the deterministic Temporal workflow function and its helpers. Activities are *registered at runtime* by `cmd/worker`; there is no Go import in either direction between `internal/workflow` and `internal/adapter/outbound/temporal`.
- `internal/observability` is a peer-level leaf so that workflow-context code (Search Attributes) can use it without depending on an adapter.

---

## Package map

| Path | Responsibility |
| --- | --- |
| `cmd/server` | Composition root of the API: `wire.go` builds every dependency, `infra.go` the pools, cache and publisher, `app.go` the lifecycle and background loops, `migrate.go` the schema, `relayrole.go` the `BYPASSRLS` role check |
| `cmd/worker` | Composition root of the Temporal worker; `topology.go` registers and polls the per-tenant queues; `health.go` the probes |
| `cmd/connector-worker` | Composition root of the connector runner: `dispatch.go` and `dispatch_gate.go` run a task once, `completion.go` reports the outcome, `aliases.go` resolves secret aliases from OpenBao, `deps.go` builds the pools and stream consumer |
| `internal/adapter/inbound/http` | Gin router, handlers, middleware (identity guards, error log), the AsyncAPI page, route parity with the specs |
| `internal/adapter/outbound/postgres` | sqlc-backed repositories over `platform-pgcommon`; `transactor.go` (`RunInTx`, `RunInTxWithRetry`), `errors.go` (constraint to domain error mapping), `base.go` (per-call tenant GUC) |
| `internal/adapter/outbound/temporal` | Activity implementations: create/complete/supersede tasks, update instance status, record SLA warnings and breaches, move the base date and the open tasks' dates, read the compiled plan |
| `internal/adapter/outbound/temporalclient` | Dial options (TLS, interceptors, logger) for the Temporal SDK client |
| `internal/adapter/outbound/temporallogger` | Adapts `port.Logger` to the Temporal SDK's logger interface |
| `internal/adapter/outbound/eventbus` | The inbox (`platform-events` `inbox.Store` per consumer) and the JSON-schema validator for events |
| `internal/adapter/outbound/glue` | AWS Glue schema-registry wire codec used by the SNS publisher |
| `internal/adapter/outbound/signalrelay` | `events.Publisher` decorator that turns `WorkflowSignalPending` outbox records into Temporal signals instead of SNS messages |
| `internal/adapter/outbound/valkey` | `port.CacheStore` (idempotency, compiled-plan cache, claim reservations) |
| `internal/adapter/outbound/valkeystream` | Connector-task Stream producer, consumer, dead letters, trim |
| `internal/adapter/outbound/http` | Clients for the Definition Service, eligibility (IAM / Org & Membership), Entitlements and the Token Service |
| `internal/adapter/outbound/openbao` | Secret reader for connector aliases |
| `internal/adapter/outbound/pglogger`, `pgpool` | `port.Logger` to pgcommon's logger; the base `pgcommon.Config` for every pool |
| `internal/config` | Environment loading and per-binary validation |
| `internal/core/domain` | Entities, statuses, errors, event names, the tenant task-queue naming |
| `internal/core/port` | Interfaces and DTOs |
| `internal/core/service` | Instance, task, connector-task and tenant services; delegation, OOO and tenant-lifecycle reconcilers; retention sweeper; tenant purger; RLS-violation exporter; operational gauge sampler |
| `internal/workflow` | The interpreter: stage dispatch, exclusive gateways, boundary events, sub-workflows, SLA timers, signals, queries, degraded-park mechanism |
| `internal/observability` | Collectors (`workflow_execution_service_*`), telemetry init, Temporal metrics and tracing interceptors, Search Attributes |
| `internal/eventschema` | Embedded JSON Schemas, one per produced event |
| `api/` | Embedded AsyncAPI, internal OpenAPI, and the Definition Service contract copy |
| `db/migrations`, `db/queries`, `db/sqlc_schema_ref` | Service-owned migrations, sqlc queries, and schema-awareness stubs for library-owned tables |
| `deploy/helm`, `deploy/monitoring` | Helm chart and Prometheus rules |
| `test/` | `unit`, `integration`, `e2e`, `compat`, `contract`, `workflow`, `hurl`, `fixtures`, `wflclock` |

---

## Dependency rules and how they are enforced

Architecture rules are enforced by tools, not by review.

| Rule | Enforced by |
| --- | --- |
| `domain ← port ← service ← adapter`; `workflow` is a peer of adapter | `.go-arch-lint.yml` (`make arch-lint`) |
| Logs go through `platform-gincommon`'s logger only; no `log`, `log/slog`, `zap` | `golangci-lint` `depguard` (`platform-libraries`) |
| Tracing pipeline is initialised by `platform-gincommon` only; no `otel/sdk`, `otel/exporters`, no `otel.SetTracerProvider` | `depguard` and `forbidigo` |
| Collectors are built in `internal/observability` with gincommon constructors; no direct `prometheus/client_golang` elsewhere | `depguard` (`metrics-collectors`), `make metrics-lint` |
| Every database connection, setting and operation goes through `platform-pgcommon`; no `database/sql`, `lib/pq`, `sqlx`, `pgx/stdlib`, no `pgxpool.New*`, `pgx.Connect*`, `sql.Open` | `depguard` and `forbidigo` |
| Every event type, envelope, outbox and dedup goes through `platform-events`; no AWS `sns` / `sqs` SDKs | `depguard` |
| No `replace` directive and no local-path import | review rule in `.claude/CLAUDE.md` |
| Routes and events are a contract; specs and code must agree | parity tests in `internal/adapter/inbound/http`, `make contract-check`, `make contract-breaking` |
| Per-package coverage floors | `make cover-check-pkg` |
| Database access, events and the outbox only through the platform libraries, one seam each (source scans that back the lint rules) | `make platform-guards` (`.github/scripts/check-*.sh`) |
| Metric naming, label vocabulary and alert references | `make metrics-lint` (gincommon `metricslint`) |
| Workflow files linted, Helm chart linted | `make lint-workflows`, `make helm-lint` |

Peer-leaf components that have their own external (`_test`) test package need a self-reference in `.go-arch-lint.yml` (`mayDependOn: [<itself>]`), the same way `port` has one for `mocks`.

---

## Request flow

A public request passes through the gincommon observability middlewares, the identity guard for its route group, an idempotency wrapper for mutating routes, and a handler that calls a service. Handlers translate between HTTP and service inputs; they hold no business logic.

```mermaid
sequenceDiagram
    participant GW as API gateway
    participant MW as gincommon middlewares
    participant ID as Identity guard
    participant IDEM as Idempotent wrapper
    participant H as Handler
    participant SVC as Service
    participant TX as port.Transactor / Temporal

    GW ->> MW: request + x-tenant-id, x-user-id, x-request-id
    Note over MW: request id, trace context, access log,<br/>panic recovery, request timeout, metrics
    MW ->> ID: gateway identity -> RequestContext
    alt identity missing / not a UUID
        ID -->> GW: 401 problem+json (shared library's problem)
    else public route with system-caller headers
        ID -->> GW: 401 (public group refuses system callers)
    end
    ID ->> IDEM: mutating route (Idempotency-Key)
    IDEM ->> H: first delivery, or replay of a stored answer
    H ->> SVC: typed input (tenant and actor from RequestContext)
    SVC ->> TX: write and/or Temporal signal
    TX -->> SVC: result or domain sentinel error
    SVC -->> H: result / error
    H -->> GW: 2xx body, or the shared problem (errorCode, validationErrors, traceId)
```

**Route groups.**

| Group | Prefix | Identity | Examples |
| --- | --- | --- | --- |
| Probes | `/healthz`, `/readyz` | none | readiness folds in DB-pool health, Temporal reachability, cache state |
| Public API | `/api/v1` | gateway tenant and user (UUIDs); system-caller headers refused | `POST /instances`, `GET /tasks`, `POST /tasks/:id/claim`, `POST /instances/:id/force-forward` |
| Internal API | `/api/v1/internal` | system caller identity (service-to-service) | `POST /events/{delegation,user-profile,tenant,workflow-task}`, `POST /connector-tasks/:id/{complete,fail}`, `GET /workflows/delegate-impact`, `POST /workflows/{reassign-delegate,cancel-by-delegate}`, `GET /workflows/:workflow_id/active-instances`, `POST /users/:user_id/pause-tasks`, `GET /instances`, `GET /instances/:id`, `POST /instances/:id/{pause,resume,cancel,base-date}`, `POST /instances/:id/nodes/:node/complete`, `POST /instances/:id/nodes/:node/boundaries/:boundary/fire`, `GET /tasks`, `POST /tasks/:id/complete` |
| Docs | `/asyncapi` (non-prod) | none | the embedded AsyncAPI page |

**One error format, owned by the shared library.** Every error response is an RFC 9457 problem (`application/problem+json`) written by `platform-gincommon` v2 (`gincommon.AbortWithProblem`): `{type, title, status, detail, instance, traceId, errorCode, tenantId, timestamp, validationErrors}`. Execution defines no error DTO, middleware or serializer of its own. `handler/errors.go` only maps a business code to a shared type:

- a code the library already defines (`BAD_REQUEST`, `UNAUTHORIZED`, `FORBIDDEN`, `NOT_FOUND`, `METHOD_NOT_ALLOWED`, `PAYLOAD_TOO_LARGE`, `UNSUPPORTED_MEDIA_TYPE`, `INTERNAL_ERROR`) uses the platform type under `https://errors.company.com/platform/`;
- every other code is an Execution domain type registered with `problem.MustType("execution", <slug>, <title>, <status>, <CODE>)`, under `https://errors.company.com/execution/`, one per business rule (for example `RECORD_VERSION_CONFLICT`, `TASK_ALREADY_CLAIMED`, `ASSIGNEE_INELIGIBLE`).

`errorCode` is the stable machine-readable code; per-field detail is `validationErrors` (`{field, message}`); the request id is the `X-Request-ID` response header only. A `500` never carries a detail, and a refusal's wrapped cause stays in the log. A missing identity, the request timeout, a recovered panic and an unrouted path (`ROUTE_NOT_FOUND`) are written by the library before or around the handlers, in the same format.

**Strict inputs.** Public request bodies are strict (an unknown field is `400` with `validationErrors`); internal bodies tolerate unknown fields so a rolling deploy never has a producer refused by a consumer that has not caught up. A value that is not a UUID, in a body, query or path, is `400 BAD_REQUEST` naming the field.

---

## Instance start flow

`POST /api/v1/instances` is the one synchronous path that crosses Definition Service, Entitlements, the database and Temporal. Its latency target is p99 ≤ 1 s.

```mermaid
sequenceDiagram
    participant C as Client
    participant H as StartInstance handler
    participant SVC as InstanceService.Start
    participant GATE as Tenant gate (tenant_state)
    participant DEF as Definition Service
    participant ELIG as Eligibility (IAM / Org)
    participant ENT as Entitlements
    participant TX as RunInTx
    participant OB as outbox_events
    participant T as Temporal

    C ->> H: POST /instances (workflow, version, business key, context)
    H ->> SVC: Start(input)
    SVC ->> GATE: tenant status refuses starts? (START_REFUSED_STATUSES)
    SVC ->> DEF: read compiled plan (Valkey-cached)
    DEF -->> SVC: CompiledCollaboration (schema major checked)
    SVC ->> ELIG: bulk node-eligibility re-validation (node defaults)
    SVC ->> ENT: dedicated_workflow_queue grant? (fail-open to registry)
    Note over SVC: choose task queue: wf-queue-<tenant> if granted<br/>and registered, else the plan's default queue
    SVC ->> TX: RunInTx (GUC set on ctx first)
    TX ->> TX: INSERT workflow_instance (business key unique)
    TX ->> OB: enqueue WorkflowInstanceStarted (same tx)
    TX -->> SVC: committed
    SVC ->> T: StartWorkflow(workflowID = instance id, task queue, plan)
    T -->> SVC: run id
    SVC -->> H: instance
    H -->> C: 201 Created
```

- A failure of the plan read is `503 UPSTREAM_UNAVAILABLE` with a fixed detail and **no instance is created**; a version that does not exist for the tenant is `404 VERSION_NOT_FOUND`; a version that is not published is `409 VERSION_NOT_PUBLISHED`; a duplicate business key is `409 DUPLICATE_BUSINESS_KEY`.
- The row is written *before* `StartWorkflow`, so a crash between the two leaves a row the start gate and the reconcilers can see; `StartWorkflow` is idempotent on the workflow id.
- The Temporal run id is written back to the instance row after the workflow starts.

---

## Task flow: claim, complete, defer

Human tasks are driven through the API. The API never mutates workflow state directly: a claim is one direct database write, and complete and defer are *signals* the workflow function consumes.

```mermaid
sequenceDiagram
    participant U as Assignee
    participant API as TaskService (API)
    participant DB as Postgres
    participant T as Temporal
    participant W as Workflow function (worker)
    participant A as Activities (worker)

    U ->> API: POST /tasks/:id/claim
    API ->> DB: RunInTx: task READY -> IN_PROGRESS,<br/>assignment CREATED -> CLAIMED, claimed_at,<br/>enqueue WorkflowTaskClaimed
    API -->> U: 200

    U ->> API: POST /tasks/:id/complete (outputs, record_version)
    API ->> API: caller-agnostic guards (assignee, state, version)
    API ->> T: signal stage-transition
    API -->> U: 202 Accepted
    T ->> W: deliver signal
    W ->> A: CompleteTaskActivity (own tx: task COMPLETED,<br/>assignment COMPLETED, outbox WorkflowTaskCompleted)
    W ->> W: all assignees done? -> advance to next stage
```

- **Optimistic locking.** Instances and tasks carry a `record_version`. A write that supplies a stale version is `409 RECORD_VERSION_CONFLICT`; `UPDATE … WHERE record_version = $n` returning zero rows is disambiguated from "not found" by a probe (`notFoundOrVersionConflict`).
- **Signal-only API path.** `complete`, `defer`, `pause`, `resume`, `cancel`, `force-forward`, `force-back` and reassignment are signals; the API returns `202` once Temporal accepted the signal. The state change is made by the worker's Activity in its own transaction. A signal to an instance whose workflow execution no longer exists ends the instance `TERMINATED` directly and answers `202`. The internal instance routes send the same signals as the system caller, with initiator `service` and no actor; a `service` resume lifts only a `service` pause. The internal base-date route sends `instance-base-date`, which moves the date relative due dates count from. The internal task completion sends `stage-transition` with the person who decided, who need not hold the task; that route and the internal outside answers are limited to instances whose `subject_type` is `tender`.
- **Signal reliability.** A signal that must survive a crash between a database commit and the signal send is enqueued as a `WorkflowSignalPending` outbox record in the same transaction (`OutboxRepo.EnqueueSignal`); the relay's `signalrelay` publisher delivers it to Temporal rather than to SNS. Signals are *unordered* (ordering needs a sequence the application role is not granted), so the workflow reads the time each one carries.
- **A Tender's instance** is started and acted on through the Tender Service only. `handler/tender_callers.go` compares the caller's mesh identity with `TENDER_CALLERS`; `CALLER_IDENTITY_CHECK=false` turns it off where no mesh runs.
- **Admin routes** (`force-forward`, `force-back`, node override, reassign) require an admin role, `tender_admin` included when the instance's `subject_type` is `tender`, and write an audit record (`assignee_overrides` for node overrides) *before* signalling.

---

## The workflow function

`internal/workflow` interprets a `CompiledCollaboration` — the JSON artifact the Definition Service's compiler emits — one stage at a time. It is deterministic Temporal workflow code: no I/O, no wall-clock, no goroutines outside the SDK's own.

| Concern | File | Behaviour |
| --- | --- | --- |
| Entry and main loop | `workflow.go` | `runSteps` walks the plan; chooses the stage handler by type |
| Stage dispatch | `dispatch.go`, `stage.go` | human `prep`/`review`/`approve`, unrecognised types pass through as admin-completed tasks, connector-typed stages become automatic tasks |
| Assignees | `task_assignee.go` | resolves node assignees, override map, department scoping |
| Exclusive gateways | `exclusive.go` | evaluates conditions; a back-edge revisit is distinguished from an Activity retry by a visit counter (`taskVisits`) |
| Parallel branches | `workflow.go`, `degraded.go` | siblings keep running when one branch fails; `DEGRADED` is set at the aggregation point |
| Boundary events | `boundary.go` | timer, error and message boundaries flattened into the attached node |
| Sub-workflows | `subworkflow.go` | `subProcess` / `callActivity` recursion |
| Outside answers | `external.go`, `message_buffer.go` | `instance-external-answer` signal, buffered when it arrives early |
| Signals | `signals.go` | `stage-transition`, `stage-defer`, `stage-fail`, `instance-pause`, `instance-resume`, `instance-cancel`, `instance-base-date`, `instance-force-forward`, `instance-force-back`, `instance-reassign` |
| Queries | `query.go` | `get-workflow-status`, `waiting-external`, `force-route-state` |
| SLA | `sla.go`, `duration.go` | `DueDate` / `FollowUpDate` timers, fixed or counted from the instance's base date and re-armed when it moves; warning and breach recorded once each |
| History | `history.go` | the parallel-gateway history model that force-back restores |

**Activities** (registered by `cmd/worker`, implemented in `internal/adapter/outbound/temporal`) are the only place the workflow touches the database:

| Class | Retry policy |
| --- | --- |
| DB-writing (create / complete / supersede task, update instance status, record SLA events) | start-to-close 30 s; initial 1 s, ×2, max 60 s, **unlimited attempts**; non-retryable: validation and not-found errors |
| External read (`GetCompiledPlanActivity`) | start-to-close 10 s; initial 500 ms, ×2, max 30 s, unlimited; non-retryable: Definition 4xx, schema major mismatch |
| Workflow task | 10 s timeout; no workflow execution timeout (unbounded business processes) |

`ScheduleToCloseTimeout` is deliberately unset (it would cap the unlimited retry the DB activities commit to); a retry count that keeps rising for ten minutes opens a ticket instead.

**Idempotency of Activities.** Temporal runs Activities at-least-once. An Activity that inserts a row derives the row's id deterministically from stable inputs (`deterministicTaskID`) and looks the row up by that id in the same transaction before inserting; an Activity with no status to gate a retry on (the SLA records) checks for an existing outbox record (`ExistsForTask`) before enqueueing.

---

## Worker topology and task queues

Workers are a separate deployment from the API, built from the same module.

- **Registration is dynamic.** The plan names the shared default queue (`wf-queue-default`); the API chooses the queue at instance start: the tenant's own queue (`wf-queue-<tenant_uuid>`) when the tenant holds the `dedicated_workflow_queue` entitlement and its queue is registered, the default otherwise.
- **`active_task_queues`** is the registry. It is populated by the tenant-lifecycle handler on a plan change and by an instance start for a tenant holding the grant. A row is never deleted while the tenant has an instance (a running execution is bound to the queue it started on); only the tenant purge removes it.
- **Every worker replica polls the registry** every `QUEUE_TOPOLOGY_POLL_INTERVAL` and starts an additional `worker.Worker` for every queue it is not yet polling — the Go SDK supports multiple workers per process, started at runtime. The default queue's worker starts unconditionally at boot.
- **Per-queue concurrency.** Each `worker.Worker` has its own `WorkerOptions` (concurrent activity and workflow-task execution sizes) so a busy default-queue tenant cannot starve a dedicated queue.
- **Interceptors.** Every worker installs the Temporal metrics interceptor (activity duration by outcome, workflow panics) and the tracing interceptor; the sticky cache size is `WORKFLOW_CACHE_SIZE`.
- **Search Attributes** (`InstanceStatus`, `TenantId`, …) make instances queryable in the Temporal Web UI; they are a query-side convenience, never a store anything else reads.

---

## State machines

**Instance status** — `RUNNING`, `PAUSED`, `COMPLETED`, `TERMINATED`, `FAILED`, `DEGRADED`.

```mermaid
stateDiagram-v2
    [*] --> RUNNING: start
    RUNNING --> PAUSED: instance-pause
    PAUSED --> RUNNING: instance-resume
    RUNNING --> COMPLETED: runSteps returns cleanly
    RUNNING --> TERMINATED: terminate / cancel
    PAUSED --> TERMINATED: terminate / cancel
    RUNNING --> FAILED: non-retryable failure on the main path
    RUNNING --> DEGRADED: a parallel branch exhausted retries
    DEGRADED --> RUNNING: force-forward / force-back resolves every failed branch
    DEGRADED --> PAUSED: park loop exits while a pause is held
    DEGRADED --> TERMINATED: terminate / cancel
    COMPLETED --> [*]
    TERMINATED --> [*]
    FAILED --> [*]
```

`FAILED` and `DEGRADED` never overlap: `FAILED` is a clean terminal transition on the main / sequential path (no sibling work to preserve); `DEGRADED` is scoped to a failed *parallel branch* — siblings are not cancelled, the instance stays `RUNNING` until every branch has completed or failed, and it then waits for an admin force-route.

**Task status** — `READY`, `IN_PROGRESS`, `COMPLETED`, `DEFERRED`, `FAILED`, `SUPERSEDED`. **Assignment status** — `CREATED`, `CLAIMED`, `COMPLETED`, `VACATED`.

**Tenant status** (consumed from IAM, stored in `tenant_state`) — `trial`, `active`, `past_due`, `cancelled`, `suspended`, `trial_expired`, `offboarded`. Statuses in `START_REFUSED_STATUSES` refuse new instance starts; `offboarded` terminates the tenant's instances and begins retention.

---

## Write flow and transactional outbox

Every mutating operation commits its business-table write and its outbox event(s) inside **one** `RunInTx` — no event without state, no committed state without an event. The audit trail *is* the outbox: there is no separate `workflow_event` table.

```mermaid
sequenceDiagram
    participant SVC as Service / Activity
    participant TX as Transactor.RunInTx (pgcommon)
    participant DB as Postgres (business tables)
    participant OB as outbox_events
    participant R as outbox.Runner (API process)
    participant SR as signalrelay.Publisher
    participant SNS as SNS wf-workflow-events
    participant T as Temporal

    SVC ->> SVC: ctx = withTenantGUC(ctx, tenant)
    SVC ->> TX: RunInTx(ctx, fn)
    TX ->> DB: BEGIN + set_config(app.tenant_id, …, true) via GUCProvider
    TX ->> DB: UPDATE/INSERT business rows (record_version guarded)
    TX ->> SVC: events.NewEnvelope(type, source, payload, tenant, subject)
    SVC ->> SVC: validate payload against embedded JSON Schema
    SVC ->> OB: outbox.Enqueue(tx, envelope)  — same tx
    TX -->> SVC: COMMIT (both rows, or neither)

    loop every OUTBOX_POLL_INTERVAL
        R ->> OB: claim batch (lease), BYPASSRLS relay role
        alt WorkflowSignalPending
            R ->> SR: publish
            SR ->> T: SignalWorkflow
        else domain event
            R ->> SNS: Glue-encoded publish
        end
        R ->> OB: mark published, or back off; after MaxAttempts -> outbox_dead_letters
    end
```

- **Event atomicity.** `OutboxRepo.Enqueue` refuses to run outside a transaction; the transaction is carried on the context (`withTx`). The library rejects payloads over 240 KB, so events reference rows by id and never embed result bodies.
- **Relay.** `outbox.NewRunner` runs in the API process only, on a dedicated `BYPASSRLS` pool (`OUTBOX_RELAY_DATABASE_URL`), with `OUTBOX_POLL_INTERVAL` and `OUTBOX_BATCH_SIZE`. Its lease-claiming makes extra relays safe. Exhausted records move to `outbox_dead_letters`, operable through the runner's list / reprocess / discard operations.
- **Wire format.** Events leave as AWS Glue schema-registry encoded messages on the `wf-workflow-events` SNS topic; SNS message attributes (`EventType`, `TenantID`, `Source`, `EventID`, `Subject`) are what downstream SQS filter policies key on. `AWS_USE_STUB=true` swaps in a mock publisher for development.
- **Dashboard events carry `recipients`** — a list of `{kind, id}` naming the users and departments that may read each event; the Dashboard Stream Gateway reads only that list.
- **Event-schema governance.** Each produced event has a flat, self-contained `<Name>Payload` JSON Schema under `internal/eventschema`, validated fail-closed before enqueue; `api/asyncapi.yaml` is the contract and parity tests assert it matches the produced and handled event types.

**Produced events** (`wf-workflow-events`): `WorkflowInstance{Started, Paused, Resumed, Cancelled, Terminated, Degraded, Failed, Finished, ForceRouted}` and `WorkflowTask{Created, Claimed, Completed, Deferred, Reassigned, Superseded, Failed, SlaWarning, SlaBreached}`.

---

## Inbound event flow and dedup

Execution has **no SQS consumer of its own.** Events from IAM and Org & Membership reach the API's internal event endpoints through the shared Workflow-Events Consumer, which forwards each envelope over HTTP.

```mermaid
sequenceDiagram
    participant SQS as Source queue (membership / user / delegation)
    participant C as Shared Workflow-Events Consumer
    participant H as /internal/events/* handler
    participant IB as inbox.Store (processed_events)
    participant SVC as Service / reconciler
    participant DB as Postgres
    participant T as Temporal

    SQS ->> C: message
    C ->> H: POST envelope (system caller identity)
    H ->> H: decode (Glue-encoded dataschema payload), validate
    H ->> IB: claim (event_id, consumer) — own pool, held for the whole handler
    alt already claimed by a committed delivery
        H -->> C: 200 duplicate, nothing applied
    else claim recorded
        H ->> SVC: apply effects (each individually idempotent)
        SVC ->> DB: writes on their own transactions
        SVC ->> T: signals (state-checked loops)
        H ->> IB: commit the claim after the effects
        H -->> C: 200
    end
    Note over H,C: claim cannot be recorded -> 503 UPSTREAM_UNAVAILABLE, sender retries
```

| Endpoint | Consumer string | Events | Effect |
| --- | --- | --- | --- |
| `/events/delegation` | `membership-execution` | `DelegationStarted`, `DelegationEnded` | Reroute the delegator's open tasks to the delegate and back; an ended delegation recorded so a late start moves nothing |
| `/events/tenant` | `membership-execution` | `TenantStateChanged`, `MembershipRevoked`, `TenantMembershipsPurged` | Update `tenant_state`, register / downgrade queues on a plan change, terminate instances on offboard, vacate a revoked member's tasks |
| `/events/user-profile` | `user-execution` | `UserDeleted`, `UserAvailabilityChanged` | Safety-net reassignment; record availability for out-of-office handling |
| `/events/workflow-task` | `connector-stream-execution` | `WorkflowTaskCreated` (self) | A connector-typed task triggers the connector-worker hand-off |

**Dedup rules.**

- The `processed_events` table is `platform-events`' inbox table: PK `(event_id, consumer)`, **no RLS**. The inbox is built with exactly the three consumer strings above, fixed at build time; a handler naming any other consumer fails instead of being treated as new.
- *Claim first, commit with the effects.* A handler that fails leaves no claim, so redelivery re-drives the whole handler. Two simultaneous deliveries apply once: the second waits for the first.
- Claims run on a dedicated 16-connection pool so a claim never waits for a connection its own effects hold.
- *Stale events never regress state.* Lifecycle handlers compare the event time with a per-tenant recency row (`event_recency_guard`) under an advisory lock (the lock pool) before applying, and refuse out-of-order events.
- The retention sweep deletes `processed_events` older than `PROCESSED_EVENT_RETENTION`; it must be at least as long as an inbound queue can hold or redeliver a message.

---

## Connector task flow

Connector-typed stages (storage, send email, document extract, REST call, SQL query, chat notify, send-intent, documents) are **fully automatic**: no human claims them.

```mermaid
sequenceDiagram
    participant W as Workflow (worker)
    participant API as API process
    participant S as Valkey Stream
    participant CW as connector-worker
    participant OB as OpenBao
    participant X as Connector target

    W ->> API: CreateTaskActivity (connector task, READY)
    API ->> API: WorkflowTaskCreated -> /events/workflow-task
    API ->> S: dispatch gate, then XADD connector task
    CW ->> S: XREADGROUP (consumer group, per-connector pool)
    CW ->> OB: resolve secret aliases
    CW ->> X: run the connector once (timeout, retry budget)
    CW ->> API: POST /internal/connector-tasks/:id/{complete,fail}
    API ->> API: status guard (READY / IN_PROGRESS only)
    API ->> API: SetNX reservation: reserved -> delivered
    API ->> W: signal stage-transition / stage-fail
```

- **No Temporal SDK in the connector worker.** It reaches the workflow only through the API's internal endpoints.
- **Two-guard idempotency** for a redelivered callback: a status check (only a `READY` or `IN_PROGRESS` task is acted on) for the long tail, and a `CacheStore.SetNX` reservation per outcome for the narrow race between "signal delivered" and "the resulting database write commits". The reservation is *reserved* (short TTL) until the signal is sent, then *delivered* (longer TTL, written even if the caller gave up). A repeat that finds *reserved* is answered `503` so the caller retries; a task has one outcome, so the other outcome's delivered reservation acknowledges a callback without a signal.
- **Run once.** The worker records each outcome and a redelivery re-sends only the callback; a poison message goes to a dead-letter stream after `CONNECTOR_STREAM_MAX_DELIVERIES`.
- **Pools and timeouts** are per connector kind (`CONNECTOR_POOL_SIZE_*`, `CONNECTOR_TIMEOUT_*`); the worker's database pools carry connector statement and lock timeouts.

---

## Data model

Execution owns the `workflow_execution` schema, physically separate from the Definition Service's schema.

```mermaid
erDiagram
    workflow_instance ||--o{ workflow_task : "workflow_instance_id"
    workflow_task ||--o{ workflow_task_assignment : "task_id"
    workflow_instance ||--o{ assignee_overrides : "workflow_instance_id"
    workflow_instance }o..o{ outbox_events : "logical JSONB key only"
    workflow_task }o..o{ outbox_events : "logical JSONB key only"
```

| Table | Purpose | Owner |
| --- | --- | --- |
| `workflow_instance` | One row per instance: the dashboard-facing projection of Temporal's execution state (status, task queue, run id, business key, record version, subject) | service |
| `workflow_task` | One row per dispatched stage (human, passthrough, connector) | service |
| `workflow_task_assignment` | One row per assignee on a task; claim, completion and reassignment state; `UNIQUE(task_id, user_id) WHERE is_active` | service |
| `active_task_queues` | Registry of tenant-isolated Temporal task queues; `UNIQUE(queue_name)`, never deleted while instances exist | service |
| `assignee_overrides` | The API's synchronous audit record of an admin node override, written before the signal | service |
| `tenant_state` | The tenant's last applied lifecycle status, read by the start gate | service |
| `tenant_retention` | One row per offboarded tenant: when it left and when its history is purged | service |
| `user_availability` | The last availability status applied per user | service |
| `ended_delegation`, `ended_delegate` | Delegations (and delegates) already ended, so an out-of-order `DelegationStarted` moves nothing | service |
| `event_recency_guard` | Per-tenant last-applied event time for the out-of-order guard | service |
| `rls_violation_log` | Sampled row-level-security violations, exported as a metric and pruned | service |
| connector tables (documents, send intents) | Connector state | `workflow-connectors` library migrations |
| `outbox_events`, `outbox_dead_letters` | Transactional outbox and dead letters | `platform-events` (`outbox.ApplySchema`) |
| `processed_events` | Inbound dedup | `platform-events` (`inbox.ApplySchema`) |

**Schema management.** `cmd/server migrate` applies, in order: the outbox schema, the inbox schema, the connector libraries' schemas, then the service's own migrations (tracked in `wf_execution_migrations`) via `platform-pgcommon`'s `migrate.Runner`. The service's own migrations also add indexes and RLS policies *on* the library-owned `outbox_events` (by-instance, by-task, SLA-uniqueness); the library tables themselves are never created locally. `db/sqlc_schema_ref/` carries stubs of the library-owned tables purely so sqlc can type-check queries — it is never executed.

**Querying the audit trail.** Instance event history is read from `outbox_events` by a JSONB key (`payload -> 'data' ->> 'workflow_instance_id'`) with a `(created_at, id)` cursor. sqlc generates the repository layer (`internal/adapter/outbound/postgres/db/`, gitignored, regenerated by `make generate`).

---

## Row-level security and GUC injection

Every tenant table has row-level security **enabled and forced**, with a policy that calls a function reading the `app.tenant_id` GUC and logging sampled violations to `rls_violation_log`. A missing or malformed GUC fails closed: the app role sees zero rows rather than leaking.

```mermaid
flowchart LR
    H["Handler / service\ncarries tenant id"] --> G["withTenantGUC(ctx, tenant)\npgcommon.WithGUCSet"]
    G --> TX["Transactor.RunInTx\nacquires conn with ctx"]
    TX --> P["pgcommon pool\nGUCProvider = GUCSetFromContext"]
    P --> S["set_config('app.tenant_id', …, true)\ntransaction-local"]
    S --> Q["queries run under RLS policy"]
```

- **Per-call vs per-transaction.** A repository method that takes an explicit `tenantID` sets the GUC itself, but that covers only its own call. `RunInTx` / `RunInTxWithRetry` acquire the connection with whatever ctx they are given *before* the callback runs, so any caller composing several repository calls in one transaction must set the GUC on ctx **before** opening the transaction. `internal/core/service` cannot import the postgres package's helper (arch-lint direction), so four near-identical one-line copies exist (`service/helpers.go`, `outbound/temporal/helpers.go`, `outbound/postgres/base.go`, the internal-events handler's `guCtx`) — evaluated and deliberately kept.
- **Roles.** The application role never holds `BYPASSRLS`. The relay role does and is used only for the outbox relay, the violation exporter, the operational gauge sampler and the connector audit prune. `processed_events` has no RLS (it is keyed by event id, not tenant).
- **PgBouncer.** With `PG_BOUNCER_MODE=true` pgx uses the simple protocol and GUCs are injected transaction-locally; migrations and the advisory-lock pool must use a direct Postgres URL (`MIGRATION_DATABASE_URL`, `LOCK_DATABASE_URL`).

**Pools.** Every pool is built by `pgcommon.NewPool` from `pgpool.Base` (pgcommon's `ConfigFromEnv` plus the service's per-pool DSN and sizing); no pool is ever constructed from `pgxpool` directly.

| Pool | Binary | Role | Notes |
| --- | --- | --- | --- |
| app | server | app (RLS) | `PG_MAX_CONNS` / `PG_MIN_CONNS`, slow-query threshold, GUC provider, trace spans |
| inbox | server | app (RLS) | 16 connections, held for a whole event handler |
| relay | server | `BYPASSRLS` | outbox relay, exporters, gauges |
| lock | server | direct | session advisory locks (recency guard); never through a transaction pooler |
| worker | worker | app (RLS) | Activities |
| app, prune | connector-worker | app / relay | connector statement and lock timeouts |

---

## Tenant lifecycle and retention

1. **Start gate.** `tenant_state` holds the last applied lifecycle status; `POST /instances` is refused for a status in `START_REFUSED_STATUSES`.
2. **Offboarding.** `TenantStateChanged(offboarded)` terminates the tenant's instances and records the tenant in `tenant_retention` with a purge date (`TENANT_HISTORY_RETENTION`, 7 years by default).
3. **Purge.** The API process's tenant purger deletes the tenant's instance, task, assignment, override and connector rows, its queue registry row and its recency rows in batches, *as that tenant under its own row-level security*, once the date has passed. The outbox — the audit trail — keeps its own retention (`OUTBOX_RETENTION`, `PrunePublished`).
4. **Retention sweep.** Once a day and at start, the sweeper prunes published outbox events past retention, `processed_events` past `PROCESSED_EVENT_RETENTION`, and RLS-violation rows past `RLS_VIOLATION_RETENTION`, in `RETENTION_SWEEP_BATCH` batches; every deletion is counted by table.
5. **Reconcilers.** Delegation, out-of-office availability, tenant-lifecycle and user safety-net reconcilers re-drive state that an event may have missed, so a lost delivery converges.

---

## Idempotency and the cache

Valkey is a pure operational accelerator, never a correctness dependency.

| Use | Mechanism | On Valkey outage |
| --- | --- | --- |
| Public `Idempotency-Key` | `h.Idempotent(...)` stores the first answer for `IDEMPOTENCY_TTL`; the same key with a different body is `409 IDEMPOTENCY_KEY_REPLAY` | fails open: the write proceeds, its own guards (record version, status checks) still hold |
| Compiled-plan cache | read-through on the Definition Service read | falls through to the Definition Service |
| Entitlements grants | cached for `ENTITLEMENTS_CACHE_TTL`, bounded by `ENTITLEMENTS_FRESHNESS_BOUND` | start falls back to the registry |
| Connector callback reservations | `SetNX` reserved / delivered keys | callback answered `503`, caller retries |

`/readyz` reports cache unavailability but the process does not remove itself from rotation solely for it. The worker has no Valkey dependency.

**Pagination** is cursor-based on `(created_at, id)`; list endpoints scope visibility to assignee, department or admin rather than tenant-wide.

---

## Integrations and dependency degradation

| Dependency | Direction | Used for | Posture on failure |
| --- | --- | --- | --- |
| Temporal cluster | out | start, signal, query; workers poll | API `/readyz` fails; handlers `503`; no state corrupted (Temporal is the system of record) |
| PostgreSQL | out | all state | both `/readyz` fail; Activities retry under Temporal's policy; the relay pauses |
| Definition Service | out (HTTP) | compiled-plan read | `503 UPSTREAM_UNAVAILABLE`, no instance created |
| IAM / Org & Membership | out (HTTP) | node-eligibility re-validation | affected bulk operation does not commit; delegation SLO clock keeps running |
| Token Service | out (HTTP) | automation principal for connector tasks | `503`, nothing written |
| Entitlements (Commercial) | out (HTTP) | `dedicated_workflow_queue` grant | falls back to the registry; a `404` is counted apart from outages |
| OpenBao | out (HTTP) | connector secret aliases | connector task fails, retried within its budget |
| Valkey | out | idempotency, cache, connector stream | fail-open except connector callbacks (`503`) |
| SNS (`wf-workflow-events`) | out | domain events via the relay | rows accumulate; relay backs off; DLQ after `MaxAttempts`; no request fails |
| AWS Glue schema registry | out | event wire codec | cached with `GLUE_SCHEMA_CACHE_TTL` / `MAX_STALENESS` |
| Shared Workflow-Events Consumer | in (HTTP) | membership, user and delegation events | events queue at the source; dedup makes resumed delivery safe |
| Dashboard Stream Gateway | downstream | reads `recipients` on the events | not in the request path |
| Temporal Advanced Visibility | out | Search Attributes | only ops queries degrade |

Every outbound HTTP client carries the W3C trace context and a per-client timeout (`*_CLIENT_TIMEOUT`). An upstream's failure detail is a fixed string; the wrapped cause never reaches a response body and is logged once with request id, trace id, route and status (Warn for 4xx, Error for 5xx).

---

## Observability

Logs, metrics and traces go through `platform-gincommon` only.

```mermaid
flowchart TD
    subgraph svc["Each binary"]
        init["observability.InitTelemetry\n(before any pool or collector)"]
        log["gincommon logger\n(port.Logger everywhere)"]
        met["collectors in internal/observability\nworkflow_execution_service_*"]
        trc["otel tracing via gincommon\nspan tracer for pgcommon,\nTemporal tracing interceptor,\notelhttp on outbound clients"]
    end
    init --> log & met & trc
    met --> scrape["/metrics (gincommon.MetricsHandler)"]
    scrape --> prom["Prometheus\nServiceMonitor + PrometheusRule"]
    trc --> otlp["OTLP exporter\n(TRACE export optional)"]
    prom --> alerts["alerts + runbooks\ndeploy/monitoring, docs/observability/"]
```

- **Tiers.** Tier-1 metrics owned by the platform libraries (`platform_*`, from gincommon, pgcommon, platform-events) share the registry; the service's own collectors are `workflow_execution_service_*`. `make metrics-lint` validates naming, labels and alert references against a real scrape; `docs/observability/metric-registry.md` is a generated inventory that CI keeps in sync.
- **Temporal.** The worker's metrics interceptor reports activity duration by outcome and workflow panics; an activity attempt beyond the tenth is counted and a rising count opens a ticket.
- **SLOs** (provisional): task signals p99 ≤ 300 ms, instantiation p99 ≤ 1 s, delegation reroute p99 ≤ 4 s, availability 99.9 % / month.
- **Logging discipline.** A refusal's cause is logged once; no secret, token or tenant payload is logged. Any dependency that needs its own logger interface gets a small adapter package (`pglogger`, `temporallogger`).

---

## Configuration

`internal/config` loads and validates the environment; each binary validates only the settings it uses and refuses to start outside dev without them. `APP_ENV` is required with no default and must be `local`, `dev`, `test`, `staging` or `prod`; `dev` and `local` are the only relaxed modes. `.env.example` is the reference list.

| Group | Variables (examples) |
| --- | --- |
| Identity of the process | `APP_ENV`, `BUILD_VERSION`, `HTTP_PORT`, `METRICS_PORT`, `WORKER_HEALTH_PORT`, `WORKER_METRICS_PORT`, `SHUTDOWN_DRAIN_DELAY` |
| Telemetry | `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER`, `OTEL_TRACES_SAMPLER_RATIO` |
| Postgres | `DATABASE_URL`, `PG_MAX_CONNS`, `PG_MIN_CONNS`, `PG_BOUNCER_MODE`, `PG_SLOW_QUERY_THRESHOLD_MS`, `MIGRATION_DATABASE_URL`, `OUTBOX_RELAY_DATABASE_URL`, `LOCK_DATABASE_URL` (plus pgcommon's own `PG_*` settings) |
| Temporal | `TEMPORAL_HOST_PORT`, `TEMPORAL_NAMESPACE`, `TEMPORAL_TASK_QUEUE`, `TEMPORAL_TLS_CERT_PATH`, `TEMPORAL_TLS_KEY_PATH`, `QUEUE_TOPOLOGY_POLL_INTERVAL`, `WORKFLOW_CACHE_SIZE` |
| Events | `AWS_USE_STUB`, `AWS_REGION`, `SNS_TOPIC_ARN`, `AWS_ENDPOINT_URL`, `OUTBOX_POLL_INTERVAL`, `OUTBOX_BATCH_SIZE`, `GLUE_REGISTRY_NAME`, `GLUE_SCHEMA_CACHE_TTL`, `GLUE_SCHEMA_MAX_STALENESS` |
| Retention | `OUTBOX_RETENTION`, `PROCESSED_EVENT_RETENTION`, `RETENTION_SWEEP_INTERVAL`, `RETENTION_SWEEP_BATCH`, `RLS_VIOLATION_RETENTION`, `RLS_VIOLATION_EXPORT_INTERVAL`, `TENANT_PURGE_ENABLED`, `TENANT_HISTORY_RETENTION`, `START_REFUSED_STATUSES` |
| Upstreams | `DEFINITION_SERVICE_URL`, `ELIGIBILITY_BASE_URL`, `TOKEN_SERVICE_BASE_URL`, `ENTITLEMENTS_BASE_URL`, the matching `*_CLIENT_TIMEOUT`, `ENTITLEMENTS_CACHE_TTL`, `ENTITLEMENTS_FRESHNESS_BOUND` |
| Valkey | `VALKEY_ADDR`, `VALKEY_PASSWORD`, dial / read / write timeouts, `IDEMPOTENCY_TTL` |
| Connectors | `CONNECTOR_STREAM_*`, `CONNECTOR_POOL_SIZE_*`, `CONNECTOR_TIMEOUT_*`, `CONNECTOR_RETRY_*`, `CONNECTOR_AUDIT_RETENTION`, `CONNECTOR_DOCS_BUCKET`, `OPENBAO_*`, `EXECUTION_SERVICE_INTERNAL_ADDR` |

Outside dev, `OUTBOX_RELAY_DATABASE_URL` is required (a missing relay DSN would silently fall back to the RLS-enforced app role and see zero rows forever), and `LOCK_DATABASE_URL` is required when `PG_BOUNCER_MODE` is on.

---

## Failure domains and consistency invariants

**Consistency (CONS).**

- **CONS-1** — Business write and outbox event(s) commit together in one `RunInTx`.
- **CONS-2** — Temporal is the system of record for in-flight state; the database projection is written by Activities and may lag but never leads.
- **CONS-3** — No Postgres transaction is held open across an upstream HTTP call; Definition, eligibility and Entitlements reads happen *before* `RunInTx` opens.
- **CONS-4** — An inbound event's claim commits only after its effects; every effect is individually idempotent, so at-least-once plus idempotent handlers is exactly-once in effect.

**Failure (FAIL).**

- **FAIL-1** — An Activity failing on a database error retries without limit; the workflow does not advance past it. A permanent failure surfaces as a rising retry count, not a silent stall.
- **FAIL-2** — A failed parallel branch never discards sibling work: `DEGRADED`, then an explicit admin force-route.
- **FAIL-3** — Outbox delivery is at-least-once; consumers dedup on `(event_id, consumer)`.
- **FAIL-4** — Missing tenant context fails closed: no GUC means zero rows under RLS.
- **FAIL-5** — Cache failures degrade latency only.
- **FAIL-6** — An at-least-once signal path (connector callbacks) is guarded by a status check plus a `SetNX` reservation, because a second identical signal is not absorbed by the workflow on its own.

**Blast radius.**

| Failing component | Still works | Stops |
| --- | --- | --- |
| API process | workers keep running Activities; Temporal keeps timers | new starts, human task actions, event ingestion, outbox publishing |
| Worker process | API reads and signals (queued in Temporal) | stage progress, task creation |
| Connector worker | everything else | connector tasks wait in the stream |
| Relay (API process) | requests succeed; rows accumulate | event publishing and signal-pending delivery |
| Valkey | everything except connector callbacks | idempotency replay protection (guards still hold) |

---

## Key invariants

| Invariant | Where enforced |
| --- | --- |
| No event without state, no committed state without an event | `OutboxRepo.Enqueue` requires the transaction on ctx; one `RunInTx` per mutation |
| No cross-tenant data access | `ENABLE` + `FORCE ROW LEVEL SECURITY` on every tenant table, transaction-local GUC, fail-closed policy function |
| The application role never bypasses RLS | relay role is separate; only it holds `BYPASSRLS` |
| Instance and task writes are optimistically locked | `record_version` predicate on every update; `409 RECORD_VERSION_CONFLICT` |
| An Activity that inserts a row is retry-safe | deterministic row id (`deterministicTaskID`, `taskVisits`) plus an in-transaction lookup |
| An audit-only Activity is retry-safe | `OutboxRepository.ExistsForTask` before enqueue |
| Inbound events are exactly-once in effect | `inbox.Store` claim-first, claim-commits-last, three fixed consumer strings |
| Stale or out-of-order lifecycle events never regress state | `event_recency_guard` under a session advisory lock |
| A connector runs once per task | outcome recorded before the callback; redelivery re-sends only the callback |
| A duplicate callback is never signalled twice | status guard plus `SetNX` reserved / delivered reservation |
| `cmd/connector-worker` never imports `go.temporal.io/sdk` | arch-lint and review; it reaches the workflow only through the internal HTTP endpoints |
| Every route and event change is a contract change | parity tests, `make contract-check`, `make contract-breaking` |
| Every DB connection, setting and operation goes through `platform-pgcommon` | `depguard` / `forbidigo`; `pgpool.Base` for every pool |
| Every event type, envelope, outbox and dedup goes through `platform-events` | `depguard`; no hand-built envelope outside `events.NewEnvelope` |
| Logs, metrics and traces go through `platform-gincommon` | `depguard`, `forbidigo`, `make metrics-lint` |
| A refusal's wrapped cause never reaches a response body | fixed per-code detail; cause logged once |
| Every Activity attempt beyond the tenth is counted | Temporal metrics interceptor; ticket alert at ten minutes of growth |
| A tenant's history outlives its offboarding by the retention window | `tenant_retention` purge date; purge runs as the tenant under RLS |

---

## Specifications and contract governance

| File | Describes | Checked by |
| --- | --- | --- |
| `docs/swagger/openapi.yaml` | Public REST API | a parity test against the router; schemathesis (`make fuzz-api`) |
| `api/internal-openapi.yaml` | Internal HTTP API | a parity test, `make contract-breaking` against the base ref, schemathesis |
| `api/contracts/` | The Definition Service's internal contract, copied; checked against its same-named branch, else `main`, failing only on a breaking change to a route this service calls (`SOURCES`) | `make contract-check` |
| `api/asyncapi.yaml` | Produced and consumed events | parity tests against produced and handled event types; schema governance |
| `docs/lld/execution_service.md` | The LLD, kept content-identical to the design repository's copy | `make design-sync-check` |

---

## Deployment

**Image.** One multi-stage Dockerfile, base images digest-pinned with `make pin-base-images` (never by hand), produces the `server`, `worker` and `connector-worker` targets on a distroless runtime.

**Helm chart** (`deploy/helm`). Three Deployments — API, worker, connector worker — each with its own `Service` (API, worker), HPA (API, worker), PodDisruptionBudget and NetworkPolicy, plus a `ServiceAccount`, `Secret`, `HTTPRoute`, `AuthorizationPolicy`, `SecurityPolicy`, `ServiceMonitor` and `PrometheusRule`, and a migrate Job.

**Migration safety.** The migrate Job runs once per release as a pre-install / pre-upgrade hook, on `MIGRATION_DATABASE_URL` (direct Postgres, never a pooler, because the runner takes a session advisory lock). Each service migration has a matching down script.

**Independent rollback.** The API and worker Deployments can regress independently, so a rollback uses `kubectl rollout undo deployment/<name>`, not `helm rollback` (Helm's history is release-scoped and would revert both).

**CI** (`.github/workflows`). `ci.yml` (build, lint, arch-lint, tests with merged coverage, metrics-lint, contract checks, container smoke test of startup and `migrate`), `validate-quality.yml`, `validate-test.yml`, `schema-registry.yml`, `schema-prune.yml`, `schema-health-quarterly.yml` and `release.yml` (images and GitHub Release without a cluster).

---

## Testing strategy

| Tier | Location | Notes |
| --- | --- | --- |
| Unit | `internal/**/_test.go`, `test/unit/**` | mocks from `port/mocks`; fakes for loggers and caches; no containers |
| Workflow | `test/workflow` | the interpreter under Temporal's test environment with a controllable clock (`test/wflclock`) |
| Integration | `test/integration/**` (build tag `integration`) | real Postgres (testcontainers) for repositories, RLS and HTTP routes; telemetry |
| End-to-end | `test/e2e` (tag `e2e`) | API, worker and connector worker against real Postgres, Temporal and Valkey |
| Compat | `test/compat` (tag `compat`) | against the real Definition Service |
| Contract | `test/contract` | route and event parity with the OpenAPI and AsyncAPI documents |
| Black-box | `test/hurl`, `make blackbox` | HTTP scenarios against a running stack |
| Fuzz | schemathesis (`make fuzz-api`, `make fuzz-internal-api`) | the two OpenAPI documents |

**Coverage** is gated per package, not by one flat number: `make cover-check-pkg` enforces the floors in the Makefile's `COVER_PKG_FLOORS`; a package not listed must clear the global `COVER_THRESHOLD`. A package-specific floor is only added for code that is genuinely hard to exercise, documented inline.

---

## Developer tools

Run `make help` for every target. Use the Makefile targets rather than calling `go test` or the linters directly — they carry the flags CI enforces.

| Target | Purpose |
| --- | --- |
| `make generate` | sqlc (and mocks) — the generated code is gitignored; regenerate after a query, migration or `sqlc.yaml` change |
| `make test`, `make test-integration`, `make test-e2e`, `make test-compat` | the test tiers |
| `make lint`, `make arch-lint` | golangci-lint (depguard, forbidigo, revive, gocritic, wrapcheck, nolintlint) and go-arch-lint |
| `make metrics-lint`, `make metrics-inventory` | the observability standard; regenerate `docs/observability/metric-registry.md` |
| `make contract-check`, `make contract-breaking`, `make design-sync-check` | spec and document governance (`DESIGN_DIR=<checkout>` or `GH_TOKEN` for the last) |
| `make cover-check-pkg` | per-package coverage floors |
| `make check` | the full local gate |
| `make tools` | install the version-pinned tool binaries into `.tools/` |
| `make pin-base-images` | digest-pin the Dockerfile |
| `make docker-lint`, `make helm-lint`, `make lint-workflows` | container, chart and workflow linting |
| `make vuln` | `govulncheck` |

---

## Documentation assets

| Asset | Location |
| --- | --- |
| Execution LLD (authoritative behaviour) | [`docs/lld/execution_service.md`](docs/lld/execution_service.md) |
| Observability tiers, runbooks, metric inventory | [`docs/observability/`](docs/observability/) |
| Public OpenAPI | [`docs/swagger/openapi.yaml`](docs/swagger/openapi.yaml) |
| Internal OpenAPI | [`api/internal-openapi.yaml`](api/internal-openapi.yaml) |
| AsyncAPI | [`api/asyncapi.yaml`](api/asyncapi.yaml) |
| Setup walkthrough | [`README.md`](README.md) |
| Contribution and release rules | [`CONTRIBUTING.md`](CONTRIBUTING.md), [`VERSIONING.md`](VERSIONING.md), [`CHANGELOG.md`](CHANGELOG.md) |
| Agent / repository conventions | [`.claude/CLAUDE.md`](.claude/CLAUDE.md) |
