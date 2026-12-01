# Runbooks: workflow-execution-service alerts

Runbooks for every alert in [`deploy/monitoring/app-alerts.yml`](../../deploy/monitoring/app-alerts.yml) and the Helm [`PrometheusRule`](../../deploy/helm/templates/prometheusrule.yaml) (the same rules). The heading is the alert name, and the alert's `runbook` annotation (`workflow-execution-service/<slug>`) names the entry.

The service runs as an API (`job="workflow-execution-service-api"`), a Worker that polls the per-tenant Temporal queues (`job="workflow-execution-service-worker"`) and a connector worker. The LLD sections cited by the alerts are in the Execution Service LLD.

Common starting points:

- Pods: `kubectl get pods -l app.kubernetes.io/name=workflow-execution-service`, then `kubectl logs` of the failing pod; log lines carry `trace_id` and `request_id`.
- Error bodies are RFC 9457 problem documents with a stable `errorCode` and a `traceId`; the request id is the `X-Request-ID` response header.
- Readiness: `GET /readyz` answers 503 naming the first unreachable dependency among Postgres and Temporal. A Valkey outage keeps it at 200 and adds `cache: degraded` to the body. After SIGTERM the API answers 503 with `shutting_down: true` for `SHUTDOWN_DRAIN_DELAY` before it closes its listener.
- Metric names are in [`metric-registry.md`](metric-registry.md).

## Availability

### ExecutionServiceAPIDown / ExecutionServiceAPIReplicasMissing

`runbook: workflow-execution-service/api-down`

**Meaning.** No API pod (or fewer than two) is scraped as healthy. Task claims, completions and instance starts fail.

**Triage.** `kubectl describe pod` for crash loops, probe failures and pending pods; check node pressure and the HPA. Startup refuses bad configuration and names the setting in the first log line. The schema is applied by the migrate job, not at boot. `/readyz` names the dependency that keeps a pod out of rotation.

**Mitigate.** Roll back the last deploy, or fix the named setting or dependency.

### ExecutionServiceWorkerDown / ExecutionServiceWorkerReplicasMissing

`runbook: workflow-execution-service/worker-down`

**Meaning.** No Worker pod (or fewer than two) is scraped as healthy. Running workflows make no progress and timers do not fire; they resume when a Worker polls again, because Temporal holds the state.

**Triage.** As for the API, per Worker pod; check the connection to the Temporal frontend and its namespace and certificates.

## HTTP errors and latency

### ExecutionServiceHighErrorRate / ExecutionServiceCriticalErrorRate

`runbook: workflow-execution-service/high-error-rate`

**Meaning.** More than 5% (20% for critical) of API requests return 5xx.

**Triage.**
1. Group by route: `sum by (route) (rate(platform_http_requests_total{job="workflow-execution-service-api",status_class="5xx"}[5m]))`.
2. Check Postgres, PgBouncer, Valkey and the Temporal frontend, and whether a deploy started at the same time.
3. A failure on the two routes the Definition Service calls is covered by `ExecutionServiceDefinitionCallsHighErrorRate`; a failing plan read shows as `UpstreamDependencyErrors` with `dependency=definition_service`.

**Mitigate.** Roll back the last deploy; restore the failing dependency.

### ExecutionServiceHighLatency

`runbook: workflow-execution-service/high-latency`

**Meaning.** API p99 request duration is above 2 s.

**Triage.** Find the slow route with `histogram_quantile(0.99, sum by (le, route) (rate(platform_http_request_duration_seconds_bucket{job="workflow-execution-service-api"}[5m])))`. Slow signals point at the Temporal frontend or Postgres; a slow start also waits on the compiled-plan read.

### ExecutionServiceDefinitionCallsHighErrorRate

`runbook: workflow-execution-service/definition-calls`

**Meaning.** The Definition Service calls two routes of this API, `active-instances` and `pause-tasks`, and the named route answers 5xx to more than 5% of those calls. The alert measures this service's own inbound routes, not its calls to the Definition Service.

**Triage.** The failing route is in the alert. The Definition Service's publish and departure handling wait on these answers, so check Postgres and the Temporal frontend for this API and recent deploys. For the reverse direction, a plan read that fails, see `UpstreamDependencyErrors` and the Definition Service's `compiled-plan` runbook; a request that cannot get its plan answers 503 with the upstream-unavailable code and does nothing.

### ExecutionServiceHTTPPanic

`runbook: workflow-execution-service/panic`

**Meaning.** A handler panicked and the middleware recovered it. This should never happen.

**Triage.** The stack trace is in the logs next to the request's `trace_id`; open a defect with the request shape.

## Database

### ExecutionServiceAPIDBErrorRate / ExecutionServiceWorkerDBErrorRate

`runbook: workflow-execution-service/db-errors`

**Meaning.** More than 5% of the API's (or the Worker's) queries error.

**Triage.** Check Postgres and PgBouncer (pool exhaustion, failover, a long lock).

## Instances

### InstanceDegraded

`runbook: workflow-execution-service/instance-degraded`

**Meaning.** A parallel-branch failure parked an instance in DEGRADED; it waits for an administrator.

**Triage.** `GET /api/v1/instances/{id}` and its events show the failed branch. Resolve with `POST /api/v1/instances/{id}/force-forward` (continue past the failed node) or `/force-back` (return to an earlier stage). A pause set before or during DEGRADED stays in force until the instance is resumed.

### DegradedBacklogStale

`runbook: workflow-execution-service/instance-degraded`

**Meaning.** An instance has been DEGRADED for over a day, and the entry alert fires only once.

**Triage.** As for `InstanceDegraded`; find the oldest with the instance list filtered by status.

### WorkflowReplayFailure

`runbook: workflow-execution-service/replay-failure`

**Meaning.** Temporal replay of a workflow hit non-determinism, which is fatal to that workflow execution.

**Triage.** The workflow type is in the alert. The cause is almost always a deploy that changed workflow code so that it no longer replays the open executions' recorded history. Roll back to the previous image so the open executions replay again.

## Outbox and events

### ConnectorDispatchDeadLettered

`runbook: workflow-execution-service/connector-dead-letter`

**Meaning.** A connector task entry was delivered to the connector worker the maximum number of times without being acknowledged and was moved to the dead-letter stream. The task stays open, so its instance waits.

**Triage.** Search the connector worker's logs for the task id. Each failed callback to the Execution API logs a Warn with the status and the first 200 bytes of the answer: a 401 or 403 is a wrong mesh principal or a policy denial, a 404 a missing route, a 5xx an Execution API fault. Fix the cause first; a dead-lettered entry is not redelivered by itself.

### ConnectorTaskStuckReady

`runbook: workflow-execution-service/connector-task-stuck-ready`

**Meaning.** A connector task of a running or degraded instance has been READY for longer than the threshold (30 minutes by default; chart value `alerts.connectorTaskReadyAgeSeconds`): its connector has not run or has not reported, so its instance waits. The gauge `workflow_execution_service_oldest_ready_connector_task_age_seconds` is the age of the oldest such task.

**Triage.** Three causes, in order of likelihood:

1. **The dispatch event never reached the worker.** Search the API logs for the task id: an ingest route that refused the event (for example a stage whose department is not in the plan) logs it with the reason.
2. **The stream entry was dead-lettered.** `ConnectorDispatchDeadLettered` fires as well; follow its runbook.
3. **The connector worker is stopped or stuck.** Check its pods and its logs for the connector type; a pool that never frees (a connector that does not return) holds its type's entries.

Fix the cause first. A task whose entry was lost is not redispatched by itself.

### ConnectorTaskUnknownFailure

`runbook: workflow-execution-service/connector-unknown-failure`

**Meaning.** A connector call failed with the error class `unknown`: the worker could tell neither a transient nor a permanent cause, so the call was not retried and its task failed. The alert fires on the first unknown-class failure of a connector type after a process start, and on every later increase.

**Triage.** Search the connector worker's logs for the Warn line `connector-worker: connector call failed` with the connector type; it names the task, the attempt and the classifier's reason. An unknown class usually means an error the classifier has no rule for (a new provider answer, a cancelled call, an email whose delivery is unknown). Fix the cause, or add a classifier rule in the connectors library.

### OutboxDeadLettered

`runbook: workflow-execution-service/outbox`

**Meaning.** An outbound event failed all its publish retries and was dead-lettered.

**Triage.** The event type is in the alert. Check the publisher's target (topic, credentials, schema registry) and fix it; the dead-lettered event is replayed through the outbox runner's DLQ replay (LLD §6.6).

### OutboxRelayWedged

`runbook: workflow-execution-service/outbox`

**Meaning.** The oldest pending outbox row is more than 10 minutes old, so the relay is not publishing. A relay that has stopped produces no attempts and no dead letters.

**Triage.** The relay runs inside the API process, so look at the API pods' logs for relay errors or for no relay lines at all (`outbox relay starting` is logged at boot), and for a long lock or a stuck transaction on the outbox table. The relay also delivers the workflow signals that delegation changes record (`WorkflowSignalPending` rows go to Temporal, every other row to SNS), so a Temporal outage holds those rows too; it retries them without using up their attempts.

### InboundEventIngestErrors

`runbook: workflow-execution-service/event-ingest`

**Meaning.** Inbound events are failing at the internal event routes.

**Triage.** The `result="error"` series names the event type. The shared consumer redelivers a failed message until its receive threshold is spent and then dead-letters it; see the consumer's runbook for the queue side.

### SharedWorkflowEventsConsumerOutage

`runbook: workflow-execution-service/consumer-outage`

**Meaning.** No `DelegationStarted` or `TenantStateChanged` event arrived in 15 minutes. These types are live, so silence points at the consumer, not at idle tenants.

**Triage.** Check the consumer's health and queue depth, and its forward errors to this service.

### TenantPurgeFailing

`runbook: workflow-execution-service/tenant-purge`

**Meaning.** An offboarded tenant's rows could not be fully deleted after the retention period. The sweep retries on its next run.

**Triage.** The `tenant purge failed` log line names the tenant and the error. Nothing needs doing once a later run succeeds.

## Queues and workers

### WorkerQueuePollingStalled

`runbook: workflow-execution-service/queue-polling`

**Meaning.** The queue class in the `queue` label (`default` or `dedicated`) has not been polled in 5 minutes, although the Worker is up. A `dedicated` series covers every tenant queue the Worker serves, so one stalled tenant queue among healthy ones does not show here.

**Triage.** Look in the Worker logs for `failed to start worker for queue`, which names the queue and the tenant (a worker that cannot start for one queue only logs). The topology poll retries every queue without a registered worker on each interval, so a persistent failure names its own cause in that line; a restart is only needed when the cause is fixed and the next poll has not yet passed.

### InstancesOnUnpolledQueue

`runbook: workflow-execution-service/queue-polling`

**Meaning.** The queue class in the `queue` label (`default` or `dedicated`) has running instances and no Worker polling that class, so they wait with no task and no other signal.

**Triage.** As for `WorkerQueuePollingStalled`; the instances resume when a Worker polls the queue.

### WorkerQueueStartFailing

`runbook: workflow-execution-service/queue-start-failing`

**Meaning.** The Worker keeps failing to start the worker for a tenant's dedicated task queue. The dedicated poll timestamp stays fresh while any other dedicated queue is served, so the stalled-queue alerts stay quiet while that tenant's instances wait with no worker.

**Triage.** Look in the Worker logs for `failed to start worker for queue`, which names the queue and the error. The topology poll retries on each interval, so the alert clears once a start succeeds; fix the cause (for example the Temporal namespace or connection) and wait one poll, or restart the Worker.

### ReassignFailing

`runbook: workflow-execution-service/reassign-failing`

**Meaning.** The Worker ended an admin reassignment for good: the ids were malformed, the task no longer exists, or the task changed since the admin read it (a stale record version). The task keeps its previous assignee. Transient errors retry without limit and are not counted.

**Triage.** The Worker logs `reassignAssignment failed` with the error. A stale version is the usual cause and needs nothing but a new reassign by the admin from the current task; an unknown task or a malformed id points at a caller or data bug.

### ActivityRetriesLong

`runbook: workflow-execution-service/activity-retries-long`

**Meaning.** An activity has failed ten times in a row and is still retrying. Activities that write to the database and external-call activities retry without limit, so a permanent cause leaves the instance stuck with no other signal.

**Triage.** The Worker logs the activity error on every attempt; the Temporal UI shows the pending activity with its attempt count and last failure for the instance. A database outage or a Definition Service outage clears when the dependency returns. An unknown instance or task, or data that can never be written, does not: fix the data or terminate the instance.

### UpstreamDependencyErrors

`runbook: workflow-execution-service/upstream-dependency`

**Meaning.** Calls to the named dependency (`definition_service`, `iam` or `token_service`) fail at a sustained rate, apart from the API's own 5xx rate.

**Triage.** Check that dependency's health. A plan-read failure fails the request that needed the plan with a 503; an IAM failure does the same for the operation that needed the eligibility answer; a token-service failure does the same for the call that needed the tenant's automation principal.

### CompiledPlanCacheMissRatioHigh

`runbook: workflow-execution-service/plan-cache`

**Meaning.** More than 10% of workflow-cache lookups miss.

**Triage.** A Worker restart or a large rollout empties the cache. If it persists, check the sticky cache size setting and the pod memory limits.

## Service levels

### TaskSignalSLOBreach / InstantiationSLOBreach / DelegationRerouteSLOBreach

`runbook: workflow-execution-service/slo-breach`

**Meaning.** p99 of task signals (300 ms), instance start (1 s) or delegation reroute (4 s) is above its objective.

**Triage.** Find which step is slow from the traces of a slow request: the Temporal frontend, Postgres, the plan read, or (for a reroute) the batch of eligibility checks against IAM. Compare with the matching dependency alert.

## Tenant isolation

### RLSViolation

`runbook: workflow-execution-service/rls`

**Meaning.** A connection queried a tenant table without a valid tenant setting (`missing_or_invalid_guc`), or row-level security blocked access to another tenant's rows (`cross_tenant_access`).

**Triage.** The sampled rows are in the `rls_violation_log` table (the offending query text and the violation type); the exporter only counts them and prunes them after the retention period, so read the rows before they expire. A missing setting is a route or a raw session without the tenant middleware. A cross-tenant block is a security event: find the query, and check for a service bug that passes the wrong tenant and for probing.
