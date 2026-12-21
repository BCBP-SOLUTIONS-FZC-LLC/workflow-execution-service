# Versioning and releases

`workflow-execution-service` is a **deployed service, not a library**. Nothing `go get`s it: its module path (`github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service`) exists so this repository compiles, and everything under `internal/` is private. It is consumed as **three container images** (`server`, `worker`, `connector-worker`) built from one Dockerfile, installed by one Helm chart, and called over HTTP and events by other services.

A release is a Git tag `vMAJOR.MINOR.PATCH` (pre-releases `vMAJOR.MINOR.PATCH-rc.N`) cut on a merged commit of `main`. The tag triggers the `Release` workflow, which validates, builds, signs and pushes the three images and creates the GitHub Release. Each release is described in [CHANGELOG.md](CHANGELOG.md).

- [Semantic versioning](#semantic-versioning)
- [What counts as the runtime contract](#what-counts-as-the-runtime-contract)
- [Guarantees](#guarantees)
- [Supported releases](#supported-releases)
- [Consume a release](#consume-a-release)
- [Maintainer release process](#maintainer-release-process)
- [Pre-release tags](#pre-release-tags)
- [Compatibility matrix](#compatibility-matrix)
- [Related files](#related-files)

---

## Semantic versioning

This repository follows [SemVer 2.0.0](https://semver.org/): `MAJOR.MINOR.PATCH`, tagged `vMAJOR.MINOR.PATCH`.

| Bump | When you change | Examples |
| --- | --- | --- |
| **MAJOR** | The runtime contract in a breaking way (below) | Removing or renaming a route, a status code, an `errorCode`, a field of a request, response or event payload, a produced event type, a consumer string, a Temporal signal, query or workflow type name; a new required environment variable; raising the compiled-plan schema major version the workers read; replacing the shape of the error body |
| **MINOR** | A new backward-compatible capability | A new endpoint, an optional request or response field, a new produced or consumed event type, a new optional environment variable or Helm value, a new documented `errorCode` on an existing route |
| **PATCH** | A backward-compatible fix | A bug fix, a performance change, a dependency bump with no observable change, a documentation correction |

While the major version is `0`, [SemVer §4](https://semver.org/#spec-item-4) applies: anything may change at any time. This repository **still publishes a breaking change as a visible, documented bump**: a breaking change ships in a MINOR (`0.x.0`) release with a **Migration** bullet in its CHANGELOG subsection, never in a PATCH.

## What counts as the runtime contract

There is no Go package for another service to import, so the public API is the wire and deployment contract that callers and operators depend on.

| In scope (SemVer applies) | Out of scope (may change without a MAJOR) |
| --- | --- |
| **Public HTTP API** `docs/swagger/openapi.yaml`: 20 routes under `/api/v1` and the two probes. Method, path, documented request and response fields, status codes and `errorCode` values | Anything under `internal/` |
| **Internal HTTP API** `api/internal-openapi.yaml`: 11 routes under `/api/v1/internal` (system caller). Guarded by `make contract-breaking` | Exact `detail` wording of a problem, and the order of `validationErrors` |
| **The error format**: `application/problem+json` from `platform-gincommon`, its members (`type`, `title`, `status`, `detail`, `instance`, `traceId`, `errorCode`, `tenantId`, `timestamp`, `validationErrors`), the `type` URIs and the `errorCode` catalogue (LLD §5.10) | The database schema: migrated forward only, never part of the contract |
| **Produced events**: the 18 types on the `wf-workflow-events` SNS topic (`WorkflowInstance*`, `WorkflowTask*`), their payloads (`api/asyncapi.yaml`, `internal/eventschema`), the Glue schema names, and `recipients` on the dashboard events | Prometheus metric names beyond the observability standard's own contract (the platform and domain tiers) |
| **Consumed events**: the 7 types the service handles (`TenantStateChanged`, `MembershipRevoked`, `TenantMembershipsPurged`, `UserDeleted`, `UserAvailabilityChanged`, `DelegationStarted`, `DelegationEnded`), the internal event routes, and the dedup consumer strings `membership-execution`, `user-execution`, `connector-stream-execution` (changing one makes already-processed events apply again) | Log lines and their fields |
| **The Temporal contract**: the `Execute` workflow type, the signal and query names (`stage-transition`, `instance-pause`, `get-workflow-status`, …), the Search Attributes, the task-queue names (`wf-queue-default`, `wf-queue-<tenant>`), and the replay-compatibility of workflow code for **running instances** | Package names, interfaces and the structure of the Activities |
| **The compiled-plan schema version** the workers accept (`dsl.CurrentSchemaVersion` of `workflow-models`): a plan of another major version is refused with `409 VERSION_INVALID` | The sqlc queries and repository layout |
| **Required environment variable names and semantics** (`.env.example`; required outside dev: `DATABASE_URL`, `OUTBOX_RELAY_DATABASE_URL`, `VALKEY_ADDR`, `TEMPORAL_HOST_PORT`, `DEFINITION_SERVICE_URL`, `ELIGIBILITY_BASE_URL`, `TOKEN_SERVICE_BASE_URL`, `SNS_TOPIC_ARN`, `GLUE_REGISTRY_NAME`, …) | Optional variables' defaults, which may be retuned in a PATCH when documented |
| **`deploy/helm/values.yaml` keys** that operators set (`image.*`, `env.*`, `secret.*`, `autoscaling`, `networkPolicy`, `authorizationPolicy.internalRoutes`) | Chart internals (`_helpers.tpl`, template structure) |
| **`/healthz` and `/readyz`**: existence and meaning (`/readyz` is `503` naming the first unreachable dependency; a Valkey outage stays `200`) | The AsyncAPI page (`/asyncapi`), a documentation surface |

**Contract changes are caught by tools, not by memory.** The router/spec parity tests fail when a route and its spec differ, `make contract-breaking` fails on a breaking change to the internal API against `origin/main`, the AsyncAPI parity tests and the schema-governance checks guard the events, and `make metrics-lint` guards the metric standard. A deliberate break must still be agreed with the callers and written up in the CHANGELOG.

**The shared platform libraries are not re-exported.** `platform-gincommon`, `platform-pgcommon`, `platform-events`, `workflow-models` and `workflow-connectors` are dependencies of this module only; a caller of the service depends on the HTTP and event contract, never on a Go package here. A **major** upgrade of one of them that changes the wire contract (for example `platform-gincommon` v1 → v2 replacing the error body) is a contract change of *this* service and is versioned as one.

## Guarantees

- **Pre-`v1.0.0` (current status):** the major version is `0`, so the contract above can still change. Every such change is announced in the CHANGELOG with a Migration bullet, and a breaking one is never in a PATCH.
- **MAJOR (once `v1` ships):** no breaking change inside `v1.x`. A breaking change ships as `v2.0.0` with migration notes.
- **MINOR:** safe to redeploy without changing caller URLs, event filters or Helm values, unless you opt into the new capability.
- **PATCH:** a drop-in image replacement. Every image is CVE-scanned before it is published, so upgrade for security fixes.
- **Running instances survive an upgrade.** A workflow execution is bound to its task queue and replays its history on whatever worker picks it up, so a change to workflow code that would alter that replay is a contract change and ships behind a versioned code path.

## Supported releases

| Version | Status | Image tag | Notes |
| --- | --- | --- | --- |
| `v0.3.0` | Current release | `0.3.0` | The **breaking** move to the shared RFC 9457 problem format and `platform-gincommon` v2; see its Migration bullet |
| `v0.2.0` | Superseded | `0.2.0` | An Entitlements `404` counted apart from outages; the release workflow publishes images and the GitHub Release without a cluster |
| `v0.1.0` | Superseded | `0.1.0` | The dashboard events carry `recipients`; the delegation events read `delegate_user_id` |
| `[Unreleased]` | Next | — | Nothing yet |

The service is **not yet deployed to a live environment**. There is no support-window policy yet: once a `v1.0.0` runs in production, this section will say how long a superseded major line receives security-only fixes.

**Release `v0.3.0`.** It carries a breaking change to the error body of both HTTP APIs. Keep its Migration bullet in the release notes, and tell Org & Membership, the Definition Service, the connector worker and the frontend before it is deployed (`make contract-breaking` reports the removal of `code`).

## Consume a release

The service is consumed as images on the mesh (public `/api/v1/*` through the gateway, internal `/api/v1/internal/*` for the system callers) and as events on SNS. Do not add this module as a dependency of another Go service.

### Pull and verify the images

Only a tag publishes images: `ci.yml` builds, scans and tests the images on every pull request and merge but pushes none. Each release pushes three:

```bash
docker pull ghcr.io/bcbp-solutions-fzc-llc/workflow-execution-service-server:0.2.0
docker pull ghcr.io/bcbp-solutions-fzc-llc/workflow-execution-service-worker:0.2.0
docker pull ghcr.io/bcbp-solutions-fzc-llc/workflow-execution-service-connector-worker:0.2.0
```

Every image is signed keylessly with Sigstore Cosign (no long-lived key) by the release workflow. Verify before deploying:

```bash
cosign verify \
  --certificate-identity-regexp "^https://github\.com/BCBP-SOLUTIONS-FZC-LLC/workflow-execution-service/\.github/workflows/release\.yml@refs/tags/.*$" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  ghcr.io/bcbp-solutions-fzc-llc/workflow-execution-service-server@<digest>
```

### Image tag scheme

The image name is `<IMAGE_BASE>-<target>` with `IMAGE_BASE=ghcr.io/bcbp-solutions-fzc-llc/workflow-execution-service` and `target` one of `server`, `worker`, `connector-worker`. The image tag is the **Git tag without the leading `v`**.

| Tag pattern | Produced for | Example (from `v1.2.3`) |
| --- | --- | --- |
| `MAJOR.MINOR.PATCH` | every release | `1.2.3` |
| `latest` | every tag push, **pre-releases included** | `latest` |

There are no floating `MAJOR.MINOR` or `MAJOR` tags, and `latest` also moves on a pre-release tag, so **never pin `latest`**. Pin the exact version or the digest.

| Pin style | Use when |
| --- | --- |
| `MAJOR.MINOR.PATCH` | Production: exact reproducibility, and it enables digest verification (recommended) |
| digest `@sha256:…` | Immutable pinning; verify the Cosign signature against it |
| `latest` | Local experiments only |

### Deploy with Helm

```bash
helm upgrade workflow-execution-service ./deploy/helm \
  --install --atomic --wait --timeout 5m \
  --namespace workflow-app \
  --set image.tag=0.2.0 \
  --set secret.existingSecretName=workflow-execution-service-secrets
```

`image.tag` defaults to the chart's `appVersion` when unset, and the three Deployments take `<image.repository>-<target>:<tag>`. The chart has **one Deployment per binary** (API, worker, connector worker), each with its own PodDisruptionBudget and NetworkPolicy, HPAs for the API and the worker, and a migration Job that runs `cmd/server migrate` as a pre-install and pre-upgrade hook. The Services and ServiceAccounts have fixed names (`fullnameOverride: workflow-execution-service`), so install **one release per namespace**.

Roll one process back with `kubectl rollout undo deployment/<name>`, not `helm rollback`: Helm's history is release-scoped and would revert all three Deployments even when only one regressed.

---

## Maintainer release process

`.github/workflows/release.yml` runs on a `v*` tag push: changelog gate → validate (quality and test) → build → docker (build, push, sign; one matrix job per image) → optional deploy gate → GitHub Release.

When cutting a release:

1. **Merge** every change for the release to `main`, and confirm [Before the next tag](#supported-releases) is handled when the release carries a breaking change.
2. **Update `CHANGELOG.md`**: move `[Unreleased]` into a new `## [X.Y.Z] — YYYY-MM-DD` section (a pre-release is `## [X.Y.Z-rc.N] — …`). The `changelog-gate` job greps for `## [X.Y.Z]` and fails the whole release when it is missing, so cut it **before** tagging.
3. **Bump `deploy/helm/Chart.yaml`** `version` and `appVersion` to `X.Y.Z` in the same pull request. The release deploys with `--set image.tag`, so a stale chart does not break the release, but an operator installing the chart without `image.tag` gets the `appVersion` images: today `Chart.yaml` is still `0.1.0` while `v0.2.0` is tagged, so bump it in the next release PR.
4. **Run `make check` locally**: gofmt, lint, vet, arch-lint, metrics-lint, alerts-test, contract-breaking, the script tests and the per-package coverage gate. Then run what it does not: `make test-e2e` and `make test-compat` when you touched those flows, `make helm-lint`, `make lint-workflows`, `make vuln`.
5. **Tag the merged commit, never inside a pull request**:
   ```bash
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin vX.Y.Z
   ```
6. **The release workflow runs:**
   - `changelog-gate`: refuses a tag with no CHANGELOG entry.
   - `validate-quality` and `validate-test`: the same reusable gates `ci.yml` uses, at the tagged commit.
   - `build`: generates the sqlc code and compiles the three binaries (`make tools generate build`).
   - `docker`: builds and pushes `-server`, `-worker` and `-connector-worker` with `BUILD_VERSION` set to the version, tagged `X.Y.Z` and `latest`, then signs each by digest with Cosign and verifies the signature against the `release.yml@refs/tags/` identity.
   - `deploy-gate` (only when the repository variable `DEPLOY_GATE_ENABLED` is `true`; no cluster exists yet, so it is skipped today): a `helm upgrade --atomic` into the `production` environment (namespace `K8S_NAMESPACE`, default `workflow-app`) using the `KUBECONFIG_B64` secret, verification of the deployed image digests against what was pushed, then two two-minute gates: the API's 5xx rate below 1% and the worker's Activity-failure rate below 1%. Each Deployment can regress independently, so each has its own gate.
   - `release`: creates the GitHub Release with generated notes. It runs when `docker` succeeded and the deploy gate either succeeded or was skipped.
7. **Notify consumers** of a contract change: Org & Membership (delegation and removal routes), the Definition Service (`active-instances`), the Workflow-Events Consumer (the event routes), the connector worker, the Dashboard Stream Gateway (event payloads and `recipients`), and the frontend (the public API). Say when a migration or a required environment variable ships, and which of the three processes it affects: they deploy separately.

## Pre-release tags

| Tag pattern | Meaning |
| --- | --- |
| `vX.Y.Z-rc.N` | Release candidate; not for production unless approved |
| `vX.Y.Z-beta.N` | Early integration testing |

A pre-release tag runs the same workflow and produces signed, scanned images. Because the workflow tags `latest` on every `v*` tag, **a pre-release moves `latest` too**: never consume `latest`.

## Compatibility matrix

| workflow-execution-service | Go (`go.mod`) | Platform libraries | Workflow libraries | Temporal SDK | Event-schema tooling | Local dependencies |
| --- | --- | --- | --- | --- | --- | --- |
| Unreleased | `1.27.5` | `platform-gincommon/v2` v2.12.0, `platform-events/v2` v2.5.0, `platform-pgcommon/v2` v2.2.1 | `workflow-models/v2` v2.1.1 (compiled-plan schema version `dsl.CurrentSchemaVersion`), `workflow-connectors/v2` v2.4.0 | `go.temporal.io/sdk` v1.52.0 | `platform-schemagov` 0.4 (`SCHEMA_GOV_IMAGE`) | PostgreSQL 19, Valkey 9.2, Floci 2.6.0-compat, a Temporal server |
| `v0.3.0` | `1.26.11` | `platform-gincommon/v2` v2.8.0, `platform-events/v2` v2.4.0, `platform-pgcommon/v2` v2.1.0 | `workflow-models/v2` v2.1.1 (compiled-plan schema version `dsl.CurrentSchemaVersion`), `workflow-connectors/v2` v2.4.0 | `go.temporal.io/sdk` v1.52.0 | `platform-schemagov` 0.4 (`SCHEMA_GOV_IMAGE`) | PostgreSQL 18, Valkey 9.2, Floci 2.6.0-compat, a Temporal server |
| `v0.2.0` | `1.26.11` | `platform-gincommon` v1.6.0, `platform-events/v2` v2.3.0, `platform-pgcommon/v2` v2.0.2 | as `go.mod` of the tag | `go.temporal.io/sdk` v1.46.0 | `platform-schemagov` 0.4 | PostgreSQL 18, Valkey 8, LocalStack, a Temporal server |

None of those libraries is re-exported: a consumer of this service never needs them. Within a release the HTTP and event contract is what is compatible, not any Go package here.

## Related files

| File | Purpose |
| --- | --- |
| [CHANGELOG.md](CHANGELOG.md) | The history per version, with the dated subsections and Migration bullets |
| [CONTRIBUTING.md](CONTRIBUTING.md#releases-and-deployment) | How a change reaches `main`, and the release steps in short |
| [README.md](README.md) | Mental model, API and event overview, local development, CI summary |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Layer model, flows, failure domains, key invariants |
| [docs/lld/execution_service.md](docs/lld/execution_service.md) | The runtime contract in full; the revision history |
| [docs/swagger/openapi.yaml](docs/swagger/openapi.yaml), [api/internal-openapi.yaml](api/internal-openapi.yaml), [api/asyncapi.yaml](api/asyncapi.yaml) | The contracts this document versions |
| [.github/workflows/release.yml](.github/workflows/release.yml) | The tag-triggered release pipeline |
| [.github/workflows/ci.yml](.github/workflows/ci.yml) | Image build, Trivy scan and smoke test on every change (no push) |
| [deploy/helm/Chart.yaml](deploy/helm/Chart.yaml) | Chart version and app version |
| [go.mod](go.mod) | Module path and Go version: not a consumable package |
