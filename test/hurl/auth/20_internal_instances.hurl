# The Tender Service's calls on a Stage instance, as the system caller with tenant_id in the query or body.
# The start goes through the public route with the gateway's headers; every other request is the system caller's.
# A browser is refused; the mesh names the Tender Service in X-Forwarded-Client-Cert.
POST {{host}}/api/v1/instances
X-Tenant-Id: {{tenant}}
X-User-Id: {{user}}
X-Tenant-Roles: tenant_admin
X-Plan: enterprise
{"subject_id":"hurl-internal-{{run}}","business_key":"stage-{{run}}","workflow_version_id":"{{version_id}}","base_date":"2026-12-20T09:00:00Z","subject_type":"tender"}
HTTP 403
[Asserts]
jsonpath "$.errorCode" == "FORBIDDEN"

POST {{host}}/api/v1/instances
X-Tenant-Id: {{tenant}}
X-User-Id: {{user}}
X-Tenant-Roles: tenant_admin
X-Plan: enterprise
X-Forwarded-Client-Cert: URI=spiffe://cluster.local/ns/tender-app/sa/tender-service
{"subject_id":"hurl-internal-{{run}}","business_key":"stage-{{run}}","workflow_version_id":"{{version_id}}","base_date":"2026-12-20T09:00:00Z","subject_type":"tender"}
HTTP 201
[Captures]
instance_id: jsonpath "$.id"
[Asserts]
jsonpath "$.subject_type" == "tender"
jsonpath "$.base_date" toDate "%+" format "%Y-%m-%dT%H:%M:%SZ" == "2026-12-20T09:00:00Z"

GET {{host}}/api/v1/internal/instances
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
[QueryStringParams]
tenant_id: {{tenant}}
subject_id: hurl-internal-{{run}}
business_key: stage-{{run}}
HTTP 200
[Asserts]
jsonpath "$.items" count == 1
jsonpath "$.items[0].id" == {{instance_id}}

GET {{host}}/api/v1/internal/instances
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
[QueryStringParams]
tenant_id: {{tenant}}
subject_id: hurl-internal-{{run}}
business_key: another-stage-{{run}}
HTTP 200
[Asserts]
jsonpath "$.items" count == 0

GET {{host}}/api/v1/internal/instances/{{instance_id}}
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
HTTP 400
[Asserts]
header "Content-Type" contains "application/problem+json"

GET {{host}}/api/v1/internal/instances/{{instance_id}}
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
[Options]
retry: 15
retry-interval: 1s
[QueryStringParams]
tenant_id: {{tenant}}
HTTP 200
[Captures]
record_version: jsonpath "$.record_version"
[Asserts]
jsonpath "$.status" == "RUNNING"
jsonpath "$.tasks" count == 1

POST {{host}}/api/v1/internal/instances/{{instance_id}}/pause
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
Idempotency-Key: hurl-internal-pause-{{run}}
{"tenant_id":"{{tenant}}","record_version":{{record_version}},"reason":"stage retry"}
HTTP 202
[Asserts]
jsonpath "$.message" == "signal accepted"

GET {{host}}/api/v1/internal/instances/{{instance_id}}
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
[Options]
retry: 15
retry-interval: 1s
[QueryStringParams]
tenant_id: {{tenant}}
HTTP 200
[Captures]
record_version: jsonpath "$.record_version"
[Asserts]
jsonpath "$.status" == "PAUSED"

POST {{host}}/api/v1/internal/instances/{{instance_id}}/resume
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
Idempotency-Key: hurl-internal-resume-{{run}}
{"tenant_id":"{{tenant}}","record_version":{{record_version}}}
HTTP 202

GET {{host}}/api/v1/internal/instances/{{instance_id}}
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
[Options]
retry: 15
retry-interval: 1s
[QueryStringParams]
tenant_id: {{tenant}}
HTTP 200
[Captures]
record_version: jsonpath "$.record_version"
[Asserts]
jsonpath "$.status" == "RUNNING"

POST {{host}}/api/v1/internal/instances/{{instance_id}}/base-date
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
Idempotency-Key: hurl-internal-base-date-{{run}}
{"tenant_id":"{{tenant}}","record_version":{{record_version}},"base_date":"2027-01-15T09:00:00Z"}
HTTP 202

GET {{host}}/api/v1/internal/instances/{{instance_id}}
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
[Options]
retry: 15
retry-interval: 1s
[QueryStringParams]
tenant_id: {{tenant}}
HTTP 200
[Captures]
record_version: jsonpath "$.record_version"
[Asserts]
jsonpath "$.base_date" toDate "%+" format "%Y-%m-%dT%H:%M:%SZ" == "2027-01-15T09:00:00Z"

POST {{host}}/api/v1/internal/instances/{{instance_id}}/cancel
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
{"tenant_id":"{{tenant}}","record_version":{{record_version}}}
HTTP 400

POST {{host}}/api/v1/internal/instances/{{instance_id}}/cancel
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
Idempotency-Key: hurl-internal-cancel-{{run}}
{"tenant_id":"{{tenant}}","record_version":{{record_version}},"reason":"stage closed"}
HTTP 202

GET {{host}}/api/v1/internal/instances/{{instance_id}}
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
[Options]
retry: 15
retry-interval: 1s
[QueryStringParams]
tenant_id: {{tenant}}
HTTP 200
[Captures]
record_version: jsonpath "$.record_version"
[Asserts]
jsonpath "$.status" == "TERMINATED"

POST {{host}}/api/v1/internal/instances/{{instance_id}}/pause
X-User-Id: {{user}}
X-Tenant-Roles: iam-system
{"tenant_id":"{{tenant}}","record_version":{{record_version}}}
HTTP 409
[Asserts]
jsonpath "$.errorCode" == "INSTANCE_ALREADY_TERMINAL"

# The public routes refuse the system caller, and the internal routes refuse a gateway user.
GET {{host}}/api/v1/internal/instances/{{instance_id}}
X-Tenant-Id: {{tenant}}
X-User-Id: {{user}}
X-Tenant-Roles: tenant_admin
[QueryStringParams]
tenant_id: {{tenant}}
HTTP 401
