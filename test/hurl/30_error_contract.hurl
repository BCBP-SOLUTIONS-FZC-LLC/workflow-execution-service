# Every refusal is a problem document carrying errorCode and traceId.
GET {{host}}/api/v1/no-such-route
HTTP 404
[Asserts]
header "Content-Type" contains "application/problem+json"
jsonpath "$.errorCode" == "ROUTE_NOT_FOUND"
jsonpath "$.status" == 404
jsonpath "$.type" == "https://errors.company.com/platform/not-found"
jsonpath "$.instance" == "/api/v1/no-such-route"
jsonpath "$.traceId" exists

DELETE {{host}}/api/v1/instances
HTTP 405
[Asserts]
header "Content-Type" contains "application/problem+json"
header "Allow" contains "GET"
header "Allow" contains "POST"
jsonpath "$.errorCode" == "METHOD_NOT_ALLOWED"
jsonpath "$.traceId" exists

POST {{host}}/api/v1/instances
Content-Type: text/plain
`subject_id=hurl`
HTTP 415
[Asserts]
header "Content-Type" contains "application/problem+json"
jsonpath "$.errorCode" == "UNSUPPORTED_MEDIA_TYPE"

POST {{host}}/api/v1/instances
Content-Type: application/json
`{not json`
HTTP 400
[Asserts]
header "Content-Type" contains "application/problem+json"
jsonpath "$.errorCode" == "VALIDATION_FAILED"
jsonpath "$.detail" == "The request body is not valid JSON."
jsonpath "$.traceId" exists

POST {{host}}/api/v1/instances
{"subject_id":"hurl-subject-{{run}}","business_key":"contract-{{run}}","workflow_version_id":"not-a-uuid"}
HTTP 400
[Asserts]
jsonpath "$.errorCode" == "BAD_REQUEST"
jsonpath "$.validationErrors[0].field" == "workflow_version_id"

POST {{host}}/api/v1/instances
{"subject_id":"hurl-subject-{{run}}","business_key":"contract-{{run}}","workflow_version_id":"{{version_id}}","surprise":1}
HTTP 400
[Asserts]
jsonpath "$.errorCode" == "VALIDATION_FAILED"
jsonpath "$.validationErrors[0].field" == "surprise"

POST {{host}}/api/v1/instances
{"subject_id":"x","business_key":"contract-{{run}}","workflow_version_id":"{{version_id}}"}
HTTP 400
[Asserts]
jsonpath "$.errorCode" == "VALIDATION_FAILED"
jsonpath "$.validationErrors[0].field" == "subject_id"

POST {{host}}/api/v1/instances
{"subject_id":"hurl-subject-{{run}}","business_key":"contract-{{run}}","workflow_version_id":"018f2d3c-0000-7000-8000-00000000dead"}
HTTP 404
[Asserts]
jsonpath "$.errorCode" == "VERSION_NOT_FOUND"

GET {{host}}/api/v1/instances/not-a-uuid
HTTP 400
[Asserts]
jsonpath "$.errorCode" == "BAD_REQUEST"

GET {{host}}/api/v1/instances/018f2d3c-0000-7000-8000-00000000dead
HTTP 404
[Asserts]
header "Content-Type" contains "application/problem+json"
jsonpath "$.errorCode" == "INSTANCE_NOT_FOUND"
jsonpath "$.traceId" exists

POST {{host}}/api/v1/instances
{"subject_id":"hurl-subject-{{run}}","business_key":"contract-{{run}}","workflow_version_id":"{{version_id}}"}
HTTP 201
[Captures]
instance_id: jsonpath "$.id"

# The same request again is a replay and returns the live instance.
POST {{host}}/api/v1/instances
{"subject_id":"hurl-subject-{{run}}","business_key":"contract-{{run}}","workflow_version_id":"{{version_id}}"}
HTTP 201
[Asserts]
jsonpath "$.id" == {{instance_id}}

# A different context under the same business key is a conflict.
POST {{host}}/api/v1/instances
{"subject_id":"hurl-subject-{{run}}","business_key":"contract-{{run}}","workflow_version_id":"{{version_id}}","context_json":{"other":1}}
HTTP 409
[Asserts]
header "Content-Type" contains "application/problem+json"
jsonpath "$.errorCode" == "DUPLICATE_BUSINESS_KEY"

POST {{host}}/api/v1/instances/{{instance_id}}/pause
{"record_version":999999}
HTTP 409
[Asserts]
jsonpath "$.errorCode" == "RECORD_VERSION_CONFLICT"

POST {{host}}/api/v1/instances/{{instance_id}}/cancel
{"reason":"   ","record_version":1}
HTTP 400
[Asserts]
jsonpath "$.errorCode" == "VALIDATION_FAILED"
jsonpath "$.validationErrors[0].field" == "reason"

POST {{host}}/api/v1/instances
{"subject_id":"hurl-nul-\u0000-{{run}}","business_key":"contract-{{run}}","workflow_version_id":"{{version_id}}"}
HTTP 400
[Asserts]
jsonpath "$.errorCode" == "BAD_REQUEST"

GET {{host}}/api/v1/instances?limit=99999999999999999999
HTTP 200
[Asserts]
jsonpath "$.items" exists

POST {{host}}/api/v1/instances/{{instance_id}}/terminate
{"reason":"contract scenario cleanup"}
HTTP 200
[Asserts]
jsonpath "$.message" == "action completed"
