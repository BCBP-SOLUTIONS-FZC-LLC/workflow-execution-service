package handler

type ErrCode string

const (
	CodeBadRequest               ErrCode = "BAD_REQUEST"
	CodeUnauthorized             ErrCode = "UNAUTHORIZED"
	CodeForbidden                ErrCode = "FORBIDDEN"
	CodeNotAssignee              ErrCode = "NOT_ASSIGNEE"
	CodeNotAuthorizedForResource ErrCode = "NOT_AUTHORIZED_FOR_RESOURCE"
	CodeTaskNotFound             ErrCode = "TASK_NOT_FOUND"
	CodeOverrideNoOp             ErrCode = "OVERRIDE_NO_OP"
	CodeRecordVersionConflict    ErrCode = "RECORD_VERSION_CONFLICT"
	CodeTaskAlreadyClaimed       ErrCode = "TASK_ALREADY_CLAIMED"
	CodeClaimNotApplicable       ErrCode = "CLAIM_NOT_APPLICABLE"
	CodeInvalidTaskState         ErrCode = "INVALID_TASK_STATE"
	CodeNodeAlreadyResolved      ErrCode = "NODE_ALREADY_RESOLVED"
	CodeAssigneeIneligible       ErrCode = "ASSIGNEE_INELIGIBLE"
	CodeUpstreamUnavailable      ErrCode = "UPSTREAM_UNAVAILABLE"
	CodePayloadTooLarge          ErrCode = "PAYLOAD_TOO_LARGE"
	CodeUnsupportedMediaType     ErrCode = "UNSUPPORTED_MEDIA_TYPE"
	CodeInternal                 ErrCode = "INTERNAL_ERROR"
	CodeTenantMismatch           ErrCode = "TENANT_MISMATCH"
	CodeIdempotencyReplay        ErrCode = "IDEMPOTENCY_KEY_REPLAY"
	CodeEventDecodeFailed        ErrCode = "EVENT_DECODE_FAILED"

	CodeInstanceNotFound        ErrCode = "INSTANCE_NOT_FOUND"
	CodeTargetNodeNotFound      ErrCode = "TARGET_NODE_NOT_FOUND"
	CodeWaitNotFound            ErrCode = "WAIT_NOT_FOUND"
	CodeNotWaiting              ErrCode = "NOT_WAITING"
	CodeDuplicateBusinessKey    ErrCode = "DUPLICATE_BUSINESS_KEY"
	CodeTenantNotActive         ErrCode = "TENANT_NOT_ACTIVE"
	CodeVersionNotPublished     ErrCode = "VERSION_NOT_PUBLISHED"
	CodeVersionInvalid          ErrCode = "VERSION_INVALID"
	CodeVersionNotFound         ErrCode = "VERSION_NOT_FOUND"
	CodeInstanceAlreadyTerminal ErrCode = "INSTANCE_ALREADY_TERMINAL"
	CodeInvalidInstanceState    ErrCode = "INVALID_INSTANCE_STATE"
	CodeForceBackNoSavedBranch  ErrCode = "FORCE_BACK_NO_SAVED_BRANCH"
	CodeOverrideMapInvalid      ErrCode = "OVERRIDE_MAP_INVALID"
	CodeTaskNotHumanActionable  ErrCode = "TASK_NOT_HUMAN_ACTIONABLE"
	CodeTaskNotConnectorTyped   ErrCode = "TASK_NOT_CONNECTOR_TYPED"
	CodeNoAutomationPrincipal   ErrCode = "NO_AUTOMATION_PRINCIPAL"
	CodeMethodNotAllowed        ErrCode = "METHOD_NOT_ALLOWED"
)

var codeTitles = map[ErrCode]string{
	CodeBadRequest:               "Bad Request",
	CodeUnauthorized:             "Unauthorized",
	CodeForbidden:                "Forbidden",
	CodeNotAssignee:              "Not Assigned",
	CodeNotAuthorizedForResource: "Not Authorized For Resource",
	CodeTaskNotFound:             "Task Not Found",
	CodeOverrideNoOp:             "Override No-Op",
	CodeRecordVersionConflict:    "Record Version Conflict",
	CodeTaskAlreadyClaimed:       "Task Already Claimed",
	CodeClaimNotApplicable:       "Claim Not Applicable",
	CodeInvalidTaskState:         "Invalid Task State",
	CodeNodeAlreadyResolved:      "Node Already Resolved",
	CodeAssigneeIneligible:       "Assignee Ineligible",
	CodeUpstreamUnavailable:      "Service Unavailable",
	CodePayloadTooLarge:          "Payload Too Large",
	CodeUnsupportedMediaType:     "Unsupported Media Type",
	CodeInternal:                 "Internal Server Error",
	CodeTenantMismatch:           "Tenant Mismatch",
	CodeIdempotencyReplay:        "Idempotency Key Replay",
	CodeEventDecodeFailed:        "Event Decode Failed",

	CodeInstanceNotFound:        "Instance Not Found",
	CodeTargetNodeNotFound:      "Target Node Not Found",
	CodeWaitNotFound:            "Wait Not Found",
	CodeNotWaiting:              "Not Waiting",
	CodeDuplicateBusinessKey:    "Duplicate Business Key",
	CodeTenantNotActive:         "Tenant Not Active",
	CodeVersionNotPublished:     "Version Not Published",
	CodeVersionInvalid:          "Version Invalid",
	CodeVersionNotFound:         "Version Not Found",
	CodeInstanceAlreadyTerminal: "Instance Already Terminal",
	CodeInvalidInstanceState:    "Invalid Instance State",
	CodeForceBackNoSavedBranch:  "Force Back No Saved Branch",
	CodeOverrideMapInvalid:      "Override Map Invalid",
	CodeTaskNotHumanActionable:  "Task Not Human Actionable",
	CodeTaskNotConnectorTyped:   "Task Not Connector Typed",
	CodeNoAutomationPrincipal:   "No Automation Principal",
	CodeMethodNotAllowed:        "Method Not Allowed",
}
