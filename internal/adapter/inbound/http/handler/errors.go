package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"

	adapterhttp "github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/http"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/observability"
)

const problemDomain = "execution"

// platformTypes are the codes the shared library already defines a type for; every other code is an Execution
// domain type registered with problem.MustType, so its URI stays stable (platform-gincommon problem-details).
var platformTypes = map[ErrCode]problem.Type{
	CodeBadRequest:           problem.TypeBadRequest,
	CodeUnauthorized:         problem.TypeUnauthorized,
	CodeForbidden:            problem.TypeForbidden,
	CodeMethodNotAllowed:     problem.TypeMethodNotAllowed,
	CodePayloadTooLarge:      problem.TypePayloadTooLarge,
	CodeUnsupportedMediaType: problem.TypeUnsupportedMediaType,
	CodeInternal:             problem.TypeInternalError,
}

type domainTypeKey struct {
	code   ErrCode
	status int
}

var domainTypes sync.Map

func problemType(status int, code ErrCode) problem.Type {
	if t, ok := platformTypes[code]; ok && t.Status == status {
		return t
	}
	key := domainTypeKey{code: code, status: status}
	if t, ok := domainTypes.Load(key); ok {
		return t.(problem.Type)
	}
	title := codeTitles[code]
	if title == "" {
		title = http.StatusText(status)
	}
	slug := strings.ToLower(strings.ReplaceAll(string(code), "_", "-"))
	t, _ := domainTypes.LoadOrStore(key, problem.MustType(problemDomain, slug, title, status, string(code)))
	return t.(problem.Type)
}

type invalidParam struct {
	Name   string
	Reason string
}

func newProblem(status int, code ErrCode, detail string, params []invalidParam) *problem.Error {
	fields := make([]problem.FieldError, len(params))
	for i, p := range params {
		fields[i] = problem.FieldError{Field: p.Name, Message: p.Reason}
	}
	return problem.NewError(problemType(status, code), detail).WithFields(fields...)
}

func writeProblem(c *gin.Context, status int, code ErrCode, detail string, params []invalidParam) {
	gincommon.AbortWithProblem(c, newProblem(status, code, detail, params))
}

func bindErrResponse(c *gin.Context, err error) {
	gincommon.AbortWithProblem(c, bindProblem(err))
}

func bindProblem(err error) *problem.Error {
	if unknown, ok := errors.AsType[*unknownFieldsError](err); ok {
		fields := make([]problem.FieldError, len(unknown.names))
		for i, name := range unknown.names {
			fields[i] = problem.FieldError{Field: name, Message: "is not a known field"}
		}
		err = problem.NewValidationError(fields...).WithCause(err)
	} else if errors.Is(err, errTrailingData) {
		trailing := problem.NewValidationError().WithCause(err)
		trailing.Detail = "The request body has data after the JSON value."
		err = trailing
	}
	return gincommon.BindingError(err)
}

func SpecUnavailable(c *gin.Context) {
	writeProblem(c, http.StatusInternalServerError, CodeInternal, "the AsyncAPI document is unavailable", nil)
}

var errTrailingData = errors.New("request body has data after its JSON value")

const maxEchoedFieldName = 64

func bindStrictJSON(c *gin.Context, obj any) error {
	if c.Request == nil || c.Request.Body == nil {
		return capFieldNames(gincommon.StrictShouldBindJSON(c, obj))
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return fmt.Errorf("read request body: %w", err)
	}
	if len(bytes.TrimSpace(body)) > 0 {
		if err := checkFieldCase(body, obj); err != nil {
			return err
		}
	}
	c.Request.Body = io.NopCloser(bytes.NewReader(body))
	return capFieldNames(gincommon.StrictShouldBindJSON(c, obj))
}

func capFieldNames(err error) error {
	p, ok := errors.AsType[*problem.Error](err)
	if !ok {
		return err
	}
	for i, f := range p.ValidationErrors {
		p.ValidationErrors[i].Field = truncateFieldName(f.Field)
	}
	return p
}

func bindInternalStrictJSON(c *gin.Context, obj any) error {
	body, err := readBindBody(c)
	if err != nil {
		return err
	}
	if err := checkFieldCase(body, obj); err != nil {
		return err
	}
	return decodeTolerant(body, obj)
}

func readBindBody(c *gin.Context) ([]byte, error) {
	if c.Request == nil || c.Request.Body == nil {
		return nil, errors.New("invalid request")
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return nil, fmt.Errorf("read request body: %w", err)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, fmt.Errorf("decode request body: %w", io.EOF)
	}
	return body, nil
}

func decodeTolerant(body []byte, obj any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(obj); err != nil {
		return fmt.Errorf("decode request body: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errTrailingData
	}
	if err := binding.Validator.ValidateStruct(obj); err != nil {
		return fmt.Errorf("validate request body: %w", err)
	}
	return nil
}

func errResponse(c *gin.Context, err error) {
	_ = c.Error(err)
	writeMappedProblem(c, err)
}

// writeMappedProblem answers err without attaching it to the request, for a caller that logs the cause itself.
func writeMappedProblem(c *gin.Context, err error) {
	status, code, detail := mapErr(err)
	if dependency := upstreamDependency(err); dependency != "" {
		observability.IncCounterVec(observability.UpstreamDependencyErrorsTotal, dependency)
	}
	gincommon.AbortWithProblem(c, mappedProblem(err, status, code, detail, invalidParamsFor(err)))
}

func mappedProblem(err error, status int, code ErrCode, detail string, params []invalidParam) *problem.Error {
	if status == http.StatusInternalServerError && code == CodeInternal {
		return problem.FromError(err)
	}
	return newProblem(status, code, detail, params)
}

func invalidParamsFor(err error) []invalidParam {
	var ineligible *port.AssigneeIneligibleError
	if errors.As(err, &ineligible) {
		params := make([]invalidParam, len(ineligible.Nodes))
		for i, node := range ineligible.Nodes {
			params[i] = invalidParam{Name: node, Reason: "assignee ineligible"}
		}
		return params
	}
	return nil
}

func upstreamDependency(err error) string {
	if errors.Is(err, adapterhttp.ErrTokenServiceUnavailable) {
		return "token_service"
	}
	if errors.Is(err, port.ErrDefinitionUnavailable) || errors.Is(err, port.ErrDefinitionRejected) {
		return "definition_service"
	}
	if errors.Is(err, adapterhttp.ErrUpstreamUnavailable) || errors.Is(err, port.ErrEligibilityAnswerCount) {
		return "iam"
	}
	return ""
}

type refusal struct {
	sentinel error
	status   int
	code     ErrCode
}

// refusals answer with the sentinel's own text as the detail; a wrapped cause (SDK text, channel names) stays out of the body.
var refusals = []refusal{
	{port.ErrTaskNotFound, http.StatusNotFound, CodeTaskNotFound},
	{port.ErrNotAssignee, http.StatusForbidden, CodeNotAssignee},
	{port.ErrNotAuthorizedForRead, http.StatusForbidden, CodeNotAuthorizedForResource},
	{port.ErrRecordVersionConflict, http.StatusConflict, CodeRecordVersionConflict},
	{port.ErrTaskAlreadyClaimed, http.StatusConflict, CodeTaskAlreadyClaimed},
	{port.ErrClaimNotApplicable, http.StatusConflict, CodeClaimNotApplicable},
	{port.ErrInvalidTaskState, http.StatusConflict, CodeInvalidTaskState},
	{port.ErrNodeAlreadyResolved, http.StatusConflict, CodeNodeAlreadyResolved},
	{port.ErrTenantMismatch, http.StatusForbidden, CodeTenantMismatch},
	{port.ErrIdempotencyKeyReplay, http.StatusConflict, CodeIdempotencyReplay},
	{port.ErrOverrideNoOp, http.StatusBadRequest, CodeOverrideNoOp},
	{port.ErrAnswerVariablesInvalid, http.StatusBadRequest, CodeBadRequest},
	{port.ErrInstanceNotFound, http.StatusNotFound, CodeInstanceNotFound},
	{port.ErrTargetNodeNotFound, http.StatusConflict, CodeTargetNodeNotFound},
	{port.ErrWaitNotFound, http.StatusNotFound, CodeWaitNotFound},
	{port.ErrNotWaiting, http.StatusConflict, CodeNotWaiting},
	{port.ErrDuplicateBusinessKey, http.StatusConflict, CodeDuplicateBusinessKey},
	{port.ErrTenantNotActive, http.StatusConflict, CodeTenantNotActive},
	{port.ErrVersionNotPublished, http.StatusConflict, CodeVersionNotPublished},
	{port.ErrVersionInvalid, http.StatusConflict, CodeVersionInvalid},
	{port.ErrVersionNotFound, http.StatusNotFound, CodeVersionNotFound},
	{port.ErrInstanceAlreadyTerminal, http.StatusConflict, CodeInstanceAlreadyTerminal},
	{port.ErrInvalidInstanceState, http.StatusConflict, CodeInvalidInstanceState},
	{port.ErrWorkflowNotFound, http.StatusConflict, CodeInvalidInstanceState},
	{port.ErrForceBackNoSavedBranch, http.StatusConflict, CodeForceBackNoSavedBranch},
	{port.ErrOverrideMapInvalid, http.StatusUnprocessableEntity, CodeOverrideMapInvalid},
	{port.ErrAssigneeIneligible, http.StatusUnprocessableEntity, CodeAssigneeIneligible},
	{port.ErrTaskNotHumanActionable, http.StatusConflict, CodeTaskNotHumanActionable},
	{port.ErrTaskNotConnectorTyped, http.StatusConflict, CodeTaskNotConnectorTyped},
	{port.ErrNoAutomationPrincipal, http.StatusConflict, CodeNoAutomationPrincipal},
}

// actionableRefusals are wrapped by the service with text built from the request (why the target was refused,
// which node key is invalid), so the caller gets that text to act on.
var actionableRefusals = map[error]bool{
	port.ErrTargetNodeNotFound: true,
	port.ErrOverrideMapInvalid: true,
}

func mapRefusal(err error) (status int, code ErrCode, detail string, ok bool) {
	for _, r := range refusals {
		if errors.Is(err, r.sentinel) {
			detail = r.sentinel.Error()
			if actionableRefusals[r.sentinel] {
				detail = err.Error()
			}
			if ineligible, typed := errors.AsType[*port.AssigneeIneligibleError](err); typed {
				detail = ineligible.Error()
			}
			return r.status, r.code, detail, true
		}
	}
	return 0, "", "", false
}

func mapErr(err error) (status int, code ErrCode, detail string) {
	if errors.Is(err, port.ErrUserPauseIncomplete) {
		return http.StatusServiceUnavailable, CodeUpstreamUnavailable, "some of the user's instances could not be paused; retry the call"
	}
	if status, code, detail, ok := mapRefusal(err); ok {
		return status, code, detail
	}
	switch {
	case errors.Is(err, port.ErrCallbackInFlight):
		return http.StatusServiceUnavailable, CodeUpstreamUnavailable, "an earlier attempt is still in progress; retry later"
	case errors.Is(err, port.ErrEligibilityAnswerCount):
		return http.StatusServiceUnavailable, CodeUpstreamUnavailable, "the eligibility check did not answer every assignee; retry the call"
	case errors.Is(err, adapterhttp.ErrUpstreamUnavailable):
		return http.StatusServiceUnavailable, CodeUpstreamUnavailable, "an upstream service could not serve the request"
	case errors.Is(err, port.ErrDefinitionUnavailable), errors.Is(err, port.ErrDefinitionRejected):
		return http.StatusServiceUnavailable, CodeUpstreamUnavailable, "the Definition Service could not serve the workflow version"
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, CodeUpstreamUnavailable, "request timed out"
	case errors.Is(err, port.ErrTemporalUnavailable):
		return http.StatusServiceUnavailable, CodeUpstreamUnavailable, "the workflow engine could not take the request; retry it"
	default:
		return http.StatusInternalServerError, CodeInternal, "an unexpected error occurred"
	}
}
