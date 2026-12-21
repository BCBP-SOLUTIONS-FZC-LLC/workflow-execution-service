package handler

import (
	"encoding/json"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

func (h *Handler) InternalListTasks(c *gin.Context) {
	tenantID, ok := internalIDQuery(c, "tenant_id")
	if !ok {
		return
	}
	result, ok := h.listTasks(c, tenantID, systemCallerScope)
	if !ok {
		return
	}
	instanceIDs := make([]uuid.UUID, len(result.Items))
	for i, t := range result.Items {
		instanceIDs[i] = t.WorkflowInstanceID
	}
	subjects, err := h.subjects.OfInstances(c.Request.Context(), tenantID, instanceIDs)
	if err != nil {
		errResponse(c, err)
		return
	}
	listed := toTaskListItemResps(result.Items)
	items := make([]internalTaskListItemResp, len(listed))
	for i, item := range listed {
		subject := subjects[result.Items[i].WorkflowInstanceID]
		items[i] = internalTaskListItemResp{taskListItemResp: item, SubjectID: subject.SubjectID, BusinessKey: subject.BusinessKey}
	}
	c.JSON(http.StatusOK, internalTasksListResp{Items: items, NextCursor: result.NextCursor})
}

// internalTaskListItemResp adds the Tender id and Stage id the Tender Reporting Service reads (execution LLD §5.2).
type internalTaskListItemResp struct {
	taskListItemResp
	SubjectID   string `json:"subject_id"`
	BusinessKey string `json:"business_key"`
}

type internalTasksListResp struct {
	Items      []internalTaskListItemResp `json:"items"`
	NextCursor string                     `json:"next_cursor,omitempty"`
}

func (h *Handler) InternalGetTask(c *gin.Context) {
	tenantID, ok := internalIDQuery(c, "tenant_id")
	if !ok {
		return
	}
	h.writeTask(c, tenantID, systemCallerScope)
}

type internalCompleteTaskReq struct {
	TenantID          uuid.UUID       `json:"tenant_id" binding:"required"`
	CompletedByUserID uuid.UUID       `json:"completed_by_user_id" binding:"required"`
	ResultJSON        json.RawMessage `json:"result_json"`
	RecordVersion     int64           `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) InternalCompleteTask(c *gin.Context) {
	taskID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req internalCompleteTaskReq
	if !bindInternalJSON(c, &req) {
		return
	}
	if len(req.ResultJSON) > 0 && !isJSONObject(req.ResultJSON) {
		writeInvalidParam(c, "result_json", "result_json must be a JSON object")
		return
	}
	ctx := c.Request.Context()
	if !allowTenderOnly(c, func() (port.SubjectType, error) { return h.subjectTypes.OfTask(ctx, req.TenantID, taskID) }) {
		return
	}
	task, err := h.tasks.CompleteByService(ctx, req.TenantID, taskID, req.CompletedByUserID, req.ResultJSON, req.RecordVersion)
	if err != nil {
		errResponse(c, err)
		return
	}
	c.JSON(http.StatusAccepted, toTaskResp(task))
}

func allowTenderOnly(c *gin.Context, subjectTypeOf func() (port.SubjectType, error)) bool {
	subjectType, err := subjectTypeOf()
	if err != nil {
		errResponse(c, err)
		return false
	}
	if subjectType != port.SubjectTypeTender {
		writeProblem(c, http.StatusForbidden, CodeForbidden, "the instance does not run for a Tender", nil)
		return false
	}
	return true
}
