package handler

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/observability"
)

type taskResp struct {
	ID                 uuid.UUID  `json:"id"`
	WorkflowInstanceID uuid.UUID  `json:"workflow_instance_id"`
	TenantID           uuid.UUID  `json:"tenant_id"`
	NodeKey            string     `json:"node_key"`
	TaskType           string     `json:"task_type"`
	DepartmentID       uuid.UUID  `json:"department_id"`
	Status             string     `json:"status"`
	RecordVersion      int64      `json:"record_version"`
	AssigneeMode       string     `json:"assignee_mode"`
	AssigneeCount      *int       `json:"assignee_count,omitempty"`
	DueAt              *time.Time `json:"due_at,omitempty"`
	DeferredFromTaskID *uuid.UUID `json:"deferred_from_task_id,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
	CompletedAt        *time.Time `json:"completed_at,omitempty"`
}

type taskAssignmentResp struct {
	ID          uuid.UUID       `json:"id"`
	UserID      uuid.UUID       `json:"user_id"`
	AssignedBy  *uuid.UUID      `json:"assigned_by,omitempty"`
	Reason      string          `json:"reason,omitempty"`
	IsLead      bool            `json:"is_lead"`
	IsActive    bool            `json:"is_active"`
	AssignedAt  *time.Time      `json:"assigned_at,omitempty"`
	ClaimedAt   *time.Time      `json:"claimed_at,omitempty"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
	ResultJSON  json.RawMessage `json:"result_json,omitempty"`
	VacatedAt   *time.Time      `json:"vacated_at,omitempty"`
}

type taskDetailResp struct {
	taskResp
	PayloadJSON json.RawMessage      `json:"payload_json,omitempty"`
	Assignments []taskAssignmentResp `json:"assignments"`
}

type activeUserTaskResp struct {
	TaskID             uuid.UUID `json:"task_id"`
	WorkflowInstanceID uuid.UUID `json:"workflow_instance_id"`
	NodeKey            string    `json:"node_key"`
	UserID             uuid.UUID `json:"user_id"`
	DepartmentID       uuid.UUID `json:"department_id"`
	Status             string    `json:"status"`
	RecordVersion      int64     `json:"record_version"`
}

type taskListItemResp struct {
	taskResp
	Assignments []taskAssignmentResp `json:"assignments"`
}

type tasksListResp struct {
	Items      []taskListItemResp `json:"items"`
	NextCursor string             `json:"next_cursor,omitempty"`
}

type activeUserTasksListResp struct {
	Items      []activeUserTaskResp `json:"items"`
	NextCursor string               `json:"next_cursor,omitempty"`
}

func toTaskResp(t *port.Task) taskResp {
	var assigneeCount *int
	if !t.AssigneeCountUnavailable {
		assigneeCount = &t.AssigneeCount
	}
	return taskResp{
		ID:                 t.ID,
		WorkflowInstanceID: t.WorkflowInstanceID,
		TenantID:           t.TenantID,
		NodeKey:            t.NodeKey,
		TaskType:           t.TaskType,
		DepartmentID:       t.DepartmentID,
		Status:             string(t.Status),
		RecordVersion:      t.RecordVersion,
		AssigneeMode:       t.AssigneeMode,
		AssigneeCount:      assigneeCount,
		DueAt:              t.DueAt,
		DeferredFromTaskID: t.DeferredFromTaskID,
		CreatedAt:          t.CreatedAt,
		CompletedAt:        t.CompletedAt,
	}
}

func toTaskAssignmentResp(a *port.TaskAssignment) taskAssignmentResp {
	return taskAssignmentResp{
		ID:          a.ID,
		UserID:      a.UserID,
		AssignedBy:  a.AssignedBy,
		Reason:      a.Reason,
		IsLead:      a.IsLead,
		IsActive:    a.IsActive,
		AssignedAt:  a.AssignedAt,
		ClaimedAt:   a.ClaimedAt,
		CompletedAt: a.CompletedAt,
		ResultJSON:  a.ResultJSON,
		VacatedAt:   a.VacatedAt,
	}
}

func toTaskAssignmentResps(assignments []*port.TaskAssignment) []taskAssignmentResp {
	out := make([]taskAssignmentResp, len(assignments))
	for i, a := range assignments {
		out[i] = toTaskAssignmentResp(a)
	}
	return out
}

func toActiveUserTaskResp(t *port.ActiveUserTask) activeUserTaskResp {
	return activeUserTaskResp{
		TaskID:             t.TaskID,
		WorkflowInstanceID: t.WorkflowInstanceID,
		NodeKey:            t.NodeKey,
		UserID:             t.UserID,
		DepartmentID:       t.DepartmentID,
		Status:             string(t.Status),
		RecordVersion:      t.RecordVersion,
	}
}

func readScope(c *gin.Context, callerUserID uuid.UUID) port.ReadScope {
	return port.ReadScope{
		CallerUserID:    callerUserID,
		Departments:     callerDepartments(c),
		IsAdmin:         isAdmin(c),
		TenderInstances: holdsRole(c, func(role string) bool { return role == tenderAdminRole }),
	}
}

var knownTaskStatuses = map[port.TaskStatus]bool{
	port.TaskStatusReady:      true,
	port.TaskStatusInProgress: true,
	port.TaskStatusCompleted:  true,
	port.TaskStatusDeferred:   true,
	port.TaskStatusFailed:     true,
	port.TaskStatusSuperseded: true,
}

func parseTaskFilter(c *gin.Context) (port.TaskFilter, bool) {
	var filter port.TaskFilter
	if v := c.Query("status"); v != "" {
		s := port.TaskStatus(v)
		if !knownTaskStatuses[s] {
			writeInvalidParam(c, "status", "invalid status query parameter")
			return filter, false
		}
		filter.Status = &s
	}
	if v := c.Query("instance_id"); v != "" {
		id, err := uuid.Parse(v)
		if err != nil {
			writeProblem(c, http.StatusBadRequest, CodeBadRequest, "invalid instance_id query parameter", nil)
			return filter, false
		}
		filter.WorkflowInstanceID = &id
	}
	if v := c.Query("department_id"); v != "" {
		id, err := uuid.Parse(v)
		if err != nil {
			writeProblem(c, http.StatusBadRequest, CodeBadRequest, "invalid department_id query parameter", nil)
			return filter, false
		}
		filter.DepartmentID = &id
	}
	if v := c.Query("assignee_user_id"); v != "" {
		id, err := uuid.Parse(v)
		if err != nil {
			writeProblem(c, http.StatusBadRequest, CodeBadRequest, "invalid assignee_user_id query parameter", nil)
			return filter, false
		}
		filter.AssigneeUserID = &id
	}
	if v := c.Query("due_before"); v != "" {
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			writeProblem(c, http.StatusBadRequest, CodeBadRequest, "invalid due_before query parameter", nil)
			return filter, false
		}
		filter.DueBefore = &t
	}
	if v := c.Query("include_vacated"); v != "" {
		if v != "true" && v != "false" {
			writeInvalidParam(c, "include_vacated", "invalid include_vacated query parameter")
			return filter, false
		}
		include := v == "true"
		if include && filter.AssigneeUserID == nil {
			writeInvalidParam(c, "include_vacated", "include_vacated requires assignee_user_id")
			return filter, false
		}
		filter.IncludeVacated = include
	}
	return filter, true
}

func (h *Handler) ListTasks(c *gin.Context) {
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	result, ok := h.listTasks(c, tenantID, readScope(c, userID))
	if !ok {
		return
	}
	c.JSON(http.StatusOK, tasksListResp{Items: toTaskListItemResps(result.Items), NextCursor: result.NextCursor})
}

// listTasks answers the request with the error itself and reports false when the query is refused or the read fails.
func (h *Handler) listTasks(c *gin.Context, tenantID uuid.UUID, scope port.ReadScope) (port.PageResult[*port.Task], bool) {
	filter, ok := parseTaskFilter(c)
	if !ok {
		return port.PageResult[*port.Task]{}, false
	}

	page, ok := pageParams(c)
	if !ok {
		return port.PageResult[*port.Task]{}, false
	}
	result, err := h.tasks.List(c.Request.Context(), tenantID, scope, filter, page)
	if err != nil {
		errResponse(c, err)
		return port.PageResult[*port.Task]{}, false
	}
	return result, true
}

func toTaskListItemResps(tasks []*port.Task) []taskListItemResp {
	items := make([]taskListItemResp, len(tasks))
	for i, t := range tasks {
		items[i] = taskListItemResp{taskResp: toTaskResp(t), Assignments: toTaskAssignmentResps(t.Assignments)}
	}
	return items
}

func (h *Handler) GetTask(c *gin.Context) {
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	h.writeTask(c, tenantID, readScope(c, userID))
}

func (h *Handler) writeTask(c *gin.Context, tenantID uuid.UUID, scope port.ReadScope) {
	taskID, ok := parseIDParam(c)
	if !ok {
		return
	}

	task, assignments, err := h.tasks.Get(c.Request.Context(), tenantID, taskID, scope)
	if err != nil {
		errResponse(c, err)
		return
	}

	c.JSON(http.StatusOK, taskDetailResp{taskResp: toTaskResp(task), PayloadJSON: task.ExtrasJSON, Assignments: toTaskAssignmentResps(assignments)})
}

type claimReq struct {
	RecordVersion int64 `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) ClaimTask(c *gin.Context) {
	start := time.Now()
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	taskID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req claimReq
	if !bindJSON(c, &req) {
		return
	}

	task, err := h.tasks.Claim(c.Request.Context(), tenantID, taskID, userID, req.RecordVersion)
	if err != nil {
		errResponse(c, err)
		return
	}
	observability.ObserveHistogramVec(observability.TaskSignalDurationSeconds, time.Since(start).Seconds(), "claim")
	c.JSON(http.StatusAccepted, toTaskResp(task))
}

type completeReq struct {
	ResultJSON    json.RawMessage `json:"result_json"`
	RecordVersion int64           `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) CompleteTask(c *gin.Context) {
	start := time.Now()
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	taskID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req completeReq
	if !bindJSON(c, &req) {
		return
	}
	if len(req.ResultJSON) > 0 && !isJSONObject(req.ResultJSON) {
		writeInvalidParam(c, "result_json", "result_json must be a JSON object")
		return
	}

	task, err := h.tasks.Complete(c.Request.Context(), tenantID, taskID, userID, req.ResultJSON, req.RecordVersion)
	if err != nil {
		errResponse(c, err)
		return
	}
	observability.ObserveHistogramVec(observability.TaskSignalDurationSeconds, time.Since(start).Seconds(), "complete")
	c.JSON(http.StatusAccepted, toTaskResp(task))
}

func isJSONObject(raw json.RawMessage) bool {
	return len(raw) > 0 && raw[0] == '{'
}

type deferReq struct {
	Reason        string `json:"reason" binding:"max=500"`
	RecordVersion int64  `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) DeferTask(c *gin.Context) {
	start := time.Now()
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	taskID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req deferReq
	if !bindJSON(c, &req) {
		return
	}

	task, err := h.tasks.Defer(c.Request.Context(), tenantID, taskID, userID, req.Reason, req.RecordVersion)
	if err != nil {
		errResponse(c, err)
		return
	}
	observability.ObserveHistogramVec(observability.TaskSignalDurationSeconds, time.Since(start).Seconds(), "defer")
	c.JSON(http.StatusOK, toTaskResp(task))
}

type reassignReq struct {
	NewUserID     uuid.UUID `json:"new_user_id" binding:"required"`
	RecordVersion int64     `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) ReassignTask(c *gin.Context) {
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	taskID, ok := h.requireTaskAdmin(c, tenantID)
	if !ok {
		return
	}
	var req reassignReq
	if !bindJSON(c, &req) {
		return
	}

	task, err := h.tasks.Reassign(c.Request.Context(), tenantID, taskID, userID, req.NewUserID, req.RecordVersion)
	if err != nil {
		errResponse(c, err)
		return
	}
	c.JSON(http.StatusAccepted, toTaskResp(task))
}

func (h *Handler) ListActiveByUser(c *gin.Context) {
	tenantID, _, ok := callerIdentity(c)
	if !ok {
		return
	}
	if !requireAdmin(c) {
		return
	}
	userID, ok := parseUUIDQuery(c, "user_id")
	if !ok {
		return
	}

	page, ok := pageParams(c)
	if !ok {
		return
	}
	result, err := h.tasks.ActiveByUser(c.Request.Context(), tenantID, userID, page)
	if err != nil {
		errResponse(c, err)
		return
	}
	items := make([]activeUserTaskResp, len(result.Items))
	for i, t := range result.Items {
		items[i] = toActiveUserTaskResp(t)
	}
	c.JSON(http.StatusOK, activeUserTasksListResp{Items: items, NextCursor: result.NextCursor})
}

func parseUUIDQuery(c *gin.Context, name string) (uuid.UUID, bool) {
	id, err := uuid.Parse(c.Query(name))
	if err != nil {
		writeProblem(c, http.StatusBadRequest, CodeBadRequest, "invalid "+name+" query parameter", nil)
		return uuid.Nil, false
	}
	return id, true
}
