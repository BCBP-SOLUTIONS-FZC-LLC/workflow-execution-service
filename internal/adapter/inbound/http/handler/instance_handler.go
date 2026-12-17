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

type signalAcceptedResp struct {
	Message string `json:"message"`
}

func signalAccepted(c *gin.Context) {
	c.JSON(http.StatusAccepted, signalAcceptedResp{Message: "signal accepted"})
}

func actionCompleted(c *gin.Context) {
	c.JSON(http.StatusOK, signalAcceptedResp{Message: "action completed"})
}

func derefTime(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

type instanceSummaryResp struct {
	ID                 uuid.UUID  `json:"id"`
	TenantID           uuid.UUID  `json:"tenant_id"`
	WorkflowID         uuid.UUID  `json:"workflow_id"`
	WorkflowVersionID  uuid.UUID  `json:"workflow_version_id"`
	SubjectID          string     `json:"subject_id"`
	SubjectType        *string    `json:"subject_type"`
	BusinessKey        string     `json:"business_key"`
	TemporalWorkflowID string     `json:"temporal_workflow_id"`
	CurrentNodeKeys    []string   `json:"current_node_keys"`
	SavedNodeKeys      []string   `json:"saved_node_keys"`
	Status             string     `json:"status"`
	StartedByUserID    uuid.UUID  `json:"started_by_user_id"`
	StartedAt          time.Time  `json:"started_at"`
	BaseDate           *time.Time `json:"base_date"`
	CompletedAt        *time.Time `json:"completed_at,omitempty"`
	RecordVersion      int64      `json:"record_version"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

func toInstanceSummaryResp(i *port.Instance) instanceSummaryResp {
	return instanceSummaryResp{
		ID:                 i.ID,
		TenantID:           i.TenantID,
		WorkflowID:         i.WorkflowID,
		WorkflowVersionID:  i.WorkflowVersionID,
		SubjectID:          i.SubjectID,
		SubjectType:        subjectTypeResp(i.SubjectType),
		BusinessKey:        i.BusinessKey,
		TemporalWorkflowID: i.TemporalWorkflowID,
		CurrentNodeKeys:    i.CurrentNodeKeys,
		SavedNodeKeys:      i.SavedNodeKeys,
		Status:             string(i.Status),
		StartedByUserID:    i.StartedByUserID,
		StartedAt:          derefTime(i.StartedAt),
		BaseDate:           i.BaseDate,
		CompletedAt:        i.CompletedAt,
		RecordVersion:      i.RecordVersion,
		CreatedAt:          i.CreatedAt,
		UpdatedAt:          i.UpdatedAt,
	}
}

func subjectTypeResp(t port.SubjectType) *string {
	if t == "" {
		return nil
	}
	s := string(t)
	return &s
}

type instancesListResp struct {
	Items      []instanceSummaryResp `json:"items"`
	NextCursor string                `json:"next_cursor,omitempty"`
}

type taskSummaryResp struct {
	ID                 uuid.UUID  `json:"id"`
	WorkflowInstanceID uuid.UUID  `json:"workflow_instance_id"`
	TenantID           uuid.UUID  `json:"tenant_id"`
	NodeKey            string     `json:"node_key"`
	TaskType           string     `json:"task_type"`
	DepartmentID       uuid.UUID  `json:"department_id"`
	Status             string     `json:"status"`
	RecordVersion      int64      `json:"record_version"`
	AssigneeMode       string     `json:"assignee_mode"`
	AssigneeCount      int        `json:"assignee_count"`
	DueAt              *time.Time `json:"due_at,omitempty"`
	DeferredFromTaskID *uuid.UUID `json:"deferred_from_task_id,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
	CompletedAt        *time.Time `json:"completed_at,omitempty"`
}

func toTaskSummaryResp(t *port.Task) taskSummaryResp {
	return taskSummaryResp{
		ID:                 t.ID,
		WorkflowInstanceID: t.WorkflowInstanceID,
		TenantID:           t.TenantID,
		NodeKey:            t.NodeKey,
		TaskType:           t.TaskType,
		DepartmentID:       t.DepartmentID,
		Status:             string(t.Status),
		RecordVersion:      t.RecordVersion,
		AssigneeMode:       t.AssigneeMode,
		AssigneeCount:      t.AssigneeCount,
		DueAt:              t.DueAt,
		DeferredFromTaskID: t.DeferredFromTaskID,
		CreatedAt:          t.CreatedAt,
		CompletedAt:        t.CompletedAt,
	}
}

type instanceDetailResp struct {
	instanceSummaryResp
	Tasks       []taskSummaryResp `json:"tasks"`
	HasContext  bool              `json:"has_context"`
	OverrideMap json.RawMessage   `json:"override_map"`
}

type workflowEventResp struct {
	ID                 uuid.UUID       `json:"id"`
	WorkflowInstanceID uuid.UUID       `json:"workflow_instance_id"`
	TaskID             *uuid.UUID      `json:"task_id,omitempty"`
	TenantID           uuid.UUID       `json:"tenant_id"`
	EventType          string          `json:"event_type"`
	ActorUserID        *uuid.UUID      `json:"actor_user_id,omitempty"`
	NodeKey            *string         `json:"node_key,omitempty"`
	PayloadJSON        json.RawMessage `json:"payload_json"`
	OccurredAt         time.Time       `json:"occurred_at"`
}

func toWorkflowEventResp(e *port.WorkflowEvent) workflowEventResp {
	return workflowEventResp{
		ID:                 e.ID,
		WorkflowInstanceID: e.WorkflowInstanceID,
		TaskID:             e.TaskID,
		TenantID:           e.TenantID,
		EventType:          string(e.EventType),
		ActorUserID:        e.ActorUserID,
		NodeKey:            e.NodeKey,
		PayloadJSON:        e.PayloadJSON,
		OccurredAt:         e.OccurredAt,
	}
}

type workflowEventsListResp struct {
	Items      []workflowEventResp `json:"items"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

func parseTimeQuery(c *gin.Context, name string) (*time.Time, bool) {
	raw := c.Query(name)
	if raw == "" {
		return nil, true
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		writeProblem(c, http.StatusBadRequest, CodeBadRequest, "invalid "+name+" query parameter", nil)
		return nil, false
	}
	return &t, true
}

type startInstanceReq struct {
	SubjectID         string               `json:"subject_id" binding:"required,min=2,max=64"`
	SubjectType       *string              `json:"subject_type" binding:"omitempty,oneof=tender"`
	BusinessKey       string               `json:"business_key" binding:"required,min=2,max=64"`
	WorkflowVersionID uuid.UUID            `json:"workflow_version_id" binding:"required"`
	ContextJSON       json.RawMessage      `json:"context_json"`
	OverrideMap       map[string]uuid.UUID `json:"override_map"`
	BaseDate          *time.Time           `json:"base_date"`
}

func (h *Handler) StartInstance(c *gin.Context) {
	start := time.Now()
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	var req startInstanceReq
	if !bindJSON(c, &req) {
		return
	}
	if deref(req.SubjectType) == string(port.SubjectTypeTender) && !h.actsForTender(c) {
		writeTenderOnly(c)
		return
	}
	if len(req.ContextJSON) > 0 {
		var obj map[string]any
		if err := json.Unmarshal(req.ContextJSON, &obj); err != nil {
			writeProblem(c, http.StatusBadRequest, CodeBadRequest, "context_json must be a JSON object", nil)
			return
		}
	}

	instance, err := h.instances.Start(c.Request.Context(), port.StartInstanceInput{
		TenantID:          tenantID,
		WorkflowVersionID: req.WorkflowVersionID,
		SubjectID:         req.SubjectID,
		SubjectType:       port.SubjectType(deref(req.SubjectType)),
		BusinessKey:       req.BusinessKey,
		ContextJSON:       req.ContextJSON,
		OverrideMap:       req.OverrideMap,
		BaseDate:          req.BaseDate,
		StartedByUserID:   userID,
	})
	if err != nil {
		errResponse(c, err)
		return
	}
	observability.ObserveHistogram(observability.InstanceStartDurationSeconds, time.Since(start).Seconds())
	c.JSON(http.StatusCreated, toInstanceSummaryResp(instance))
}

var knownInstanceStatuses = map[port.InstanceStatus]bool{
	port.InstanceStatusRunning:    true,
	port.InstanceStatusPaused:     true,
	port.InstanceStatusCompleted:  true,
	port.InstanceStatusTerminated: true,
	port.InstanceStatusFailed:     true,
	port.InstanceStatusDegraded:   true,
}

func (h *Handler) ListInstances(c *gin.Context) {
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	h.writeInstanceList(c, tenantID, readScope(c, userID))
}

func (h *Handler) writeInstanceList(c *gin.Context, tenantID uuid.UUID, scope port.ReadScope) {
	var filter port.InstanceFilter
	if v := c.Query("status"); v != "" {
		s := port.InstanceStatus(v)
		if !knownInstanceStatuses[s] {
			writeInvalidParam(c, "status", "invalid status query parameter")
			return
		}
		filter.Status = &s
	}
	if v := c.Query("subject_id"); v != "" {
		filter.SubjectID = &v
	}
	if v := c.Query("business_key"); v != "" {
		filter.BusinessKey = &v
	}
	if v := c.Query("workflow_version_id"); v != "" {
		id, err := uuid.Parse(v)
		if err != nil {
			writeProblem(c, http.StatusBadRequest, CodeBadRequest, "invalid workflow_version_id query parameter", nil)
			return
		}
		filter.WorkflowVersionID = &id
	}
	startedAfter, ok := parseTimeQuery(c, "started_after")
	if !ok {
		return
	}
	filter.StartedAfter = startedAfter
	startedBefore, ok := parseTimeQuery(c, "started_before")
	if !ok {
		return
	}
	filter.StartedBefore = startedBefore

	page, ok := pageParams(c)
	if !ok {
		return
	}
	result, err := h.instances.List(c.Request.Context(), tenantID, scope, filter, page)
	if err != nil {
		errResponse(c, err)
		return
	}
	items := make([]instanceSummaryResp, len(result.Items))
	for i, inst := range result.Items {
		items[i] = toInstanceSummaryResp(inst)
	}
	c.JSON(http.StatusOK, instancesListResp{Items: items, NextCursor: result.NextCursor})
}

func (h *Handler) GetInstance(c *gin.Context) {
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	h.writeInstanceDetail(c, tenantID, readScope(c, userID))
}

func (h *Handler) writeInstanceDetail(c *gin.Context, tenantID uuid.UUID, scope port.ReadScope) {
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}

	instance, tasks, err := h.instances.Get(c.Request.Context(), tenantID, instanceID, scope)
	if err != nil {
		errResponse(c, err)
		return
	}
	taskResps := make([]taskSummaryResp, len(tasks))
	for i, t := range tasks {
		taskResps[i] = toTaskSummaryResp(t)
	}
	c.JSON(http.StatusOK, instanceDetailResp{
		instanceSummaryResp: toInstanceSummaryResp(instance),
		Tasks:               taskResps,
		HasContext:          len(instance.ContextJSON) > 0,
		OverrideMap:         instance.OverrideMap,
	})
}

func (h *Handler) ListInstanceEvents(c *gin.Context) {
	tenantID, userID, ok := callerIdentity(c)
	if !ok {
		return
	}
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	page, ok := pageParams(c)
	if !ok {
		return
	}

	result, err := h.instances.ListEvents(c.Request.Context(), tenantID, instanceID, readScope(c, userID), page)
	if err != nil {
		errResponse(c, err)
		return
	}
	items := make([]workflowEventResp, len(result.Items))
	for i, e := range result.Items {
		items[i] = toWorkflowEventResp(e)
	}
	c.JSON(http.StatusOK, workflowEventsListResp{Items: items, NextCursor: result.NextCursor})
}

type pauseInstanceReq struct {
	Reason        string `json:"reason" binding:"max=500"`
	RecordVersion int64  `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) PauseInstance(c *gin.Context) {
	tenantID, actorUserID, ok := callerIdentity(c)
	if !ok {
		return
	}
	instanceID, ok := h.requireInstanceAdmin(c, tenantID)
	if !ok {
		return
	}
	var req pauseInstanceReq
	if !bindJSON(c, &req) {
		return
	}

	if err := h.instances.Pause(c.Request.Context(), tenantID, instanceID, actorUserID, req.Reason, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type resumeInstanceReq struct {
	RecordVersion int64 `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) ResumeInstance(c *gin.Context) {
	tenantID, actorUserID, ok := callerIdentity(c)
	if !ok {
		return
	}
	instanceID, ok := h.requireInstanceAdmin(c, tenantID)
	if !ok {
		return
	}
	var req resumeInstanceReq
	if !bindJSON(c, &req) {
		return
	}

	if err := h.instances.Resume(c.Request.Context(), tenantID, instanceID, actorUserID, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type cancelInstanceReq struct {
	Reason        string `json:"reason" binding:"required,notblank,max=500"`
	RecordVersion int64  `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) CancelInstance(c *gin.Context) {
	tenantID, actorUserID, ok := callerIdentity(c)
	if !ok {
		return
	}
	instanceID, ok := h.requireInstanceAdmin(c, tenantID)
	if !ok {
		return
	}
	var req cancelInstanceReq
	if !bindJSON(c, &req) {
		return
	}

	if err := h.instances.Cancel(c.Request.Context(), tenantID, instanceID, actorUserID, req.Reason, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type terminateInstanceReq struct {
	Reason string `json:"reason" binding:"required,notblank,max=500"`
}

func (h *Handler) TerminateInstance(c *gin.Context) {
	tenantID, actorUserID, ok := callerIdentity(c)
	if !ok {
		return
	}
	if !requireAdmin(c) {
		return
	}
	instanceID, ok := parseIDParam(c)
	if !ok {
		return
	}
	var req terminateInstanceReq
	if !bindJSON(c, &req) {
		return
	}

	if err := h.instances.Terminate(c.Request.Context(), tenantID, instanceID, actorUserID, req.Reason); err != nil {
		errResponse(c, err)
		return
	}
	actionCompleted(c)
}

type forceForwardInstanceReq struct {
	TargetNodeKey string `json:"target_node_key" binding:"required,max=255"`
	RecordVersion int64  `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) ForceForwardInstance(c *gin.Context) {
	tenantID, actorUserID, ok := callerIdentity(c)
	if !ok {
		return
	}
	instanceID, ok := h.requireInstanceAdmin(c, tenantID)
	if !ok {
		return
	}
	var req forceForwardInstanceReq
	if !bindJSON(c, &req) {
		return
	}

	if err := h.instances.ForceForward(c.Request.Context(), tenantID, instanceID, actorUserID, req.TargetNodeKey, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}

type forceBackInstanceReq struct {
	TargetNodeKey string `json:"target_node_key" binding:"max=255"`
	RecordVersion int64  `json:"record_version" binding:"required,gte=1"`
}

func (h *Handler) ForceBackInstance(c *gin.Context) {
	tenantID, actorUserID, ok := callerIdentity(c)
	if !ok {
		return
	}
	instanceID, ok := h.requireInstanceAdmin(c, tenantID)
	if !ok {
		return
	}
	var req forceBackInstanceReq
	if !bindJSON(c, &req) {
		return
	}

	if err := h.instances.ForceBack(c.Request.Context(), tenantID, instanceID, actorUserID, req.TargetNodeKey, req.RecordVersion); err != nil {
		errResponse(c, err)
		return
	}
	signalAccepted(c)
}
