package port

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type InstanceStatus string

const (
	InstanceStatusRunning    InstanceStatus = "RUNNING"
	InstanceStatusPaused     InstanceStatus = "PAUSED"
	InstanceStatusCompleted  InstanceStatus = "COMPLETED"
	InstanceStatusTerminated InstanceStatus = "TERMINATED"
	InstanceStatusFailed     InstanceStatus = "FAILED"
	InstanceStatusDegraded   InstanceStatus = "DEGRADED"
)

// SubjectType is the kind of business entity an instance runs for, empty when the caller named none.
type SubjectType string

const SubjectTypeTender SubjectType = "tender"

type Instance struct {
	ID                 uuid.UUID
	TenantID           uuid.UUID
	WorkflowID         uuid.UUID
	WorkflowVersionID  uuid.UUID
	SubjectID          string
	SubjectType        SubjectType
	BusinessKey        string
	TemporalWorkflowID string
	TemporalRunID      string
	Status             InstanceStatus
	CurrentNodeKeys    []string
	SavedNodeKeys      []string
	ContextJSON        json.RawMessage
	OverrideMap        json.RawMessage
	TaskQueue          string
	StartedByUserID    uuid.UUID
	BaseDate           *time.Time
	StartedAt          *time.Time
	CompletedAt        *time.Time
	RecordVersion      int64
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

type InstanceFilter struct {
	Status            *InstanceStatus
	SubjectID         *string
	BusinessKey       *string
	WorkflowVersionID *uuid.UUID
	StartedAfter      *time.Time
	StartedBefore     *time.Time
}

type StartInstanceInput struct {
	TenantID          uuid.UUID
	WorkflowVersionID uuid.UUID
	SubjectID         string
	SubjectType       SubjectType
	BusinessKey       string
	ContextJSON       json.RawMessage
	OverrideMap       map[string]uuid.UUID
	BaseDate          *time.Time
	StartedByUserID   uuid.UUID
}

type WorkflowEventType string

const (
	EventInstanceStarted    WorkflowEventType = "INSTANCE_STARTED"
	EventInstancePaused     WorkflowEventType = "INSTANCE_PAUSED"
	EventInstanceResumed    WorkflowEventType = "INSTANCE_RESUMED"
	EventInstanceCompleted  WorkflowEventType = "INSTANCE_COMPLETED"
	EventInstanceTerminated WorkflowEventType = "INSTANCE_TERMINATED"
	EventInstanceFailed     WorkflowEventType = "INSTANCE_FAILED"
	EventTaskCreated        WorkflowEventType = "TASK_CREATED"
	EventTaskAssigned       WorkflowEventType = "TASK_ASSIGNED"
	EventTaskStarted        WorkflowEventType = "TASK_STARTED"
	EventTaskCompleted      WorkflowEventType = "TASK_COMPLETED"
	EventTaskDeferred       WorkflowEventType = "TASK_DEFERRED"
	EventTaskRejected       WorkflowEventType = "TASK_REJECTED"
	EventTaskReassigned     WorkflowEventType = "TASK_REASSIGNED"
	EventCommentAdded       WorkflowEventType = "COMMENT_ADDED"
	EventResourceLinked     WorkflowEventType = "RESOURCE_LINKED"

	EventInstanceCancelled   WorkflowEventType = "INSTANCE_CANCELLED"
	EventInstanceDegraded    WorkflowEventType = "INSTANCE_DEGRADED"
	EventInstanceForceRouted WorkflowEventType = "INSTANCE_FORCE_ROUTED"
	EventTaskClaimed         WorkflowEventType = "TASK_CLAIMED"
	EventTaskSuperseded      WorkflowEventType = "TASK_SUPERSEDED"
	EventTaskFailed          WorkflowEventType = "TASK_FAILED"
	EventTaskSLAWarning      WorkflowEventType = "TASK_SLA_WARNING"
	EventTaskSLABreached     WorkflowEventType = "TASK_SLA_BREACHED"
)

type WorkflowEvent struct {
	ID                 uuid.UUID
	WorkflowInstanceID uuid.UUID
	TaskID             *uuid.UUID
	TenantID           uuid.UUID
	EventType          WorkflowEventType
	ActorUserID        *uuid.UUID
	NodeKey            *string
	PayloadJSON        json.RawMessage
	OccurredAt         time.Time
}

type InstanceService interface {
	Start(ctx context.Context, in StartInstanceInput) (*Instance, error)
	List(ctx context.Context, tenantID uuid.UUID, scope ReadScope, filter InstanceFilter, page Page) (PageResult[*Instance], error)
	Get(ctx context.Context, tenantID, instanceID uuid.UUID, scope ReadScope) (*Instance, []*Task, error)

	Pause(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string, recordVersion int64) error
	Resume(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, recordVersion int64) error
	Cancel(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string, recordVersion int64) error
	Terminate(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string) error
	ForceForward(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, targetNodeKey string, recordVersion int64) error
	ForceBack(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, targetNodeKey string, recordVersion int64) error

	PauseByService(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error
	ResumeByService(ctx context.Context, tenantID, instanceID uuid.UUID, recordVersion int64) error
	CancelByService(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error
	MoveBaseDate(ctx context.Context, tenantID, instanceID uuid.UUID, baseDate time.Time, recordVersion int64) error

	AnswerOutsideWait(ctx context.Context, tenantID, instanceID uuid.UUID, scope ReadScope, key string, variables map[string]any) error

	ListEvents(ctx context.Context, tenantID, instanceID uuid.UUID, scope ReadScope, page Page) (PageResult[*WorkflowEvent], error)
}

// SubjectTypeReader answers what kind of entity an instance, or a task's instance, runs for.
type SubjectTypeReader interface {
	OfInstance(ctx context.Context, tenantID, instanceID uuid.UUID) (SubjectType, error)
	OfTask(ctx context.Context, tenantID, taskID uuid.UUID) (SubjectType, error)
}

// InstanceSubject is the business entity an instance runs for: its subject id and business key.
type InstanceSubject struct {
	SubjectID   string
	BusinessKey string
}

// InstanceSubjectReader names the subject of each of a page of instances in one read. An id with no
// instance is an error, because the caller holds it through a foreign key.
type InstanceSubjectReader interface {
	OfInstances(ctx context.Context, tenantID uuid.UUID, instanceIDs []uuid.UUID) (map[uuid.UUID]InstanceSubject, error)
}
