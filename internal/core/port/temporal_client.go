package port

import (
	"context"
	"time"

	"github.com/google/uuid"
)

const (
	SignalInstancePause     = "instance-pause"
	SignalInstanceResume    = "instance-resume"
	SignalInstanceCancel    = "instance-cancel"
	SignalInstanceForceFwd  = "instance-force-forward"
	SignalInstanceForceBack = "instance-force-back"
	SignalInstanceReassign  = "instance-reassign"
	SignalInstanceBaseDate  = "instance-base-date"

	SignalInstanceExternalAnswer = "instance-external-answer"
)

const QueryWaitingExternal = "waiting-external"

const QueryForceRouteState = "force-route-state"

// ForceRouteState is what only the running workflow knows about a force-route:
// the branches that failed, each with every department it runs, and how many
// completed nodes a force-back can return to.
type ForceRouteState struct {
	FailedBranches []FailedBranchState
	HistoryLen     int
}

type FailedBranchState struct {
	DeptID string
	Covers []string
}

const WorkflowTypeExecute = "Execute"

type StartWorkflowInput struct {
	TemporalWorkflowID string
	TaskQueue          string
	TenantID           uuid.UUID
	InstanceID         uuid.UUID
	WorkflowVersionID  uuid.UUID
	ContextJSON        string
	OverrideMap        map[string]string
	BaseDate           *time.Time
}

type StartWorkflowOutput struct {
	TemporalWorkflowID string
	TemporalRunID      string
}

const (
	UpdateRefusedErrorType   = "UpdateRefused"
	VersionConflictErrorType = "VersionConflict"
)

type TemporalClient interface {
	StartWorkflow(ctx context.Context, in StartWorkflowInput) (StartWorkflowOutput, error)

	SignalWorkflow(ctx context.Context, temporalWorkflowID string, instanceID uuid.UUID, signalName string, payload any) error

	UpdateWorkflow(ctx context.Context, temporalWorkflowID string, instanceID uuid.UUID, updateName string, payload any) error

	TerminateWorkflow(ctx context.Context, temporalWorkflowID, runID, reason string) error

	QueryWorkflow(ctx context.Context, temporalWorkflowID, queryType string, out any) error
}
