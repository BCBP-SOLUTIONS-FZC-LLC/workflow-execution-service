package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/observability"
)

type adminSignalWire struct {
	AdminUserID   string
	Reason        string
	Initiator     string
	TargetNodeKey string
	RecordVersion int64
}

// The system caller has no user id, so its actions carry none.
type lifecycleActor struct {
	userID     *uuid.UUID
	initiator  string
	terminated string
}

func personActor(userID uuid.UUID) lifecycleActor {
	return lifecycleActor{userID: &userID, initiator: domain.InitiatorAdmin, terminated: domain.TerminatedInitiatorAdmin}
}

var serviceActor = lifecycleActor{initiator: domain.InitiatorService, terminated: domain.TerminatedInitiatorService}

func (a lifecycleActor) wireUserID() string {
	if a.userID == nil {
		return ""
	}
	return a.userID.String()
}

func (s *InstanceService) signalLifecycle(ctx context.Context, tenantID, instanceID uuid.UUID, actor lifecycleActor, reason string, recordVersion int64, signalName string) error {
	inst, err := s.Instances.GetByID(ctx, tenantID, instanceID)
	if err != nil {
		return wrapInstanceErr(err)
	}
	if isTerminalInstanceStatus(inst.Status) {
		return port.ErrInstanceAlreadyTerminal
	}
	if inst.RecordVersion != recordVersion {
		return staleInstanceVersion()
	}
	if err := validateInstanceStateFor(signalName, inst.Status); err != nil {
		return err
	}
	return s.Temporal.SignalWorkflow(ctx, inst.TemporalWorkflowID, inst.ID, signalName, adminSignalWire{
		AdminUserID: actor.wireUserID(), Reason: reason, Initiator: actor.initiator, RecordVersion: recordVersion,
	})
}

func staleInstanceVersion() error {
	observability.IncCounterVec(observability.RecordVersionConflictTotal, "workflow_instance")
	return port.ErrRecordVersionConflict
}

func validateInstanceStateFor(signalName string, status domain.InstanceStatus) error {
	var allowed []domain.InstanceStatus
	switch signalName {
	case port.SignalInstancePause:
		allowed = []domain.InstanceStatus{domain.InstanceStatusRunning, domain.InstanceStatusDegraded}
	case port.SignalInstanceResume:
		allowed = []domain.InstanceStatus{domain.InstanceStatusPaused, domain.InstanceStatusDegraded}
	case port.SignalInstanceBaseDate:
		allowed = []domain.InstanceStatus{domain.InstanceStatusRunning, domain.InstanceStatusPaused}
	case port.SignalInstanceCancel:
		allowed = []domain.InstanceStatus{domain.InstanceStatusRunning, domain.InstanceStatusPaused, domain.InstanceStatusDegraded}
	case port.SignalInstanceForceFwd, port.SignalInstanceForceBack, port.SignalInstanceExternalAnswer:
		allowed = []domain.InstanceStatus{domain.InstanceStatusRunning, domain.InstanceStatusDegraded}
	}
	for _, a := range allowed {
		if a == status {
			return nil
		}
	}
	if status == domain.InstanceStatusCompleted || status == domain.InstanceStatusTerminated || status == domain.InstanceStatusFailed {
		return port.ErrInstanceAlreadyTerminal
	}
	return port.ErrInvalidInstanceState
}

func (s *InstanceService) Pause(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string, recordVersion int64) error {
	return s.pause(ctx, tenantID, instanceID, personActor(actorUserID), reason, recordVersion)
}

func (s *InstanceService) Resume(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, recordVersion int64) error {
	return s.resume(ctx, tenantID, instanceID, personActor(actorUserID), recordVersion)
}

func (s *InstanceService) Cancel(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string, recordVersion int64) error {
	return s.cancel(ctx, tenantID, instanceID, personActor(actorUserID), reason, recordVersion)
}

func (s *InstanceService) PauseByService(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error {
	return s.pause(ctx, tenantID, instanceID, serviceActor, reason, recordVersion)
}

func (s *InstanceService) ResumeByService(ctx context.Context, tenantID, instanceID uuid.UUID, recordVersion int64) error {
	return s.resume(ctx, tenantID, instanceID, serviceActor, recordVersion)
}

func (s *InstanceService) CancelByService(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error {
	return s.cancel(ctx, tenantID, instanceID, serviceActor, reason, recordVersion)
}

type baseDateWire struct {
	BaseDate      time.Time
	RecordVersion int64
}

// MoveBaseDate moves the date the instance's relative due and follow-up dates count from
// (execution LLD §3.4). The workflow writes the new dates and re-arms the timers.
func (s *InstanceService) MoveBaseDate(ctx context.Context, tenantID, instanceID uuid.UUID, baseDate time.Time, recordVersion int64) error {
	inst, err := s.Instances.GetByID(ctx, tenantID, instanceID)
	if err != nil {
		return wrapInstanceErr(err)
	}
	if isTerminalInstanceStatus(inst.Status) {
		return port.ErrInstanceAlreadyTerminal
	}
	if inst.RecordVersion != recordVersion {
		return staleInstanceVersion()
	}
	if err := validateInstanceStateFor(port.SignalInstanceBaseDate, inst.Status); err != nil {
		return err
	}
	err = s.Temporal.SignalWorkflow(ctx, inst.TemporalWorkflowID, inst.ID, port.SignalInstanceBaseDate, baseDateWire{
		BaseDate: *storedPrecision(&baseDate), RecordVersion: recordVersion,
	})
	return s.endIfWorkflowGone(ctx, err, tenantID, instanceID, serviceActor, workflowGoneReason)
}

func (s *InstanceService) pause(ctx context.Context, tenantID, instanceID uuid.UUID, actor lifecycleActor, reason string, recordVersion int64) error {
	err := s.signalLifecycle(ctx, tenantID, instanceID, actor, reason, recordVersion, port.SignalInstancePause)
	return s.endIfWorkflowGone(ctx, err, tenantID, instanceID, actor, workflowGoneReason)
}

func (s *InstanceService) resume(ctx context.Context, tenantID, instanceID uuid.UUID, actor lifecycleActor, recordVersion int64) error {
	err := s.signalLifecycle(ctx, tenantID, instanceID, actor, "", recordVersion, port.SignalInstanceResume)
	return s.endIfWorkflowGone(ctx, err, tenantID, instanceID, actor, workflowGoneReason)
}

func (s *InstanceService) cancel(ctx context.Context, tenantID, instanceID uuid.UUID, actor lifecycleActor, reason string, recordVersion int64) error {
	err := s.signalLifecycle(ctx, tenantID, instanceID, actor, reason, recordVersion, port.SignalInstanceCancel)
	return s.endIfWorkflowGone(ctx, err, tenantID, instanceID, actor, reason)
}

const workflowGoneReason = "the workflow execution no longer exists"

func (s *InstanceService) endIfWorkflowGone(ctx context.Context, signalErr error, tenantID, instanceID uuid.UUID, actor lifecycleActor, reason string) error {
	if !errors.Is(signalErr, port.ErrWorkflowNotFound) {
		return signalErr
	}
	s.logger().Warn("a lifecycle signal found no workflow execution, ending the instance row", map[string]any{
		"instance_id": instanceID, "tenant_id": tenantID,
	})
	_, err := s.markTerminated(ctx, tenantID, instanceID, actor, reason)
	return err
}

func (s *InstanceService) ForceForward(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, targetNodeKey string, recordVersion int64) error {
	inst, err := s.Instances.GetByID(ctx, tenantID, instanceID)
	if err != nil {
		return wrapInstanceErr(err)
	}
	if isTerminalInstanceStatus(inst.Status) {
		return port.ErrInstanceAlreadyTerminal
	}
	if inst.RecordVersion != recordVersion {
		return staleInstanceVersion()
	}
	if err := validateInstanceStateFor(port.SignalInstanceForceFwd, inst.Status); err != nil {
		return err
	}
	if err := s.validateForwardTarget(ctx, tenantID, inst, targetNodeKey); err != nil {
		return err
	}
	if err := s.checkForceRouteState(ctx, inst, port.SignalInstanceForceFwd, targetNodeKey); err != nil {
		return err
	}
	return s.Temporal.SignalWorkflow(ctx, inst.TemporalWorkflowID, inst.ID, port.SignalInstanceForceFwd, adminSignalWire{
		AdminUserID: actorUserID.String(), TargetNodeKey: targetNodeKey, RecordVersion: recordVersion,
	})
}

func (s *InstanceService) ForceBack(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, targetNodeKey string, recordVersion int64) error {
	inst, err := s.Instances.GetByID(ctx, tenantID, instanceID)
	if err != nil {
		return wrapInstanceErr(err)
	}
	if isTerminalInstanceStatus(inst.Status) {
		return port.ErrInstanceAlreadyTerminal
	}
	if inst.RecordVersion != recordVersion {
		return staleInstanceVersion()
	}
	if err := validateInstanceStateFor(port.SignalInstanceForceBack, inst.Status); err != nil {
		return err
	}
	if inst.Status == domain.InstanceStatusRunning {
		done, err := hasCompletedStep(ctx, s.Tasks, tenantID, inst.ID)
		if err != nil {
			return err
		}
		if !done {
			return port.ErrForceBackNoSavedBranch
		}
	}
	if inst.Status == domain.InstanceStatusRunning {
		targetNodeKey = ""
	}
	if err := s.validateBackTarget(ctx, tenantID, inst, targetNodeKey); err != nil {
		return err
	}
	if err := s.checkForceRouteState(ctx, inst, port.SignalInstanceForceBack, targetNodeKey); err != nil {
		return err
	}
	return s.Temporal.SignalWorkflow(ctx, inst.TemporalWorkflowID, inst.ID, port.SignalInstanceForceBack, adminSignalWire{
		AdminUserID: actorUserID.String(), TargetNodeKey: targetNodeKey, RecordVersion: recordVersion,
	})
}

func (s *InstanceService) Terminate(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string) error {
	inst, err := s.Instances.GetByID(ctx, tenantID, instanceID)
	if err != nil {
		return wrapInstanceErr(err)
	}
	if isTerminalInstanceStatus(inst.Status) {
		return port.ErrInstanceAlreadyTerminal
	}

	if err := s.Temporal.TerminateWorkflow(ctx, inst.TemporalWorkflowID, inst.TemporalRunID, reason); err != nil {
		s.logger().Error("TerminateWorkflow failed, instance left as it was", map[string]any{
			"instance_id": instanceID, "tenant_id": tenantID, "error": err.Error(),
		})
		return fmt.Errorf("terminate workflow: %w", err)
	}

	inst, txErr := s.markTerminated(ctx, tenantID, instanceID, personActor(actorUserID), reason)
	if txErr != nil {
		return txErr
	}

	if err := s.Temporal.TerminateWorkflow(ctx, inst.TemporalWorkflowID, inst.TemporalRunID, reason); err != nil {
		s.logger().Error("TerminateWorkflow failed after the instance was marked terminated", map[string]any{
			"instance_id": instanceID, "tenant_id": tenantID, "error": err.Error(),
		})
	}
	return nil
}

// terminateAttempts bounds how often a terminate transaction is repeated after a concurrent
// change: the request carries no record version and the run is already ended, so a bump by
// the workflow's last write must not leave the row running.
const terminateAttempts = 3

func (s *InstanceService) markTerminated(ctx context.Context, tenantID, instanceID uuid.UUID, actor lifecycleActor, reason string) (*domain.Instance, error) {
	var err error
	for attempt := 0; attempt < terminateAttempts; attempt++ {
		var inst *domain.Instance
		inst, err = s.terminateOnce(ctx, tenantID, instanceID, actor, reason)
		if !errors.Is(err, port.ErrRecordVersionConflict) {
			return inst, err
		}
	}
	return nil, err
}

func (s *InstanceService) terminateOnce(ctx context.Context, tenantID, instanceID uuid.UUID, actor lifecycleActor, reason string) (*domain.Instance, error) {
	var inst *domain.Instance
	err := s.Transactor.RunInTx(withTenantGUC(ctx, tenantID), func(ctx context.Context) error {
		current, err := s.Instances.GetByID(ctx, tenantID, instanceID)
		if err != nil {
			return wrapInstanceErr(err)
		}
		if isTerminalInstanceStatus(current.Status) {
			return port.ErrInstanceAlreadyTerminal
		}
		updated, err := s.Instances.UpdateStatus(ctx, tenantID, instanceID, domain.InstanceStatusTerminated, current.RecordVersion)
		if err != nil {
			return wrapInstanceErr(err)
		}
		inst = updated
		sink := instanceEventSink{Outbox: s.Outbox, Validator: s.Validator}
		cascade := taskCascade{Tasks: s.Tasks, Assignments: s.Assignments, Sink: sink}
		if err := cascade.failTasks(ctx, tenantID, inst); err != nil {
			return err
		}
		return sink.enqueueInstanceEvent(ctx, tenantID.String(), domain.EventWorkflowInstanceTerminated, instanceID.String(),
			actor.wireUserID(), domain.NewWorkflowInstanceTerminatedPayload(domain.CommonCoreOf(inst), inst.StartedByUserID, actor.terminated, actor.userID, &reason))
	})
	return inst, err
}

type taskCascade struct {
	Tasks       port.TaskRepository
	Assignments port.TaskAssignmentRepository
	Sink        instanceEventSink
}

func (c taskCascade) failTasks(ctx context.Context, tenantID uuid.UUID, inst *domain.Instance) error {
	var after *port.Cursor
	for {
		rows, next, err := c.Tasks.ListByInstance(ctx, tenantID, inst.ID, port.PageRequest{After: after, Limit: 100})
		if err != nil {
			return wrapTaskErr(err)
		}
		for _, t := range rows {
			if err := c.failOpenTask(ctx, tenantID, inst, t); err != nil {
				return err
			}
		}
		if next == nil {
			return nil
		}
		after = next
	}
}

func (c taskCascade) failOpenTask(ctx context.Context, tenantID uuid.UUID, inst *domain.Instance, t *domain.Task) error {
	if t.Status != domain.TaskStatusReady && t.Status != domain.TaskStatusInProgress {
		return nil
	}
	if _, err := c.Tasks.UpdateStatus(ctx, tenantID, t.ID, domain.TaskStatusFailed, t.RecordVersion); err != nil {
		return wrapTaskErr(err)
	}
	active, err := c.Assignments.ListActiveByTask(ctx, tenantID, t.ID)
	if err != nil {
		return err
	}
	assigneeUserIDs := make([]uuid.UUID, 0, len(active))
	for _, a := range active {
		if _, err := c.Assignments.Vacate(ctx, tenantID, a.ID); err != nil {
			return err
		}
		assigneeUserIDs = append(assigneeUserIDs, a.UserID)
	}
	taskCore := domain.TaskScopedCore{TaskID: t.ID, NodeKey: t.NodeKey, DepartmentID: t.DepartmentID, AssigneeUserIDs: assigneeUserIDs}
	payload := domain.NewWorkflowTaskFailedPayload(domain.CommonCoreOf(inst), taskCore, domain.CascadeSourceInstanceTerminate, "")
	return c.Sink.enqueueInstanceEvent(ctx, tenantID.String(), domain.EventWorkflowTaskFailed, inst.ID.String(), "", payload)
}

func isTerminalInstanceStatus(status domain.InstanceStatus) bool {
	return status == domain.InstanceStatusCompleted || status == domain.InstanceStatusTerminated || status == domain.InstanceStatusFailed
}
