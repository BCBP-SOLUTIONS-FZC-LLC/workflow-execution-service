package service

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

const tenantOffboardedReason = "tenant offboarded"

var _ port.TenantLifecycleReconciler = (*TenantLifecycleReconciler)(nil)

type TenantLifecycleReconciler struct {
	Instances   port.InstanceRepository
	Tasks       port.TaskRepository
	Assignments port.TaskAssignmentRepository
	Queues      port.ActiveTaskQueueRepository
	Outbox      port.OutboxRepository
	Transactor  port.Transactor
	Temporal    port.TemporalClient
	Validator   port.EventValidator
	Log         port.Logger

	States           port.TenantStateRepository
	Retention        port.TenantRetentionRepository
	HistoryRetention time.Duration
	Now              func() time.Time
}

func (s *TenantLifecycleReconciler) logger() port.Logger {
	if s.Log != nil {
		return s.Log
	}
	return noopLogger{}
}

func (s *TenantLifecycleReconciler) Apply(ctx context.Context, in port.TenantLifecycleInput) error {
	if err := s.applyStatus(ctx, in); err != nil {
		return err
	}
	if in.Plan != "" && in.Plan != in.PreviousPlan {
		if err := s.applyPlanChange(ctx, in); err != nil {
			return err
		}
	}
	return nil
}

func (s *TenantLifecycleReconciler) applyStatus(ctx context.Context, in port.TenantLifecycleInput) error {
	if !domain.IsKnownTenantStatus(in.Status) {
		s.logger().Warn("tenant lifecycle: ignoring unrecognised status", map[string]any{"tenant_id": in.TenantID})
		return nil
	}
	if err := s.recordStatus(ctx, in); err != nil {
		return err
	}
	if in.Status == in.PreviousStatus {
		return nil
	}
	return s.applyStatusTransition(ctx, in)
}

func (s *TenantLifecycleReconciler) recordStatus(ctx context.Context, in port.TenantLifecycleInput) error {
	if s.States == nil || in.Status == "" {
		return nil
	}
	changedAt := in.ChangedAt
	if changedAt.IsZero() {
		changedAt = s.now()
	}
	return s.States.Record(ctx, in.TenantID, in.Status, changedAt)
}

func (s *TenantLifecycleReconciler) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *TenantLifecycleReconciler) applyStatusTransition(ctx context.Context, in port.TenantLifecycleInput) error {
	switch {
	case in.Status == domain.TenantStatusOffboarded:
		if err := s.terminateAllNonTerminal(ctx, in.TenantID); err != nil {
			return err
		}
		return s.recordOffboarded(ctx, in.TenantID, s.eventTime(in))
	case runsInstances(in.Status):
		if err := s.recordReturned(ctx, in); err != nil {
			return err
		}
		return s.signalAllNonTerminal(ctx, in.TenantID, port.SignalInstanceResume)
	default:
		if err := s.recordReturned(ctx, in); err != nil {
			return err
		}
		return s.signalAllNonTerminal(ctx, in.TenantID, port.SignalInstancePause)
	}
}

func (s *TenantLifecycleReconciler) recordReturned(ctx context.Context, in port.TenantLifecycleInput) error {
	if s.Retention == nil {
		return nil
	}
	return s.Retention.RecordReturned(ctx, in.TenantID, s.eventTime(in))
}

func (s *TenantLifecycleReconciler) eventTime(in port.TenantLifecycleInput) time.Time {
	if in.ChangedAt.IsZero() {
		return s.now()
	}
	return in.ChangedAt
}

func runsInstances(status string) bool {
	switch status {
	case domain.TenantStatusTrial, domain.TenantStatusActive, domain.TenantStatusPastDue:
		return true
	default:
		return false
	}
}

var nonTerminalInstanceStatuses = []domain.InstanceStatus{
	domain.InstanceStatusRunning,
	domain.InstanceStatusPaused,
	domain.InstanceStatusDegraded,
}

func allNonTerminalInstances(ctx context.Context, instances port.InstanceRepository, tenantID uuid.UUID) ([]*domain.Instance, error) {
	var out []*domain.Instance
	filter := port.InstanceListFilter{Statuses: nonTerminalInstanceStatuses}
	var after *port.Cursor
	for {
		page, next, err := instances.ListByTenant(ctx, tenantID, filter, port.PageRequest{After: after, Limit: 100})
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if next == nil {
			break
		}
		after = next
	}
	return out, nil
}

func (s *TenantLifecycleReconciler) signalAllNonTerminal(ctx context.Context, tenantID uuid.UUID, signalName string) error {
	instances, err := allNonTerminalInstances(ctx, s.Instances, tenantID)
	if err != nil {
		return err
	}
	var failures []error
	for _, inst := range instances {
		if err := s.Temporal.SignalWorkflow(ctx, inst.TemporalWorkflowID, inst.ID, signalName, adminSignalWire{
			Initiator: domain.InitiatorTenantState, RecordVersion: inst.RecordVersion,
		}); err != nil {
			s.logger().Warn("tenant lifecycle: failed to signal instance", map[string]any{"instance_id": inst.ID, "signal": signalName, "error": err.Error()})
			if !errors.Is(err, port.ErrWorkflowNotFound) {
				failures = append(failures, err)
			}
		}
	}
	return errors.Join(failures...)
}

func (s *TenantLifecycleReconciler) terminateAllNonTerminal(ctx context.Context, tenantID uuid.UUID) error {
	toTerminate, err := allNonTerminalInstances(ctx, s.Instances, tenantID)
	if err != nil {
		return err
	}
	var failures []error
	for _, inst := range toTerminate {
		if err := s.terminateOne(ctx, tenantID, inst); err != nil {
			s.logger().Warn("tenant lifecycle: failed to terminate instance during offboard", map[string]any{"instance_id": inst.ID, "error": err.Error()})
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (s *TenantLifecycleReconciler) recordOffboarded(ctx context.Context, tenantID uuid.UUID, at time.Time) error {
	if s.Retention == nil {
		return nil
	}
	return s.Retention.RecordOffboarded(ctx, tenantID, at, at.Add(s.HistoryRetention))
}

func (s *TenantLifecycleReconciler) terminateOne(ctx context.Context, tenantID uuid.UUID, inst *domain.Instance) error {
	if err := s.Temporal.TerminateWorkflow(ctx, inst.TemporalWorkflowID, inst.TemporalRunID, tenantOffboardedReason); err != nil {
		return err
	}
	var updated *domain.Instance
	if err := s.Transactor.RunInTxWithRetry(withTenantGUC(ctx, tenantID), func(ctx context.Context) error {
		current, err := s.Instances.GetByID(ctx, tenantID, inst.ID)
		if err != nil {
			return wrapInstanceErr(err)
		}
		if isTerminalInstanceStatus(current.Status) {
			return nil
		}
		updated, err = s.Instances.UpdateStatus(ctx, tenantID, inst.ID, domain.InstanceStatusTerminated, current.RecordVersion)
		if err != nil {
			return wrapInstanceErr(err)
		}
		sink := instanceEventSink{Outbox: s.Outbox, Validator: s.Validator}
		cascade := taskCascade{Tasks: s.Tasks, Assignments: s.Assignments, Sink: sink}
		if err := cascade.failTasks(ctx, tenantID, updated); err != nil {
			return err
		}
		reason := tenantOffboardedReason
		payload := domain.NewWorkflowInstanceTerminatedPayload(domain.CommonCoreOf(updated), updated.StartedByUserID, domain.TerminatedInitiatorTenantState, nil, &reason)
		return sink.enqueueInstanceEvent(ctx, tenantID.String(), domain.EventWorkflowInstanceTerminated, inst.ID.String(), "", payload)
	}); err != nil {
		return err
	}
	if err := s.Temporal.TerminateWorkflow(ctx, inst.TemporalWorkflowID, inst.TemporalRunID, tenantOffboardedReason); err != nil {
		s.logger().Warn("tenant lifecycle: failed to close the workflow execution after the instance was marked terminated", map[string]any{"instance_id": inst.ID, "error": err.Error()})
	}
	return nil
}

func (s *TenantLifecycleReconciler) applyPlanChange(ctx context.Context, in port.TenantLifecycleInput) error {
	queueName := domain.TenantTaskQueueName(in.TenantID)
	if in.Plan == domain.PlanEnterprise {
		_, err := s.Queues.Register(ctx, in.TenantID, queueName)
		return err
	}

	return s.Queues.StopRouting(ctx, queueName)
}
