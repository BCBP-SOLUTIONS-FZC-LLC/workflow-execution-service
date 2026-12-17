package workflow

import (
	"fmt"
	"sort"
	"time"

	"go.temporal.io/sdk/temporal"
	wf "go.temporal.io/sdk/workflow"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

const (
	SignalStageTransition   = "stage-transition"
	SignalStageDefer        = "stage-defer"
	SignalStageFail         = "stage-fail"
	SignalInstancePause     = "instance-pause"
	SignalInstanceResume    = "instance-resume"
	SignalInstanceCancel    = "instance-cancel"
	SignalInstanceForceFwd  = "instance-force-forward"
	SignalInstanceForceBack = "instance-force-back"
	SignalInstanceReassign  = "instance-reassign"
	SignalInstanceBaseDate  = "instance-base-date"
)

// baseDateMoveVersion gates the base-date move: a history from before it never handled the signal.
const baseDateMoveVersion = "base-date-move"

var signalPreconditions = map[string][]domain.InstanceStatus{
	SignalStageTransition:   {domain.InstanceStatusRunning, domain.InstanceStatusDegraded},
	SignalStageDefer:        {domain.InstanceStatusRunning, domain.InstanceStatusDegraded},
	SignalStageFail:         {domain.InstanceStatusRunning, domain.InstanceStatusDegraded},
	SignalInstancePause:     {domain.InstanceStatusRunning},
	SignalInstanceResume:    {domain.InstanceStatusPaused},
	SignalInstanceCancel:    {domain.InstanceStatusRunning, domain.InstanceStatusPaused, domain.InstanceStatusDegraded},
	SignalInstanceForceFwd:  {domain.InstanceStatusRunning, domain.InstanceStatusDegraded},
	SignalInstanceForceBack: {domain.InstanceStatusRunning, domain.InstanceStatusDegraded},
	SignalInstanceReassign:  {domain.InstanceStatusRunning, domain.InstanceStatusDegraded},
	SignalInstanceBaseDate:  {domain.InstanceStatusRunning, domain.InstanceStatusPaused},

	SignalInstanceExternalAnswer: {domain.InstanceStatusRunning, domain.InstanceStatusDegraded},
}

func validateSignal(status domain.InstanceStatus, signal string) error {
	allowed, ok := signalPreconditions[signal]
	if !ok {
		return fmt.Errorf("workflow: unknown signal %q", signal)
	}
	for _, s := range allowed {
		if s == status {
			return nil
		}
	}
	return fmt.Errorf("workflow: signal %q rejected: instance status is %s, requires one of %v", signal, status, allowed)
}

func canResume(pausedBy, resumeInitiator string) bool {
	if resumeInitiator == domain.InitiatorAdmin {
		return true
	}
	return resumeInitiator == pausedBy
}

type stageTransitionSignal struct {
	DeptID        string
	ToStage       string
	NodeID        string
	UserID        string
	ResultJSON    string
	RecordVersion int64
	Failed        bool
	Reason        string
	VisitCount    int64
	ByService     bool
}

type stageFailSignal struct {
	DeptID        string `json:"dept_id"`
	NodeID        string `json:"node_id"`
	ConnectorType string `json:"connector_type"`
	ErrorClass    string `json:"error_class"`
	RecordVersion int64  `json:"record_version"`
	VisitCount    int64  `json:"visit_count"`
}

type stageDeferSignal struct {
	DeptID        string
	FromStage     string
	Reason        string
	UserID        string
	RecordVersion int64
	TaskID        string
	AssignmentID  string
}

type reassignSignal struct {
	TaskID        string
	OldUserID     string
	NewUserID     string
	AdminUserID   string
	RecordVersion int64
	RecordedAt    time.Time
}

type adminSignal struct {
	AdminUserID   string
	Reason        string
	Initiator     string
	TargetDeptID  string
	TargetNodeKey domain.NodeKey
	RecordVersion int64
	FromDefer     bool
	// DeferredTaskID names the task a defer closed, so a running fork can end
	// the stage that waits on it.
	DeferredTaskID string
}

func (in *interpreter) registerStageDeferUpdate(ctx wf.Context) error {
	err := wf.SetUpdateHandlerWithOptions(ctx, SignalStageDefer+":"+in.instanceID, in.applyStageDefer,
		wf.UpdateHandlerOptions{Validator: in.validateStageDefer})
	if err != nil {
		return fmt.Errorf("workflow: registering %s update handler: %w", SignalStageDefer, err)
	}
	return nil
}

func (in *interpreter) runSignalRouter(ctx wf.Context, admin, baseAdmin wf.Channel) {
	in.admin, in.baseAdmin = admin, baseAdmin
	logger := wf.GetLogger(ctx)
	sel := wf.NewSelector(ctx)

	stageCh := wf.GetSignalChannel(ctx, SignalStageTransition+":"+in.instanceID)
	sel.AddReceive(stageCh, func(c wf.ReceiveChannel, more bool) {
		var sig stageTransitionSignal
		c.Receive(ctx, &sig)
		in.handleStageTransition(ctx, sig)
	})

	failCh := wf.GetSignalChannel(ctx, SignalStageFail+":"+in.instanceID)
	sel.AddReceive(failCh, func(c wf.ReceiveChannel, more bool) {
		var sig stageFailSignal
		c.Receive(ctx, &sig)
		in.handleStageFail(ctx, sig)
	})

	externalCh := wf.GetSignalChannel(ctx, SignalInstanceExternalAnswer+":"+in.instanceID)
	sel.AddReceive(externalCh, func(c wf.ReceiveChannel, more bool) {
		var sig externalAnswerSignal
		c.Receive(ctx, &sig)
		in.handleExternalAnswer(ctx, sig)
	})

	reassignCh := wf.GetSignalChannel(ctx, SignalInstanceReassign+":"+in.instanceID)
	sel.AddReceive(reassignCh, func(c wf.ReceiveChannel, more bool) {
		var sig reassignSignal
		c.Receive(ctx, &sig)
		in.handleInstanceReassign(ctx, sig)
	})

	vacatedCh := wf.GetSignalChannel(ctx, SignalInstanceTaskVacated+":"+in.instanceID)
	sel.AddReceive(vacatedCh, func(c wf.ReceiveChannel, more bool) {
		var sig taskVacatedSignal
		c.Receive(ctx, &sig)
		in.handleTaskVacated(ctx, sig)
	})

	baseDateCh := wf.GetSignalChannel(ctx, SignalInstanceBaseDate+":"+in.instanceID)
	sel.AddReceive(baseDateCh, func(c wf.ReceiveChannel, more bool) {
		var sig baseDateSignal
		c.Receive(ctx, &sig)
		in.handleBaseDateMove(ctx, sig)
	})
	sel.AddReceive(in.catchUpChannel(ctx), func(c wf.ReceiveChannel, more bool) {
		c.Receive(ctx, nil)
		in.catchUpSchedules(ctx)
	})

	for _, name := range []string{SignalInstancePause, SignalInstanceResume, SignalInstanceCancel, SignalInstanceForceFwd, SignalInstanceForceBack} {
		ch := wf.GetSignalChannel(ctx, name+":"+in.instanceID)
		sel.AddReceive(ch, func(c wf.ReceiveChannel, more bool) {
			var sig adminSignal
			c.Receive(ctx, &sig)
			if in.holdsPauseDuringPark(name) {
				in.recordHeldPause(ctx, name, sig)
				return
			}
			if name == SignalInstancePause && in.takeOverPause(sig) {
				return
			}
			if err := validateSignal(in.status, name); err != nil {
				logger.Warn("dropping admin signal", "signal", name, "error", err)
				return
			}
			switch name {
			case SignalInstancePause:
				in.handleInstancePause(ctx, sig)
			case SignalInstanceResume:
				if !canResume(in.pauseInitiator, sig.Initiator) {
					logger.Warn("dropping instance-resume signal: initiator does not own this pause",
						"resume_initiator", sig.Initiator, "paused_by", in.pauseInitiator)
					return
				}
				in.handleInstanceResume(ctx, sig)
			default:
				if sig.TargetDeptID == "" && sig.TargetNodeKey != "" {
					sig.TargetDeptID = deptFromNodeKey(sig.TargetNodeKey)
				}
				in.routeAdminSignal(ctx, name, sig)
			}
		})
	}

	for {
		sel.Select(ctx)
	}
}

type heldResult struct {
	key nodeVisitKey
	sig stageTransitionSignal
}

func (in *interpreter) handleStageTransition(ctx wf.Context, sig stageTransitionSignal) {
	in.retryStatusRestore(ctx)
	key := domain.NodeKey(sig.DeptID + "/" + sig.NodeID)
	if sig.NodeID == "" {
		key = domain.NodeKey(sig.DeptID + "/" + sig.ToStage)
	}
	in.deliverResult(ctx, SignalStageTransition, nodeVisitKey{Node: key, Visit: sig.VisitCount}, sig)
}

func (in *interpreter) deliverResult(ctx wf.Context, signal string, visitKey nodeVisitKey, sig stageTransitionSignal) {
	if in.status == domain.InstanceStatusPaused {
		in.heldResults = append(in.heldResults, heldResult{key: visitKey, sig: sig})
		return
	}
	if err := validateSignal(in.status, signal); err != nil {
		wf.GetLogger(ctx).Warn("dropping step result", "signal", signal, "error", err)
		return
	}
	if ch, ok := in.pending[visitKey]; ok {
		if !ch.SendAsync(sig) {
			wf.GetLogger(ctx).Warn("dropping repeated step result: one is already waiting", "node_key", string(visitKey.Node), "visit", visitKey.Visit)
		}
	} else {
		in.pendingSignals[visitKey] = sig
	}
}

func (in *interpreter) releaseHeldResults(ctx wf.Context) {
	held := in.heldResults
	in.heldResults = nil
	for _, h := range held {
		in.deliverResult(ctx, SignalStageTransition, h.key, h.sig)
	}
}

func (in *interpreter) handleStageFail(ctx wf.Context, sig stageFailSignal) {
	transition := stageTransitionSignal{
		DeptID: sig.DeptID, NodeID: sig.NodeID, Failed: true, Reason: sig.ErrorClass, RecordVersion: sig.RecordVersion,
		VisitCount: sig.VisitCount,
	}
	key := domain.NodeKey(sig.DeptID + "/" + sig.NodeID)
	in.deliverResult(ctx, SignalStageFail, nodeVisitKey{Node: key, Visit: sig.VisitCount}, transition)
}

func (in *interpreter) routeAdminSignal(ctx wf.Context, kind string, sig adminSignal) {
	envelope := adminSignalEnvelope{Kind: kind, Signal: sig}
	if in.routeDeferToFork(ctx, envelope) {
		return
	}
	if in.routeToParks(ctx, envelope) {
		return
	}
	if in.parallelDepth > 0 {
		if gw := in.adminSignalOwner(kind, sig); gw != nil {
			gw.own.Send(ctx, envelope)
			return
		}
		in.admin.Send(ctx, envelope)
	} else {
		in.baseAdmin.Send(ctx, envelope)
	}
}

// routeDeferToFork sends a defer to the innermost fork that holds the deferred
// task: its park when it is parked, otherwise the fork's own loop.
func (in *interpreter) routeDeferToFork(ctx wf.Context, envelope adminSignalEnvelope) bool {
	if envelope.Kind != SignalInstanceForceBack || !envelope.Signal.FromDefer {
		return false
	}
	gw := in.innermostGatewayHolding(envelope.Signal.TargetDeptID)
	if gw == nil || (gw.park != nil && gw.park.ended) {
		return false
	}
	if gw.park != nil {
		gw.park.ch.Send(ctx, envelope)
	} else {
		gw.own.Send(ctx, envelope)
	}
	return true
}

func (in *interpreter) adminSignalOwner(kind string, sig adminSignal) *gateway {
	switch kind {
	case SignalInstanceForceFwd:
		return in.innermostGatewayRunning(sig.TargetDeptID)
	case SignalInstanceForceBack:
		return in.innermostGatewayOpen()
	}
	return nil
}

func (in *interpreter) validateStageDefer(sig stageDeferSignal) error {
	if err := validateSignal(in.status, SignalStageDefer); err != nil {
		return refuseDefer(err.Error())
	}
	if in.deferTarget(sig.DeptID) == "" {
		return refuseDefer("there is no completed step to go back to")
	}
	if in.deferredTasks[sig.TaskID] {
		return refuseDefer("this task is already deferred or being deferred")
	}
	return nil
}

func (in *interpreter) applyStageDefer(ctx wf.Context, sig stageDeferSignal) error {
	if err := in.validateStageDefer(sig); err != nil {
		return err
	}
	target := in.deferTarget(sig.DeptID)
	input := port.DeferTaskInput{
		TaskID: sig.TaskID, TenantID: in.tenantID, UserID: sig.UserID,
		AssignmentID: sig.AssignmentID, Reason: sig.Reason, RecordVersion: sig.RecordVersion,
		DeferredToNodeKey: string(target),
	}
	in.deferredTasks[sig.TaskID] = true
	if err := deferTask(ctx, input); err != nil {
		delete(in.deferredTasks, sig.TaskID)
		return fmt.Errorf("defer task: %w", err)
	}
	in.reopenedBy[deptFromNodeKey(target)] = sig.TaskID
	in.routeAdminSignal(ctx, SignalInstanceForceBack, adminSignal{
		AdminUserID: sig.UserID, Reason: sig.Reason, RecordVersion: sig.RecordVersion, FromDefer: true, TargetDeptID: sig.DeptID, DeferredTaskID: sig.TaskID,
	})
	return nil
}

func (in *interpreter) deferTarget(deptID string) domain.NodeKey {
	if gw := in.innermostGatewayHolding(deptID); gw != nil {
		return gw.preFork
	}
	if in.parallelDepth > 0 {
		return in.forkEntries[len(in.forkEntries)-1]
	}
	return in.history.Peek()
}

func refuseDefer(reason string) error {
	return temporal.NewNonRetryableApplicationError("defer refused: "+reason, port.UpdateRefusedErrorType, nil) //nolint:wrapcheck // must stay *temporal.ApplicationError so the client reads the refusal
}

func (in *interpreter) handleInstanceReassign(ctx wf.Context, sig reassignSignal) {
	if !in.noteTaskAssignee(ctx, sig.TaskID, false, sig.RecordedAt) {
		return
	}
	if !sig.RecordedAt.IsZero() {
		// Recorded through the outbox: the database move is already committed.
		return
	}
	if err := validateSignal(in.status, SignalInstanceReassign); err != nil {
		wf.GetLogger(ctx).Warn("dropping instance-reassign signal", "error", err)
		return
	}
	if err := reassignAssignment(ctx, port.ReassignAssignmentInput{
		TaskID: sig.TaskID, TenantID: in.tenantID, OldUserID: sig.OldUserID,
		NewUserID: sig.NewUserID, AdminUserID: sig.AdminUserID, RecordVersion: sig.RecordVersion,
	}); err != nil {
		wf.GetLogger(ctx).Warn("reassignAssignment failed", "error", err)
	}
}

func (in *interpreter) holdsPauseDuringPark(signal string) bool {
	return in.status == domain.InstanceStatusDegraded && in.degradedKeepsPause &&
		(signal == SignalInstancePause || signal == SignalInstanceResume)
}

func (in *interpreter) recordHeldPause(ctx wf.Context, signal string, sig adminSignal) {
	logger := wf.GetLogger(ctx)
	if signal == SignalInstancePause {
		if in.pauseHeld {
			if in.takeOverPause(sig) {
				return
			}
			logger.Warn("dropping instance-pause signal: a pause is already held", "paused_by", in.pauseInitiator)
			return
		}
		in.pauseHeld = true
		in.pauseInitiator = sig.Initiator
		in.pauseSignal = sig
		return
	}
	if !in.pauseHeld {
		logger.Warn("dropping instance-resume signal: no pause is held")
		return
	}
	if !canResume(in.pauseInitiator, sig.Initiator) {
		logger.Warn("dropping instance-resume signal: initiator does not own the held pause",
			"resume_initiator", sig.Initiator, "paused_by", in.pauseInitiator)
		return
	}
	in.pauseHeld = false
	in.pauseInitiator = ""
	in.pauseSignal = adminSignal{}
}

func (in *interpreter) takeOverPause(sig adminSignal) bool {
	if !in.pauseHeld || sig.Initiator != domain.InitiatorSafetyNet || in.pauseInitiator == domain.InitiatorSafetyNet {
		return false
	}
	in.pauseInitiator = sig.Initiator
	in.pauseSignal = sig
	return true
}

func (in *interpreter) handleInstancePause(ctx wf.Context, sig adminSignal) {
	if err := pauseInstance(ctx, port.PauseInstanceInput{
		InstanceID: in.instanceID, TenantID: in.tenantID,
		AdminUserID: sig.AdminUserID, Initiator: sig.Initiator, RecordVersion: sig.RecordVersion,
	}); err != nil {
		wf.GetLogger(ctx).Warn("pauseInstance failed; the instance keeps running", "error", err)
		return
	}
	in.status = domain.InstanceStatusPaused
	in.statusRestorePending = false
	in.pauseInitiator = sig.Initiator
	in.pauseHeld = true
	in.pauseSignal = sig
}

func (in *interpreter) handleInstanceResume(ctx wf.Context, sig adminSignal) {
	if err := resumeInstance(ctx, port.ResumeInstanceInput{
		InstanceID: in.instanceID, TenantID: in.tenantID,
		AdminUserID: sig.AdminUserID, Initiator: sig.Initiator, RecordVersion: sig.RecordVersion,
	}); err != nil {
		wf.GetLogger(ctx).Warn("resumeInstance failed; the instance stays paused", "error", err)
		return
	}
	in.status = domain.InstanceStatusRunning
	in.statusRestorePending = false
	in.pauseInitiator = ""
	in.pauseHeld = false
	in.pauseSignal = adminSignal{}
	in.releaseHeldResults(ctx)
}

func (in *interpreter) cancelInstanceOnSignal(ctx wf.Context, sig adminSignal) error {
	var reason *string
	if sig.Reason != "" {
		reason = &sig.Reason
	}
	return cancelInstance(ctx, port.CancelInstanceInput{
		InstanceID: in.instanceID, TenantID: in.tenantID,
		AdminUserID: sig.AdminUserID, Initiator: sig.Initiator, Reason: reason, RecordVersion: sig.RecordVersion,
	})
}

type adminSignalEnvelope struct {
	Kind   string
	Signal adminSignal
}

type baseDateSignal struct {
	BaseDate      time.Time
	RecordVersion int64
}

// handleBaseDateMove stores the new base date with the dates it gives the open tasks, then re-arms
// their SLA timers. A task created later reads the new base date (execution LLD §3.4).
func (in *interpreter) handleBaseDateMove(ctx wf.Context, sig baseDateSignal) {
	logger := wf.GetLogger(ctx)
	if wf.GetVersion(ctx, baseDateMoveVersion, wf.DefaultVersion, 1) == wf.DefaultVersion {
		logger.Warn("dropping instance-base-date signal: the history predates the base-date move")
		return
	}
	if err := validateSignal(in.status, SignalInstanceBaseDate); err != nil {
		logger.Warn("dropping instance-base-date signal", "error", err)
		return
	}
	moved := sig.BaseDate
	if !in.writeScheduleDates(ctx, &moved, func(*openSchedule) bool { return true }) {
		return
	}
	in.baseDate = &moved
	in.catchUpSchedules(ctx)
}

// catchUpSchedules moves the open tasks whose dates were resolved from an earlier base date: a
// task created while a move was in flight (execution LLD §3.4).
func (in *interpreter) catchUpSchedules(ctx wf.Context) {
	for in.baseDate != nil {
		base := in.baseDate
		behind := func(s *openSchedule) bool { return s.behind(base) }
		if !in.anySchedule(behind) || !in.writeScheduleDates(ctx, base, behind) {
			return
		}
	}
}

func (in *interpreter) anySchedule(match func(*openSchedule) bool) bool {
	for _, sched := range in.openSchedules {
		if match(sched) {
			return true
		}
	}
	return false
}

// writeScheduleDates stores base with the dates it gives the matching open tasks, then re-arms
// their timers from it. It reports whether the write succeeded.
func (in *interpreter) writeScheduleDates(ctx wf.Context, base *time.Time, match func(*openSchedule) bool) bool {
	taskIDs, tasks := in.rescheduledTasks(base, match)
	if err := moveBaseDate(ctx, port.MoveBaseDateInput{
		InstanceID: in.instanceID, TenantID: in.tenantID, BaseDate: *base, Tasks: tasks,
	}); err != nil {
		wf.GetLogger(ctx).Warn("moveBaseDate failed; the base date and the task dates stay as they were", "error", err)
		return false
	}
	for _, id := range taskIDs {
		if sched, ok := in.openSchedules[id]; ok {
			sched.base = base
			sched.rearm.SendAsync(struct{}{})
		}
	}
	return true
}

// rescheduledTasks lists, in task-id order, the matching open tasks with a relative date and the
// dates base gives them.
func (in *interpreter) rescheduledTasks(base *time.Time, match func(*openSchedule) bool) ([]string, []port.TaskScheduleDates) {
	ids := make([]string, 0, len(in.openSchedules))
	for id := range in.openSchedules {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var moved []string
	var tasks []port.TaskScheduleDates
	for _, id := range ids {
		sched := in.openSchedules[id]
		if !match(sched) {
			continue
		}
		dueAt, dueRelative, dueErr := domain.ResolveScheduleDate(sched.dueDate, base)
		followUpAt, followUpRelative, followUpErr := domain.ResolveScheduleDate(sched.followUpDate, base)
		if dueErr != nil || followUpErr != nil || (!dueRelative && !followUpRelative) {
			continue
		}
		moved = append(moved, id)
		tasks = append(tasks, port.TaskScheduleDates{TaskID: id, DueAt: dueAt, FollowUpAt: followUpAt})
	}
	return moved, tasks
}
