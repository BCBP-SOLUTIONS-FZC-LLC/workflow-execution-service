package workflow

import (
	"errors"
	"fmt"
	"slices"

	wf "go.temporal.io/sdk/workflow"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

func Execute(ctx wf.Context, input ExecuteInput) (ExecuteOutput, error) {
	planOut, err := getCompiledPlan(ctx, port.GetCompiledPlanInput{TenantID: input.TenantID, VersionID: input.VersionID})
	if err != nil {
		return failBeforeRun(ctx, input.TenantID, input.InstanceID, err)
	}

	in := newInterpreter(input.TenantID, input.InstanceID, input.ContextJSON, &planOut.Collaboration, input.OverrideMap)
	in.baseDate = input.BaseDate

	mainPlan := findPlan(in.collab, in.collab.MainPlan)
	if mainPlan == nil {
		err := fmt.Errorf("workflow: main plan %q not found in compiled collaboration", in.collab.MainPlan)
		return failBeforeRun(ctx, in.tenantID, in.instanceID, err)
	}

	if err := in.registerWaitingExternalQuery(ctx); err != nil {
		return failBeforeRun(ctx, in.tenantID, in.instanceID, err)
	}

	if err := in.registerStatusQuery(ctx); err != nil {
		return failBeforeRun(ctx, in.tenantID, in.instanceID, err)
	}

	if err := in.registerForceRouteStateQuery(ctx); err != nil {
		return failBeforeRun(ctx, in.tenantID, in.instanceID, err)
	}

	if err := in.registerStageDeferUpdate(ctx); err != nil {
		return failBeforeRun(ctx, in.tenantID, in.instanceID, err)
	}

	admin := newAdminChannel(ctx)
	in.admin = admin
	baseAdmin := newAdminChannel(ctx)
	in.baseAdmin = baseAdmin
	wf.Go(ctx, func(gctx wf.Context) { in.runSignalRouter(gctx, admin, baseAdmin) })

	outcome, runErr := in.runTopLevel(ctx, mainPlan, admin, baseAdmin)

	finalStatus := domain.InstanceStatusCompleted
	switch {
	case runErr != nil:
		finalStatus = domain.InstanceStatusFailed
	case outcome.Terminated:
		finalStatus = domain.InstanceStatusTerminated
	}
	in.status = finalStatus
	in.finishing = true
	if finalStatus != domain.InstanceStatusTerminated {
		now := wf.Now(ctx)
		if err := updateInstanceStatus(ctx, port.UpdateInstanceStatusInput{
			InstanceID: in.instanceID, TenantID: in.tenantID, Status: finalStatus, CompletedAt: &now,
		}); err != nil {
			runErr = joinStatusWriteErr(runErr, err)
		}
	}

	return ExecuteOutput{Status: finalStatus}, runErr
}

const adminSignalBuffer = 64

func newAdminChannel(ctx wf.Context) wf.Channel {
	return wf.NewBufferedChannel(ctx, adminSignalBuffer)
}

// joinStatusWriteErr keeps the run's own error and the refused final status
// write together: either alone would hide the other.
func joinStatusWriteErr(runErr, writeErr error) error {
	if runErr == nil {
		return writeErr
	}
	return errors.Join(runErr, writeErr)
}

// failBeforeRun ends a run that failed before any step started. A refused
// FAILED write leaves the instance row non-terminal, so it is logged; the run
// still returns its own cause.
func failBeforeRun(ctx wf.Context, tenantID, instanceID string, cause error) (ExecuteOutput, error) {
	now := wf.Now(ctx)
	if err := updateInstanceStatus(ctx, port.UpdateInstanceStatusInput{
		InstanceID: instanceID, TenantID: tenantID, Status: domain.InstanceStatusFailed, CompletedAt: &now,
	}); err != nil {
		wf.GetLogger(ctx).Warn("marking the instance FAILED was refused",
			"tenant_id", tenantID, "instance_id", instanceID, "cause", cause, "error", err)
	}
	return ExecuteOutput{Status: domain.InstanceStatusFailed}, cause
}

func (in *interpreter) runTopLevel(ctx wf.Context, plan *dsl.CompiledPlan, admin, baseAdmin wf.Channel) (stepOutcome, error) {
	steps := plan.Execution.Steps
	for {
		runCtx, cancelRun := wf.WithCancel(ctx)
		doneCh := wf.NewChannel(ctx)
		var outcome stepOutcome
		var runErr error
		wf.Go(runCtx, func(gctx wf.Context) {
			outcome, runErr = in.runSteps(gctx, plan, steps, admin)
			if errors.Is(runErr, errStageAbandoned) {
				return
			}
			doneCh.Send(gctx, struct{}{})
		})

		sel := wf.NewSelector(ctx)
		done := false
		sel.AddReceive(doneCh, func(c wf.ReceiveChannel, more bool) {
			var v struct{}
			c.Receive(ctx, &v)
			done = true
		})
		var envelope adminSignalEnvelope
		sel.AddReceive(baseAdmin, func(c wf.ReceiveChannel, more bool) {
			c.Receive(ctx, &envelope)
		})
		for {
			sel.Select(ctx)
			if done || !in.forceBackHasNowhereToGo(envelope) {
				break
			}
			wf.GetLogger(ctx).Warn("instance-force-back: no completed node to return to; dropping")
			envelope = adminSignalEnvelope{}
		}
		abandonedNodes := in.currentPendingNodes()
		in.routing = envelope.Kind != "" && !envelope.Signal.FromDefer
		cancelRun()
		in.awaitAbandonedStages(ctx)

		if done {
			return outcome, runErr
		}

		sig := envelope.Signal
		switch envelope.Kind {
		case kindInstanceTerminated:
			return stepOutcome{Terminated: true}, nil

		case SignalInstanceCancel:
			return stepOutcome{Terminated: true}, in.cancelInstanceOnSignal(ctx, sig)

		case SignalInstanceForceFwd:
			entry := departmentEntryNode(plan, deptFromNodeKey(sig.TargetNodeKey), sig.TargetNodeKey)
			if err := in.recordAndRedirect(ctx, abandonedNodes, in.everyLiveNode(abandonedNodes), entry, domain.ForceRouteDirectionForward, sig); err != nil {
				return stepOutcome{}, err
			}
			steps = redirectSteps(plan, deptFromNodeKey(sig.TargetNodeKey))

		case SignalInstanceForceBack:
			target, popped, _ := in.history.PopOne()
			in.msgBuf.ResetSpan(popped)
			if err := in.recordAndRedirect(ctx, abandonedNodes, in.everyLiveNode(abandonedNodes), departmentEntryNode(plan, deptFromNodeKey(target), target), domain.ForceRouteDirectionBack, sig); err != nil {
				return stepOutcome{}, err
			}
			steps = redirectSteps(plan, deptFromNodeKey(target))
		}
		in.routing = false
	}
}

func (in *interpreter) forceBackHasNowhereToGo(envelope adminSignalEnvelope) bool {
	return envelope.Kind == SignalInstanceForceBack && in.history.Peek() == ""
}

type routeAuditError struct{ err error }

func (e *routeAuditError) Error() string { return e.err.Error() }

func (e *routeAuditError) Unwrap() error { return e.err }

// recordAndRedirect records a route that rewinds the run to target: every node live now is rewound, so the column
// holds the target alone.
func (in *interpreter) recordAndRedirect(ctx wf.Context, oldNodeKeys, rewound []domain.NodeKey, target domain.NodeKey, direction string, sig adminSignal) error {
	if err := in.recordRoute(ctx, oldNodeKeys, target, direction, sig); err != nil {
		return err
	}
	return in.writeLiveNodes(ctx, []domain.NodeKey{target}, rewound)
}

// everyLiveNode is what a route of the whole instance rewinds: the tasks it abandons and every receive wait.
func (in *interpreter) everyLiveNode(abandoned []domain.NodeKey) []domain.NodeKey {
	return append(slices.Clone(abandoned), in.allReceiving()...)
}

// gatewayNodes is what a rerun inside one gateway rewinds or pauses: the open tasks and receive waits of its
// own branches, nested gateways included. Other branches of the instance stay.
func (in *interpreter) gatewayNodes(gw *gateway) []domain.NodeKey {
	var steps []dsl.ExecutionStep
	for _, key := range gw.keys {
		steps = append(steps, gw.branchSteps[key]...)
	}
	return append(in.pendingNodesIn(steps), in.receivingIn(steps)...)
}

// recordAndResolve records a route that ends one branch without entering the target: the branch's nodes leave the
// column and the other branches' stay.
func (in *interpreter) recordAndResolve(ctx wf.Context, oldNodeKeys, receives []domain.NodeKey, target domain.NodeKey, sig adminSignal) error {
	if err := in.recordRoute(ctx, oldNodeKeys, target, domain.ForceRouteDirectionForward, sig); err != nil {
		return err
	}
	return in.writeLiveNodes(ctx, nil, append(slices.Clone(oldNodeKeys), receives...))
}

func (in *interpreter) recordRoute(ctx wf.Context, oldNodeKeys []domain.NodeKey, target domain.NodeKey, direction string, sig adminSignal) error {
	if sig.FromDefer {
		return nil
	}
	if err := in.recordForceRouteAudit(ctx, oldNodeKeys, target, direction, sig); err != nil {
		return &routeAuditError{err: err}
	}
	return nil
}

func (in *interpreter) recordForceRouteAudit(ctx wf.Context, oldNodeKeys []domain.NodeKey, target domain.NodeKey, direction string, sig adminSignal) error {
	return recordForceRoute(ctx, port.RecordForceRouteInput{
		InstanceID: in.instanceID, TenantID: in.tenantID,
		OldNodeKeys: oldNodeKeys, TargetNodeID: string(target), Direction: direction,
		AdminUserID: sig.AdminUserID, RecordVersion: sig.RecordVersion,
	})
}

// departmentEntryNode is the node a department starts at when it is re-entered:
// its first stage. fallback stands when the department has no stages.
func departmentEntryNode(plan *dsl.CompiledPlan, deptID string, fallback domain.NodeKey) domain.NodeKey {
	dept := findDepartment(plan, deptID)
	if dept == nil || len(dept.Stages) == 0 {
		return fallback
	}
	return domain.NodeKey(dsl.NodeKey(deptID, &dept.Stages[0]))
}

func redirectSteps(plan *dsl.CompiledPlan, deptID string) []dsl.ExecutionStep {
	if cont, ok := findRedirectTarget(plan.Execution.Steps, deptID); ok {
		return cont
	}
	for _, path := range boundaryPaths(plan) {
		if cont, ok := findRedirectTarget(path, deptID); ok {
			return cont
		}
	}
	return []dsl.ExecutionStep{{Sequential: []string{deptID}}}
}

func boundaryPaths(plan *dsl.CompiledPlan) [][]dsl.ExecutionStep {
	var stagePaths [][]dsl.ExecutionStep
	for i := range plan.Departments {
		for j := range plan.Departments[i].Stages {
			stage := &plan.Departments[i].Stages[j]
			if stage.BoundaryTimer != nil {
				stagePaths = append(stagePaths, stage.BoundaryTimer.Steps)
			}
			if stage.BoundaryMessage != nil {
				stagePaths = append(stagePaths, stage.BoundaryMessage.Steps)
			}
		}
	}
	paths := callPaths(plan.Execution.Steps)
	for _, p := range stagePaths {
		paths = append(paths, p)
		paths = append(paths, callPaths(p)...)
	}
	return paths
}

func callPaths(steps []dsl.ExecutionStep) [][]dsl.ExecutionStep {
	var paths [][]dsl.ExecutionStep
	for i := range steps {
		for _, b := range steps[i].Parallel {
			paths = append(paths, callPaths(b.Steps)...)
		}
		for _, b := range steps[i].Exclusive {
			paths = append(paths, callPaths(b.Steps)...)
		}
		if sw := steps[i].SubWorkflow; sw != nil {
			own := subWorkflowPaths(sw)
			paths = append(paths, own...)
			paths = append(paths, callPaths(sw.Plan.Steps)...)
			for _, p := range own {
				paths = append(paths, callPaths(p)...)
			}
		}
	}
	return paths
}

func subWorkflowPaths(sw *dsl.SubWorkflowStep) [][]dsl.ExecutionStep {
	paths := make([][]dsl.ExecutionStep, 0, len(sw.ErrorPaths)+len(sw.TimerPaths)+len(sw.MessagePaths))
	for _, p := range sw.ErrorPaths {
		paths = append(paths, p.Steps)
	}
	for _, p := range sw.TimerPaths {
		paths = append(paths, p.Steps)
	}
	for _, p := range sw.MessagePaths {
		paths = append(paths, p.Steps)
	}
	return paths
}

func findRedirectTarget(steps []dsl.ExecutionStep, deptID string) ([]dsl.ExecutionStep, bool) {
	for i := range steps {
		if cont, ok := redirectWithinStep(&steps[i], deptID); ok {
			// cont can be a branch's own steps: copy it so the append never
			// writes into that branch's spare capacity.
			return append(append([]dsl.ExecutionStep{}, cont...), steps[i+1:]...), true
		}
	}
	return nil, false
}

func redirectWithinStep(step *dsl.ExecutionStep, deptID string) ([]dsl.ExecutionStep, bool) {
	for j, d := range step.Sequential {
		if d == deptID {
			remainder := append([]string{}, step.Sequential[j:]...)
			return []dsl.ExecutionStep{{Sequential: remainder}}, true
		}
	}
	for _, b := range step.Parallel {
		if cont, ok := findRedirectTarget(b.Steps, deptID); ok {
			return cont, true
		}
		if b.DeptID == deptID {
			return b.Steps, true
		}
	}
	for _, b := range step.Exclusive {
		if cont, ok := findRedirectTarget(b.Steps, deptID); ok {
			return cont, true
		}
		if len(b.Steps) == 0 && (b.Target == deptID || b.RevertToDept == deptID) {
			return []dsl.ExecutionStep{{Sequential: []string{deptID}}}, true
		}
	}
	if step.SubWorkflow != nil {
		if cont, ok := findRedirectTarget(step.SubWorkflow.Plan.Steps, deptID); ok {
			return cont, true
		}
	}
	return nil, false
}
