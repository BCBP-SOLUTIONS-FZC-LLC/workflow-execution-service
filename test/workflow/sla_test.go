package workflow_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	wfengine "github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/workflow"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/wflclock"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

// TestExecute_SLATimerFiresWarningThenBreach drives LLD §3.4's timer-racing
// procedure using the test environment's simulated clock: a stage with both
// FollowUpDate and DueDate in the future fires a warning first, then a
// breach, and the task's own resolution (arriving after both) still
// completes the instance normally — audit-only timers never change status.
func TestExecute_SLATimerFiresWarningThenBreach(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)

	collab := singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep",
		FollowUpDate: start.Add(1 * time.Hour).Format(time.RFC3339),
		DueDate:      start.Add(2 * time.Hour).Format(time.RFC3339),
	})

	var warningFired, breachFired bool
	var warningBeforeBreach bool
	registerFakeActivities(env, collab, &activityHooks{
		recordSLAWarn: func(port.RecordSLAWarningInput) {
			warningFired = true
			warningBeforeBreach = !breachFired
		},
		recordSLABreach: func(port.RecordSLABreachInput) {
			breachFired = true
		},
	})

	// Resolve the task after both timers should have fired.
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{
			DeptID: "sales", ToStage: "approve", ResultJSON: `{"decision":"approved"}`, RecordVersion: 1, VisitCount: 1,
		})
	}, 3*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1",
	})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow returned error: %v", err)
	}
	if !warningFired {
		t.Error("RecordSLAWarningActivity was never called")
	}
	if !breachFired {
		t.Error("RecordSLABreachActivity was never called")
	}
	if !warningBeforeBreach {
		t.Error("FollowUpDate warning should fire before DueDate breach")
	}

	var out wfengine.ExecuteOutput
	if err := env.GetWorkflowResult(&out); err != nil {
		t.Fatalf("GetWorkflowResult error: %v", err)
	}
	if out.Status != domain.InstanceStatusCompleted {
		t.Errorf("Status = %v, want COMPLETED (SLA timers are audit-only, never change status)", out.Status)
	}
}

// TestExecute_SLATimerCancelledOnEarlyResolution verifies that a task
// resolved before its SLA timers elapse never fires either audit call (the
// timer is cancelled, not left to fire spuriously later).
func TestExecute_SLATimerCancelledOnEarlyResolution(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)

	collab := singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep",
		DueDate: start.Add(24 * time.Hour).Format(time.RFC3339),
	})

	var breachFired bool
	registerFakeActivities(env, collab, &activityHooks{
		recordSLABreach: func(port.RecordSLABreachInput) { breachFired = true },
	})

	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{
			DeptID: "sales", ToStage: "approve", ResultJSON: `{"decision":"approved"}`, RecordVersion: 1, VisitCount: 1,
		})
	}, tick)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1",
	})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow returned error: %v", err)
	}
	if breachFired {
		t.Error("RecordSLABreachActivity fired despite the task resolving well before DueDate")
	}
}

type slaFires struct {
	warnings, breaches []time.Time
}

func (f *slaFires) hooks(env *testsuite.TestWorkflowEnvironment, h *activityHooks) *activityHooks {
	h.recordSLAWarn = func(port.RecordSLAWarningInput) { f.warnings = append(f.warnings, env.Now()) }
	h.recordSLABreach = func(port.RecordSLABreachInput) { f.breaches = append(f.breaches, env.Now()) }
	return h
}

func resolveApprove(env *testsuite.TestWorkflowEnvironment, after time.Duration) {
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{
			DeptID: "sales", ToStage: "approve", ResultJSON: `{}`, RecordVersion: 1, VisitCount: 1,
		})
	}, after)
}

func moveBaseDate(env *testsuite.TestWorkflowEnvironment, to time.Time, after time.Duration) {
	wflclock.After(env, func() {
		env.SignalWorkflow(port.SignalInstanceBaseDate+":instance-1", baseDateSignalWire{BaseDate: to, RecordVersion: 1})
	}, after)
}

// A due date written as a duration is measured from the start's base date: three hours after the
// start, one hour before it is two hours after the start.
func TestExecute_RelativeDatesAreMeasuredFromTheBaseDate(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	base := start.Add(3 * time.Hour)

	var fires slaFires
	var created []port.CreateTaskInput
	registerFakeActivities(env, singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep", FollowUpDate: "-PT2H", DueDate: "-PT1H",
	}), fires.hooks(env, &activityHooks{createTask: func(in port.CreateTaskInput) (port.CreateTaskOutput, error) {
		created = append(created, in)
		return port.CreateTaskOutput{TaskID: string(in.NodeKey)}, nil
	}}))
	resolveApprove(env, 4*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	require.Len(t, created, 1)
	require.NotNil(t, created[0].BaseDate, "the task is created with the base date its relative dates read")
	assert.True(t, created[0].BaseDate.Equal(base))
	require.Len(t, fires.warnings, 1)
	assert.True(t, fires.warnings[0].Equal(start.Add(time.Hour)), "warning at %s", fires.warnings[0])
	require.Len(t, fires.breaches, 1)
	assert.True(t, fires.breaches[0].Equal(start.Add(2*time.Hour)), "breach at %s", fires.breaches[0])
}

func TestExecute_ARelativeDateWithoutABaseDateArmsNoTimer(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))

	var fires slaFires
	registerFakeActivities(env, singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep", FollowUpDate: "-P1D", DueDate: "P0D",
	}), fires.hooks(env, &activityHooks{}))
	resolveApprove(env, 72*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1"})

	require.NoError(t, env.GetWorkflowError())
	assert.Empty(t, fires.warnings)
	assert.Empty(t, fires.breaches)
}

// The base date moves from three hours after the start to ten: the due date one hour before it
// moves from two hours to nine, and the timer armed for two hours no longer fires.
func TestExecute_ABaseDateMoveReArmsTheOpenTaskTimers(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	base := start.Add(3 * time.Hour)

	var fires slaFires
	registerFakeActivities(env, singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep", DueDate: "-PT1H",
	}), fires.hooks(env, &activityHooks{}))
	moveBaseDate(env, start.Add(10*time.Hour), 30*time.Minute)
	resolveApprove(env, 12*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	require.Len(t, fires.breaches, 1)
	assert.True(t, fires.breaches[0].Equal(start.Add(9*time.Hour)), "breach at %s", fires.breaches[0])
}

// A move that puts the due date in the past fires the breach at the move.
func TestExecute_ABaseDateMoveIntoThePastFiresAtOnce(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	base := start.Add(10 * time.Hour)

	var fires slaFires
	registerFakeActivities(env, singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep", DueDate: "-PT1H",
	}), fires.hooks(env, &activityHooks{}))
	moveBaseDate(env, start, time.Hour)
	resolveApprove(env, 12*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	require.Len(t, fires.breaches, 1)
	assert.True(t, fires.breaches[0].Equal(start.Add(time.Hour)), "breach at %s", fires.breaches[0])
}

// A fixed date ignores the base date: its timer fires when it always would.
func TestExecute_ABaseDateMoveLeavesAFixedDateAlone(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	base := start.Add(3 * time.Hour)

	var fires slaFires
	registerFakeActivities(env, singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep",
		FollowUpDate: "-PT1H", DueDate: start.Add(5 * time.Hour).Format(time.RFC3339),
	}), fires.hooks(env, &activityHooks{}))
	moveBaseDate(env, start.Add(8*time.Hour), 30*time.Minute)
	resolveApprove(env, 12*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	require.Len(t, fires.breaches, 1)
	assert.True(t, fires.breaches[0].Equal(start.Add(5*time.Hour)), "breach at %s", fires.breaches[0])
	require.Len(t, fires.warnings, 1)
	assert.True(t, fires.warnings[0].Equal(start.Add(7*time.Hour)), "warning at %s", fires.warnings[0])
}
