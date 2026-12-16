package workflow_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	wfengine "github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/workflow"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/wflclock"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

func TestExecute_ACancelCarriesItsInitiatorAndActorToTheCancelActivity(t *testing.T) {
	cases := []struct {
		name string
		wire adminSignalWire
	}{
		{"a person", adminSignalWire{AdminUserID: "admin-1", Initiator: domain.InitiatorAdmin, Reason: "raised in error", RecordVersion: 1}},
		{"the system caller", adminSignalWire{Initiator: domain.InitiatorService, Reason: "tender withdrawn", RecordVersion: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			collab := singleStageCollaboration(dsl.StageDef{Type: "approve", Activity: "approve_order", Role: "sales_rep"})
			var cancels []port.CancelInstanceInput
			registerFakeActivities(env, collab, &activityHooks{
				cancelInstance: func(in port.CancelInstanceInput) error {
					cancels = append(cancels, in)
					return nil
				},
			})
			wflclock.After(env, func() { env.SignalWorkflow("instance-cancel:instance-1", tc.wire) }, tick)

			env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1"})

			require.NoError(t, env.GetWorkflowError())
			require.Len(t, cancels, 1)
			assert.Equal(t, tc.wire.Initiator, cancels[0].Initiator)
			assert.Equal(t, tc.wire.AdminUserID, cancels[0].AdminUserID)
			require.NotNil(t, cancels[0].Reason)
			assert.Equal(t, tc.wire.Reason, *cancels[0].Reason)
		})
	}
}

// The move hands the activity the new base date and the dates it gives each open task whose dates
// are relative; a task the move cannot change is left out.
func TestExecute_ABaseDateMoveWritesTheOpenTasksNewDates(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	base := start.Add(3 * time.Hour)
	moved := start.Add(48 * time.Hour)

	var moves []port.MoveBaseDateInput
	registerFakeActivities(env, singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep",
		FollowUpDate: "-P1D", DueDate: start.Add(100 * time.Hour).Format(time.RFC3339),
	}), &activityHooks{moveBaseDate: func(in port.MoveBaseDateInput) error { moves = append(moves, in); return nil }})
	moveBaseDate(env, moved, time.Hour)
	resolveApprove(env, 2*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	require.Len(t, moves, 1)
	assert.Equal(t, "tenant-1", moves[0].TenantID)
	assert.Equal(t, "instance-1", moves[0].InstanceID)
	assert.True(t, moves[0].BaseDate.Equal(moved))
	require.Len(t, moves[0].Tasks, 1)
	task := moves[0].Tasks[0]
	assert.Equal(t, "sales/approve", task.TaskID)
	require.NotNil(t, task.FollowUpAt)
	assert.True(t, task.FollowUpAt.Equal(moved.Add(-24*time.Hour)))
	require.NotNil(t, task.DueAt, "the fixed due date is written as it stands")
	assert.True(t, task.DueAt.Equal(start.Add(100*time.Hour)))
}

func TestExecute_ATaskCreatedAfterABaseDateMoveReadsTheNewBaseDate(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	base := start.Add(3 * time.Hour)
	moved := start.Add(48 * time.Hour)

	var created []port.CreateTaskInput
	registerFakeActivities(env, opsCollaboration(
		dsl.StageDef{Type: "draft", Activity: "draft"},
		dsl.StageDef{Type: "review", Activity: "review", DueDate: "-PT1H"},
	), &activityHooks{createTask: func(in port.CreateTaskInput) (port.CreateTaskOutput, error) {
		created = append(created, in)
		return port.CreateTaskOutput{TaskID: string(in.NodeKey)}, nil
	}})
	moveBaseDate(env, moved, time.Hour)
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{DeptID: "Ops", ToStage: "draft", ResultJSON: `{}`, RecordVersion: 1, VisitCount: 1})
	}, 2*time.Hour)
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{DeptID: "Ops", ToStage: "review", ResultJSON: `{}`, RecordVersion: 1, VisitCount: 1})
	}, 3*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	require.Len(t, created, 2)
	require.NotNil(t, created[1].BaseDate)
	assert.True(t, created[1].BaseDate.Equal(moved), "the later task reads %s", created[1].BaseDate)
}

// A move whose write fails changes nothing: the timer keeps the old due date.
func TestExecute_AFailedBaseDateMoveKeepsTheTimers(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	env.SetStartTime(start)
	base := start.Add(3 * time.Hour)

	var fires slaFires
	registerFakeActivities(env, singleStageCollaboration(dsl.StageDef{
		Type: "approve", Activity: "approve_order", Role: "sales_rep", DueDate: "-PT1H",
	}), fires.hooks(env, &activityHooks{moveBaseDate: func(port.MoveBaseDateInput) error {
		return temporal.NewNonRetryableApplicationError("refused", "ValidationError", nil)
	}}))
	moveBaseDate(env, start.Add(10*time.Hour), 30*time.Minute)
	resolveApprove(env, 12*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	require.Len(t, fires.breaches, 1)
	assert.True(t, fires.breaches[0].Equal(start.Add(2*time.Hour)), "breach at %s", fires.breaches[0])
}

// A DEGRADED instance keeps its dates: the move is dropped.
func TestExecute_ABaseDateMoveOnADegradedInstanceIsDropped(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	base := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)

	var moves int
	registerFakeActivities(env, parallelCollaboration(), &activityHooks{
		moveBaseDate: func(port.MoveBaseDateInput) error { moves++; return nil },
		createTask: func(in port.CreateTaskInput) (port.CreateTaskOutput, error) {
			if in.NodeKey == "billing/prep" {
				return port.CreateTaskOutput{}, temporal.NewApplicationError("card declined", "ValidationError")
			}
			return port.CreateTaskOutput{TaskID: string(in.NodeKey)}, nil
		},
	})
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{
			DeptID: "warehouse", ToStage: "prep", ResultJSON: "{}", RecordVersion: 1, VisitCount: 1,
		})
	}, tick)
	wflclock.After(env, func() {
		env.SignalWorkflow(port.SignalInstanceBaseDate+":instance-1", baseDateSignalWire{BaseDate: base.Add(time.Hour), RecordVersion: 1})
	}, 5*tick)
	wflclock.After(env, func() {
		env.SignalWorkflow("instance-cancel:instance-1", adminSignalWire{AdminUserID: "admin-1", Reason: "done", RecordVersion: 1})
	}, 10*tick)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &base,
	})

	require.NoError(t, env.GetWorkflowError())
	assert.Zero(t, moves, "a DEGRADED instance does not move its base date")
}

type moveRaceRig struct {
	start, base, moved time.Time
	created            []port.CreateTaskInput
	moves              []port.MoveBaseDateInput
	fires              slaFires
}

func newMoveRaceRig() *moveRaceRig {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return &moveRaceRig{start: start, base: start.Add(3 * time.Hour), moved: start.Add(48 * time.Hour)}
}

// run completes the draft task an hour in, which creates the review task, due an hour before the
// base date, and resolves the review task at fifty hours.
func (r *moveRaceRig) run(t *testing.T, failedCreates, failedMoves int, moveAfter time.Duration) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetStartTime(r.start)
	createAttempts, moveAttempts := 0, 0
	registerFakeActivities(env, opsCollaboration(
		dsl.StageDef{Type: "draft", Activity: "draft"},
		dsl.StageDef{Type: "review", Activity: "review", DueDate: "-PT1H"},
	), r.fires.hooks(env, &activityHooks{
		createTask: func(in port.CreateTaskInput) (port.CreateTaskOutput, error) {
			if len(r.created) == 1 && createAttempts < failedCreates {
				createAttempts++
				return port.CreateTaskOutput{}, temporal.NewApplicationError("busy", "Transient")
			}
			r.created = append(r.created, in)
			return port.CreateTaskOutput{TaskID: string(in.NodeKey)}, nil
		},
		moveBaseDate: func(in port.MoveBaseDateInput) error {
			if moveAttempts < failedMoves {
				moveAttempts++
				return temporal.NewApplicationError("busy", "Transient")
			}
			r.moves = append(r.moves, in)
			return nil
		},
	}))
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{DeptID: "Ops", ToStage: "draft", ResultJSON: `{}`, RecordVersion: 1, VisitCount: 1})
	}, time.Hour)
	moveBaseDate(env, r.moved, moveAfter)
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{DeptID: "Ops", ToStage: "review", ResultJSON: `{}`, RecordVersion: 1, VisitCount: 1})
	}, 50*time.Hour)

	env.ExecuteWorkflow(wfengine.Execute, wfengine.ExecuteInput{
		TenantID: "tenant-1", InstanceID: "instance-1", VersionID: "version-1", BaseDate: &r.base,
	})

	require.NoError(t, env.GetWorkflowError())
}

func (r *moveRaceRig) assertTheReviewTaskMoved(t *testing.T) {
	t.Helper()
	require.Len(t, r.created, 2)
	reviewID := string(r.created[1].NodeKey)
	var written []time.Time
	for _, m := range r.moves {
		for _, task := range m.Tasks {
			if task.TaskID == reviewID && task.DueAt != nil {
				written = append(written, *task.DueAt)
			}
		}
	}
	wantDue := r.moved.Add(-time.Hour)
	require.NotEmpty(t, written, "the review task's due date was never rewritten from the moved base date")
	assert.True(t, written[len(written)-1].Equal(wantDue), "review due date written %s, want %s", written[len(written)-1], wantDue)
	require.Len(t, r.fires.breaches, 1)
	assert.True(t, r.fires.breaches[0].Equal(wantDue), "breach at %s, want %s", r.fires.breaches[0], wantDue)
}

// A task whose creation was in flight when a move completed was created from the old base date; the
// workflow rewrites its dates from the new one.
func TestExecute_ATaskCreatedDuringABaseDateMoveIsMovedToo(t *testing.T) {
	r := newMoveRaceRig()

	r.run(t, 1, 0, time.Hour+500*time.Millisecond)

	r.assertTheReviewTaskMoved(t)
}

// A task that opens while a move's write is still retrying is not in the move's list; once the
// write succeeds, the workflow moves that task and re-arms its timers.
func TestExecute_ATaskOpenedWhileABaseDateMoveRetriesIsMovedToo(t *testing.T) {
	r := newMoveRaceRig()

	r.run(t, 1, 3, time.Hour+500*time.Millisecond)

	r.assertTheReviewTaskMoved(t)
}

func TestExecute_AServicesCompletionReachesTheAssignmentWrite(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	collab := opsCollaboration(dsl.StageDef{Type: "prep", NodeID: "Decide"})
	var got []port.CompleteAssignmentInput
	registerFakeActivities(env, collab, &activityHooks{completeAssignment: func(in port.CompleteAssignmentInput) (port.CompleteAssignmentOutput, error) {
		got = append(got, in)
		return port.CompleteAssignmentOutput{AllDone: true}, nil
	}})
	wflclock.After(env, func() {
		env.SignalWorkflow("stage-transition:instance-1", stageTransitionWire{
			DeptID: "Ops", NodeID: "Decide", UserID: "decider", RecordVersion: 1, VisitCount: 1, ByService: true,
		})
	}, afterStart)

	if status := runToCompletion(t, env, collab, `{}`); status != domain.InstanceStatusCompleted {
		t.Fatalf("Status = %v, want COMPLETED", status)
	}
	if len(got) != 1 || !got[0].ByService || got[0].UserID != "decider" {
		t.Errorf("assignment writes = %+v, want one by the service for the decider", got)
	}
}
