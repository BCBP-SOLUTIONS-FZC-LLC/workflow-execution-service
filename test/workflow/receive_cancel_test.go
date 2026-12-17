package workflow_test

import (
	"slices"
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

func wflReceive(node, message string) dsl.StageDef {
	return dsl.StageDef{Type: "receive_task", NodeID: node, Extras: map[string]string{"message": message}}
}

func wflSend(node, message string) dsl.StageDef {
	return dsl.StageDef{Type: "send_task", NodeID: node, Extras: map[string]string{"message": message}}
}

func wflSequence(depts ...dsl.DepartmentDef) *dsl.CompiledCollaboration {
	ids := make([]string, len(depts))
	for i, d := range depts {
		ids[i] = d.ID
	}
	return &dsl.CompiledCollaboration{
		MainPlan: "main",
		Plans: []*dsl.CompiledPlan{{
			Name: "main", Departments: depts,
			Execution: dsl.ExecutionPlan{Steps: []dsl.ExecutionStep{{Sequential: ids}}},
		}},
	}
}

func wflWaitingAt(t *testing.T, env *testsuite.TestWorkflowEnvironment, delay time.Duration) *[]string {
	t.Helper()
	got, taken := &[]string{}, false
	wflQueryWaitingAt(t, env, delay, got, &taken)
	return got
}

// A force-forward away from an outside wait ends the wait: it is no longer listed, a late answer
// is dropped, and the node it left is in no later write or status.
func TestExecute_ForceForwardAwayFromAnOutsideWaitEndsTheWait(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflSequence(
		dsl.DepartmentDef{ID: "ops", Stages: []dsl.StageDef{wflReceive("Receive_Bid", "bid")}},
		dsl.DepartmentDef{ID: "other", Stages: wflStages("Z1", "Z2")},
	))
	before := wflWaitingAt(t, env, 2*time.Second)
	wflSignalAt(env, 3*time.Second, "instance-force-forward", adminSignalWire{AdminUserID: "admin-1", TargetNodeKey: "other/Z1", RecordVersion: 3})
	var writesAtForward int
	wflclock.After(env, func() { writesAtForward = len(wflNodeWrites(fakes)) }, 2500*time.Millisecond)
	after := wflWaitingAt(t, env, 4*time.Second)
	var current wfengine.WorkflowStatusQuery
	wflQueryStatusAt(t, env, 4500*time.Millisecond, &current)
	wflSignalAt(env, 5*time.Second, port.SignalInstanceExternalAnswer, externalAnswerWire{Key: "ops/Receive_Bid", Variables: map[string]any{"late": "yes"}})
	wflSignalAt(env, 6*time.Second, "stage-transition", wflDone("other", "Z1", 1))
	wflSignalAt(env, 7*time.Second, "stage-transition", wflDone("other", "Z2", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.Equal(t, []string{"ops/Receive_Bid"}, *before)
	assert.Empty(t, *after, "the cancelled wait is not listed, so the internal answer route says NOT_WAITING")
	assert.Equal(t, []domain.NodeKey{"other/Z1"}, current.CurrentNodeKeys)
	for _, keys := range wflNodeWrites(fakes)[writesAtForward:] {
		assert.NotContains(t, keys, domain.NodeKey("ops/Receive_Bid"))
	}
	assert.Equal(t, []domain.NodeKey{"other/Z1", "other/Z2"}, slices.DeleteFunc(wflNodesCreated(fakes), func(k domain.NodeKey) bool { return false }))
}

// A force-back to before a receive step ends its wait, and the second visit of the same receive
// step waits again and is answered once.
func TestExecute_ForceBackBeforeAReceiveStepLetsItsSecondVisitBeAnsweredOnce(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflOneDept("ops", dsl.StageDef{Type: "prep", NodeID: "A"}, wflReceive("Receive_Bid", "bid")))
	wflSignalAt(env, 1*time.Second, "stage-transition", wflDone("ops", "A", 1))
	wflSignalAt(env, 3*time.Second, "instance-force-back", adminSignalWire{AdminUserID: "admin-1", RecordVersion: 3})
	during := wflWaitingAt(t, env, 4*time.Second)
	wflSignalAt(env, 5*time.Second, "stage-transition", wflDone("ops", "A", 2))
	second := wflWaitingAt(t, env, 6*time.Second)
	wflSignalAt(env, 7*time.Second, port.SignalInstanceExternalAnswer, externalAnswerWire{Key: "ops/Receive_Bid"})
	afterAnswer := wflWaitingAt(t, env, 8*time.Second)

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.Empty(t, *during, "the first visit's wait ended with the force-back")
	assert.Equal(t, []string{"ops/Receive_Bid"}, *second)
	assert.Empty(t, *afterAnswer)
}

// A message wait cancelled by a force-forward leaves the message buffer: the next message reaches the next waiter.
func TestExecute_ACancelledMessageWaitDoesNotEatTheNextMessage(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflSequence(
		dsl.DepartmentDef{ID: "r1", Stages: []dsl.StageDef{wflReceive("Receive_m1", "m")}},
		dsl.DepartmentDef{ID: "s", Stages: []dsl.StageDef{wflSend("Send_m", "m")}},
		dsl.DepartmentDef{ID: "r2", Stages: []dsl.StageDef{wflReceive("Receive_m2", "m")}},
		dsl.DepartmentDef{ID: "t", Stages: wflStages("Final")},
	))
	wflSignalAt(env, 3*time.Second, "instance-force-forward", adminSignalWire{AdminUserID: "admin-1", TargetNodeKey: "s/Send_m", RecordVersion: 3})
	wflSignalAt(env, 6*time.Second, "stage-transition", wflDone("t", "Final", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
}

func wflNestedGateways() *dsl.CompiledCollaboration {
	seq := func(d string) []dsl.ExecutionStep { return []dsl.ExecutionStep{{Sequential: []string{d}}} }
	return &dsl.CompiledCollaboration{
		MainPlan: "main",
		Plans: []*dsl.CompiledPlan{{
			Name: "main",
			Departments: []dsl.DepartmentDef{
				{ID: "a", Stages: []dsl.StageDef{wflReceive("Receive_Bid", "bid")}},
				{ID: "b", Stages: wflStages("T")},
				{ID: "c0", Stages: wflStages("C0")},
				{ID: "c1", Stages: wflStages("C1")},
				{ID: "c2", Stages: wflStages("C2")},
			},
			Execution: dsl.ExecutionPlan{Steps: []dsl.ExecutionStep{{Parallel: []dsl.ParallelBranch{
				{DeptID: "a", Steps: seq("a")},
				{DeptID: "b", Steps: seq("b")},
				{DeptID: "c", Steps: []dsl.ExecutionStep{
					{Sequential: []string{"c0"}},
					{Parallel: []dsl.ParallelBranch{{DeptID: "c1", Steps: seq("c1")}, {DeptID: "c2", Steps: seq("c2")}}},
				}},
			}}}},
		}},
	}
}

// A force-back inside a nested gateway rewinds that gateway only: an outer branch's task and
// receive wait stay in every later write of the column.
func TestExecute_ForceBackInANestedGatewayKeepsTheOuterBranchesNodes(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflNestedGateways())
	wflSignalAt(env, 2*time.Second, "stage-transition", wflDone("c0", "C0", 1))
	var writesBeforeBack, writesWhileOuterOpen int
	wflclock.After(env, func() { writesBeforeBack = len(wflNodeWrites(fakes)) }, 4*time.Second)
	wflclock.After(env, func() { writesWhileOuterOpen = len(wflNodeWrites(fakes)) }, 10500*time.Millisecond)
	wflSignalAt(env, 5*time.Second, "instance-force-back", adminSignalWire{AdminUserID: "admin-1", RecordVersion: 3})
	wflSignalAt(env, 8*time.Second, "stage-transition", wflDone("c0", "C0", 2))
	wflSignalAt(env, 9*time.Second, "stage-transition", wflDone("c1", "C1", 1))
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("c2", "C2", 1))
	wflSignalAt(env, 11*time.Second, "stage-transition", wflDone("b", "T", 1))
	wflSignalAt(env, 12*time.Second, port.SignalInstanceExternalAnswer, externalAnswerWire{Key: "a/Receive_Bid"})

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	writes := wflNodeWrites(fakes)[writesBeforeBack:writesWhileOuterOpen]
	require.NotEmpty(t, writes)
	redirected := false
	for _, keys := range writes {
		if slices.Contains(keys, "c0/C0") {
			redirected = true
		}
		if len(keys) == 0 {
			continue
		}
		assert.Contains(t, keys, domain.NodeKey("b/T"), "the outer task stays")
		assert.Contains(t, keys, domain.NodeKey("a/Receive_Bid"), "the outer receive wait stays")
	}
	assert.True(t, redirected)
	audits := wflInputs[port.RecordForceRouteInput](fakes, port.ActivityRecordForceRoute)
	require.Len(t, audits, 1)
	assert.Empty(t, audits[0].OldNodeKeys, "no task of the outer branches or of the saved inner branches is superseded")
}
