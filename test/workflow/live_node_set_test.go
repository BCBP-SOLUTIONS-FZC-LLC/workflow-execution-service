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

// lastNodeWrite is the set the column held after the writes so far, nil before any.
func lastNodeWrite(f *wflFakes) []domain.NodeKey {
	writes := wflNodeWrites(f)
	if len(writes) == 0 {
		return nil
	}
	return writes[len(writes)-1]
}

func wflReceiveBesideTasks() *dsl.CompiledCollaboration {
	return &dsl.CompiledCollaboration{
		MainPlan: "main",
		Plans: []*dsl.CompiledPlan{{
			Name: "main",
			Departments: []dsl.DepartmentDef{
				{ID: "warehouse", Stages: wflStages("W1", "W2")},
				{ID: "billing", Stages: []dsl.StageDef{{Type: "receive_task", NodeID: "Receive_Bid", Extras: map[string]string{"message": "bid"}}}},
			},
			Execution: dsl.ExecutionPlan{Steps: []dsl.ExecutionStep{{Parallel: []dsl.ParallelBranch{
				{DeptID: "warehouse", Steps: []dsl.ExecutionStep{{Sequential: []string{"warehouse"}}}},
				{DeptID: "billing", Steps: []dsl.ExecutionStep{{Sequential: []string{"billing"}}}},
			}}}},
		}},
	}
}

// Two parallel branches each hold a node, so the column names both, and a branch that ends
// and waits at the join leaves it.
func TestExecute_ParallelBranchesKeepEveryLiveNodeInTheColumn(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflBillingBranchCollab("billing"))
	var bothOpen, atJoin []domain.NodeKey
	wflclock.After(env, func() { bothOpen = lastNodeWrite(fakes) }, 3*time.Second)
	wflSignalAt(env, 5*time.Second, "stage-transition", wflDone("warehouse", "W1", 1))
	wflclock.After(env, func() { atJoin = lastNodeWrite(fakes) }, 8*time.Second)
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("billing", "B1", 1))
	wflSignalAt(env, 12*time.Second, "stage-transition", wflDone("billing", "B2", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.Equal(t, []domain.NodeKey{"billing/B1", "warehouse/W1"}, bothOpen, "both branches' tasks, in key order")
	assert.Equal(t, []domain.NodeKey{"billing/B1"}, atJoin, "the finished branch left the column")
}

// A receive wait in one branch stays in the column while the other branch moves on.
func TestExecute_AReceiveWaitStaysInTheColumnWhileAnotherBranchMoves(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflReceiveBesideTasks())
	wflSignalAt(env, 5*time.Second, "stage-transition", wflDone("warehouse", "W1", 1))
	var afterMove []domain.NodeKey
	wflclock.After(env, func() { afterMove = lastNodeWrite(fakes) }, 8*time.Second)
	wflSignalAt(env, 10*time.Second, port.SignalInstanceExternalAnswer, externalAnswerWire{Key: "billing/Receive_Bid"})
	var afterAnswer []domain.NodeKey
	wflclock.After(env, func() { afterAnswer = lastNodeWrite(fakes) }, 12*time.Second)
	wflSignalAt(env, 14*time.Second, "stage-transition", wflDone("warehouse", "W2", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.Equal(t, []domain.NodeKey{"billing/Receive_Bid", "warehouse/W2"}, afterMove)
	assert.Equal(t, []domain.NodeKey{"warehouse/W2"}, afterAnswer, "the answered receive step left the column")
}

// A force-forward of one branch drops that branch's node and keeps the other branch's.
func TestExecute_ForceForwardOfOneBranchKeepsTheOtherBranchesNode(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflBillingBranchCollab("billing"))
	wflSignalAt(env, 5*time.Second, "instance-force-forward", adminSignalWire{AdminUserID: "admin-2", TargetDeptID: "billing", TargetNodeKey: "billing/B2", RecordVersion: 4})
	var afterForward []domain.NodeKey
	wflclock.After(env, func() { afterForward = lastNodeWrite(fakes) }, 8*time.Second)
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("warehouse", "W1", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.Equal(t, []domain.NodeKey{"warehouse/W1"}, afterForward)
}

// A force-back inside a gateway rewinds every branch: the column holds the returned-to node alone.
func TestExecute_ForceBackOfAGatewayLeavesTheReturnedToNodeAlone(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflIntakeThenFork())
	wflSignalAt(env, 2*time.Second, "stage-transition", wflDone("intake", "Intake", 1))
	var bothOpen, afterBack []domain.NodeKey
	wflclock.After(env, func() { bothOpen = lastNodeWrite(fakes) }, 4*time.Second)
	wflSignalAt(env, 5*time.Second, "instance-force-back", adminSignalWire{AdminUserID: "admin-7", RecordVersion: 9})
	wflclock.After(env, func() { afterBack = lastNodeWrite(fakes) }, 7*time.Second)
	wflSignalAt(env, 8*time.Second, "stage-transition", wflDone("intake", "Intake", 2))
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("warehouse", "Pack", 1))
	wflSignalAt(env, 12*time.Second, "stage-transition", wflDone("billing", "Charge", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.Equal(t, []domain.NodeKey{"billing/Charge", "warehouse/Pack"}, bothOpen)
	assert.Equal(t, []domain.NodeKey{"intake/Intake"}, afterBack, "the rewound and saved branches are not current")
}

// The status query names a receive wait among the current nodes and leaves it out of the active tasks.
func TestExecute_TheStatusQueryNamesAReceiveWaitAmongTheCurrentNodes(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflReceiveBesideTasks())
	var status wfengine.WorkflowStatusQuery
	wflQueryStatusAt(t, env, 3*time.Second, &status)
	wflSignalAt(env, 5*time.Second, port.SignalInstanceExternalAnswer, externalAnswerWire{Key: "billing/Receive_Bid"})
	wflSignalAt(env, 6*time.Second, "stage-transition", wflDone("warehouse", "W1", 1))
	wflSignalAt(env, 7*time.Second, "stage-transition", wflDone("warehouse", "W2", 1))

	_, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, []domain.NodeKey{"billing/Receive_Bid", "warehouse/W1"}, status.CurrentNodeKeys)
	assert.Equal(t, []domain.NodeKey{"warehouse/W1"}, status.ActiveTasks)
}
