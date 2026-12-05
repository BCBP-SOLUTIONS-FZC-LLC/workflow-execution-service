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
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/wflclock"
)

func wflDeferBackSend(update string, env *testsuite.TestWorkflowEnvironment, answer *updateAnswer) func() {
	return func() {
		env.UpdateWorkflow("stage-defer:"+wflInstance, update, answer, deferWire{
			DeptID: "deptB", FromStage: "prep", Reason: "need more info", UserID: "user-1", RecordVersion: 1,
			TaskID: "deptB/B1", AssignmentID: "assign-1",
		})
	}
}

func wflDeferBack(update string, env *testsuite.TestWorkflowEnvironment, delay time.Duration, answer *updateAnswer) {
	wflclock.After(env, wflDeferBackSend(update, env, answer), delay)
}

// A second defer of a task whose first defer is still being applied changes
// nothing: the caller hears a refusal (so the service answers 409), the task is
// deferred once and the instance goes back one step only.
func TestExecute_SecondDeferOfTheSameTaskIsRefusedAndRoutesNothing(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflTwoDeptsCollab())
	wflSignalAt(env, 2*time.Second, "stage-transition", wflDone("deptA", "A1", 1))
	first, second := &updateAnswer{}, &updateAnswer{}
	wflclock.Together(env, 5*time.Second,
		wflDeferBackSend("defer-1", env, first),
		wflDeferBackSend("defer-2", env, second),
	)
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("deptA", "A1", 2))
	wflSignalAt(env, 12*time.Second, "stage-transition", wflDone("deptB", "B1", 2))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.True(t, first.completed && first.err == nil && first.rejected == nil, "the first defer was applied: %+v", first)
	refusal := second.rejected
	if refusal == nil {
		refusal = second.err
	}
	require.Error(t, refusal, "the second defer was refused: %+v", second)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, refusal, &appErr)
	assert.Equal(t, port.UpdateRefusedErrorType, appErr.Type())
	deferred := wflInputs[port.DeferTaskInput](fakes, port.ActivityDeferTask)
	require.Len(t, deferred, 1)
	assert.Equal(t, wflTenant, deferred[0].TenantID)
	assert.Equal(t, "deptB/B1", deferred[0].TaskID)
	assert.Equal(t, []domain.NodeKey{"deptA/A1", "deptB/B1", "deptA/A1", "deptB/B1"}, wflNodesCreated(fakes), "the instance went back one step, once")
}

// The task created when a defer reopens a department names the deferred task, so
// Notification can word it as a send-back without relying on event order.
func TestExecute_TaskReopenedByADeferNamesTheDeferredTask(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflTwoDeptsCollab())
	wflSignalAt(env, 2*time.Second, "stage-transition", wflDone("deptA", "A1", 1))
	wflDeferBack("defer-1", env, 5*time.Second, &updateAnswer{})
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("deptA", "A1", 2))
	wflSignalAt(env, 12*time.Second, "stage-transition", wflDone("deptB", "B1", 2))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	created := wflInputs[port.CreateTaskInput](fakes, port.ActivityCreateTask)
	require.Len(t, created, 4)
	assert.Empty(t, created[0].ReopenedByTaskID, "first creation is ordinary")
	assert.Empty(t, created[1].ReopenedByTaskID)
	assert.Equal(t, "deptB/B1", created[2].ReopenedByTaskID, "the reopened department's task names the deferred one")
	assert.Empty(t, created[3].ReopenedByTaskID, "consumed once")
}

func reopenedByOf(fakes *wflFakes) map[domain.NodeKey][]string {
	out := map[domain.NodeKey][]string{}
	for _, in := range wflInputs[port.CreateTaskInput](fakes, port.ActivityCreateTask) {
		out[in.NodeKey] = append(out[in.NodeKey], in.ReopenedByTaskID)
	}
	return out
}

// A defer whose write fails reopens nothing, so a later ordinary visit is not mislabelled.
func TestExecute_FailedDeferDoesNotMarkAnyLaterTaskAsReopened(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	fakes.failWith = func(name string, _ int) error {
		if name == port.ActivityDeferTask {
			return temporal.NewNonRetryableApplicationError("defer: lost the record_version race", port.VersionConflictErrorType, nil)
		}
		return nil
	}
	wflRegisterAll(env, fakes, wflTwoDeptsCollab())
	wflSignalAt(env, 2*time.Second, "stage-transition", wflDone("deptA", "A1", 1))
	wflDeferBack("defer-1", env, 5*time.Second, &updateAnswer{})
	wflSignalAt(env, 8*time.Second, "stage-transition", wflDone("deptB", "B1", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	for node, ids := range reopenedByOf(fakes) {
		for _, id := range ids {
			assert.Empty(t, id, "node %s", node)
		}
	}
}

// An admin force-back is audited as a route, not a defer: the task it recreates is not a send-back.
func TestExecute_AdminForceBackDoesNotMarkTheTaskAsReopened(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	wflRegisterAll(env, fakes, wflTwoDeptsCollab())
	wflSignalAt(env, 2*time.Second, "stage-transition", wflDone("deptA", "A1", 1))
	wflclock.After(env, func() {
		env.SignalWorkflow("instance-force-back:"+wflInstance, adminSignalWire{AdminUserID: "admin-1", RecordVersion: 1})
	}, 5*time.Second)
	wflSignalAt(env, 8*time.Second, "stage-transition", wflDone("deptA", "A1", 2))
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("deptB", "B1", 2))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	require.Len(t, wflInputs[port.CreateTaskInput](fakes, port.ActivityCreateTask), 4)
	for node, ids := range reopenedByOf(fakes) {
		for _, id := range ids {
			assert.Empty(t, id, "node %s", node)
		}
	}
}
