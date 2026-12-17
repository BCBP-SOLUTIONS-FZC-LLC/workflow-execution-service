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
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/wflclock"
)

// A task completed while its branch is saved for a fork rerun is applied, and the branch stops at its
// next step until the rerun ends.
func TestExecute_ATaskCompletedWhileItsBranchIsSavedIsAppliedAndTheBranchStopsAtTheNextStep(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	fakes := wflNewFakes()
	collab := wflIntakeThenFork()
	collab.Plans[0].Departments[1].Stages = wflStages("Pack", "Ship")
	wflRegisterAll(env, fakes, collab)
	wflSignalAt(env, 2*time.Second, "stage-transition", wflDone("intake", "Intake", 1))
	wflSignalAt(env, 5*time.Second, "instance-force-back", adminSignalWire{AdminUserID: "admin-7", RecordVersion: 9})
	wflSignalAt(env, 6*time.Second, "stage-transition", wflDone("warehouse", "Pack", 1))
	var createdWhileSaved []domain.NodeKey
	wflclock.After(env, func() { createdWhileSaved = slices.Clone(wflNodesCreated(fakes)) }, 7*time.Second)
	wflSignalAt(env, 8*time.Second, "stage-transition", wflDone("intake", "Intake", 2))
	wflSignalAt(env, 10*time.Second, "stage-transition", wflDone("warehouse", "Ship", 1))
	wflSignalAt(env, 11*time.Second, "stage-transition", wflDone("billing", "Charge", 1))

	status, err := wflStart(t, env, fakes, "")

	require.NoError(t, err)
	assert.Equal(t, domain.InstanceStatusCompleted, status)
	assert.NotContains(t, createdWhileSaved, domain.NodeKey("warehouse/Ship"), "the saved branch stops at its next step")
	assert.Contains(t, wflNodesCreated(fakes), domain.NodeKey("warehouse/Ship"), "and goes on when the rerun ends")
	var completed []string
	for _, in := range wflInputs[port.CompleteAssignmentInput](fakes, port.ActivityCompleteAssignment) {
		completed = append(completed, in.TaskID)
	}
	assert.Contains(t, completed, "warehouse/Pack", "the completion during the rerun was applied")
	audits := wflInputs[port.RecordForceRouteInput](fakes, port.ActivityRecordForceRoute)
	require.Len(t, audits, 1)
	assert.Empty(t, audits[0].OldNodeKeys)
}
