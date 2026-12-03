package workflow_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
