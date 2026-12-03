package workflow

import (
	"testing"

	"go.temporal.io/sdk/worker"
	sdkworkflow "go.temporal.io/sdk/workflow"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

// The history was recorded from a run on the code before base dates existed: a task whose
// due date had passed and whose follow-up timer fired, with a pause and a resume.
func TestExecute_ReplaysHistoryRecordedBeforeBaseDates(t *testing.T) {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(Execute, sdkworkflow.RegisterOptions{Name: port.WorkflowTypeExecute})
	if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/execute_sla_pause_v0.json"); err != nil {
		t.Fatalf("replay of a history recorded before base dates: %v", err)
	}
}
