package domain

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestWorkflowTaskCreatedPayload_ReopenedByTaskID(t *testing.T) {
	base := NewWorkflowTaskCreatedPayload(CommonCore{}, TaskScopedCore{}, "prep", nil, nil, nil, nil, nil)
	raw, err := json.Marshal(base)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "reopened_by_task_id")

	deferred := uuid.New()
	raw, err = json.Marshal(base.WithReopenedBy(deferred))
	require.NoError(t, err)
	require.Contains(t, string(raw), `"reopened_by_task_id":"`+deferred.String()+`"`)
}
