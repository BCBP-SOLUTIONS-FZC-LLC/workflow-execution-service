package service_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

// Under assignee_mode=all only the lead acts for the group (Swagger AssigneeMode, workflow spec §2.3);
// anyone else is refused NOT_ASSIGNEE, and so is everybody when no lead exists.

func TestTaskAllMode_NonLeadAssignee_IsRefusedOnCompleteAndDefer(t *testing.T) {
	h := csdNewTaskHarness(t, "all", csdReviewStage())
	h.other.IsLead = true // the caller is an active assignee, but not the lead

	_, err := h.svc.Complete(context.Background(), h.tenantID, h.task.ID, h.callerID, csdCompleteResult, csdTaskVersion)
	require.ErrorIs(t, err, port.ErrNotAssignee)

	_, err = h.svc.Defer(context.Background(), h.tenantID, h.task.ID, h.callerID, "back", csdTaskVersion)
	require.ErrorIs(t, err, port.ErrNotAssignee)

	assert.Empty(t, h.temporal.signals, "a refused non-lead sends nothing to the workflow")
	assert.EqualValues(t, csdTaskVersion, h.task.RecordVersion)
}

func TestTaskAllMode_NoLead_NobodyCanComplete(t *testing.T) {
	h := csdNewTaskHarness(t, "all", csdReviewStage())

	for _, id := range []uuid.UUID{h.callerID, h.otherID} {
		_, err := h.svc.Complete(context.Background(), h.tenantID, h.task.ID, id, csdCompleteResult, csdTaskVersion)
		require.ErrorIs(t, err, port.ErrNotAssignee, "user %s", id)
	}
	assert.Empty(t, h.temporal.signals)
}
