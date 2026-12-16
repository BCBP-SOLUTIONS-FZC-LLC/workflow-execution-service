package temporal_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"

	outboundtemporal "github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/temporal"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

// The instance repo is seeded for every task the fake task repo holds: an
// event's common core is built from the instance row, so a task with no
// instance behind it would emit a payload with empty identifiers.
func newAssignmentTestDeps(tasks *fakeTaskRepo, assignments *fakeAssignmentRepo) (*outboundtemporal.Deps, *fakeOutbox) {
	outbox := &fakeOutbox{}
	instances := newFakeInstanceRepo()
	for _, task := range tasks.byID {
		instances.byID[task.WorkflowInstanceID] = &domain.Instance{
			ID:                task.WorkflowInstanceID,
			SubjectID:         "subject-1",
			BusinessKey:       "key-1",
			WorkflowVersionID: uuid.New(),
		}
	}
	deps := &outboundtemporal.Deps{
		Tasks:       tasks,
		Assignments: assignments,
		Instances:   instances,
		Outbox:      outbox,
		Transactor:  fakeTransactor{},
		Validator:   realValidator(),
	}
	return deps, outbox
}

func TestCompleteAssignment_AllDoneWhenNoActiveAssignmentsRemain(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New()}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(assignment))

	out, err := deps.CompleteAssignment(context.Background(), port.CompleteAssignmentInput{
		TaskID: taskID.String(), UserID: assignment.UserID.String(), TenantID: uuid.New().String(), ResultJSON: `{"decision":"approved"}`,
	})
	require.NoError(t, err)
	assert.True(t, out.AllDone)
	require.Len(t, outbox.enqueued, 1)
	assert.Equal(t, domain.EventWorkflowTaskCompleted, outbox.enqueued[0].Type)
}

func TestCompleteAssignment_ClosesAnotherAssignmentStillActive(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	completing := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New()}
	stillActive := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New()}
	deps, _ := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(completing, stillActive))

	out, err := deps.CompleteAssignment(context.Background(), port.CompleteAssignmentInput{
		TaskID: taskID.String(), UserID: completing.UserID.String(), TenantID: uuid.New().String(), ResultJSON: `{}`,
	})
	require.NoError(t, err)
	assert.True(t, out.AllDone, "the co-assignee's open assignment is closed with the completion")
}

// TestCompleteAssignment_CompleteError forces Assignments.Complete to fail.
func TestCompleteAssignment_CompleteError(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New()}
	assignments := newFakeAssignmentRepo(assignment)
	assignments.completeErr = errBoom
	deps, _ := newAssignmentTestDeps(newFakeTaskRepo(task), assignments)

	_, err := deps.CompleteAssignment(context.Background(), port.CompleteAssignmentInput{
		TaskID: taskID.String(), UserID: assignment.UserID.String(), TenantID: uuid.New().String(), ResultJSON: `{}`,
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "complete assignment")
}

func TestDeferTask_ClosesTheTaskAndNamesWhereTheInstanceGoes(t *testing.T) {
	tenantID, deferrerID := uuid.New(), uuid.New()
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), NodeKey: "sales/review", AssigneeMode: "single", RecordVersion: 1}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: deferrerID}
	tasks := newFakeTaskRepo(task)
	assignments := newFakeAssignmentRepo(assignment)
	deps, outbox := newAssignmentTestDeps(tasks, assignments)

	err := deps.DeferTask(context.Background(), port.DeferTaskInput{
		TaskID: taskID.String(), TenantID: tenantID.String(), UserID: deferrerID.String(),
		AssignmentID: assignment.ID.String(), Reason: "not ready yet", DeferredToNodeKey: "sales/prepare", RecordVersion: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, domain.TaskStatusDeferred, task.Status)
	assert.False(t, assignment.IsActive)
	assert.Len(t, tasks.byID, 1, "a defer creates no replacement task: the earlier node's task is made when it runs again")

	require.Len(t, outbox.enqueued, 1)
	assert.Equal(t, domain.EventWorkflowTaskDeferred, outbox.enqueued[0].Type)
	var payload domain.WorkflowTaskDeferredPayload
	require.NoError(t, json.Unmarshal(outbox.enqueued[0].Payload, &payload))
	assert.Equal(t, "sales/prepare", payload.DeferredToNodeKey)
}

// TestCompleteAssignment_RetriedCall_NoOp is the regression test for the
// missing-record-version-guard finding: a retried CompleteAssignment (the
// assignment already completed by a prior attempt whose ack was lost) must
// no-op rather than error or re-enqueue workflow.task.completed.
func TestCompleteAssignment_RetriedCall_NoOp(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New()}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(assignment))

	in := port.CompleteAssignmentInput{TaskID: taskID.String(), UserID: assignment.UserID.String(), TenantID: uuid.New().String(), ResultJSON: `{"decision":"approved"}`}

	out1, err := deps.CompleteAssignment(context.Background(), in)
	require.NoError(t, err)

	out2, err := deps.CompleteAssignment(context.Background(), in)
	require.NoError(t, err, "a retried CompleteAssignment must succeed idempotently, not error")
	assert.Equal(t, out1.AllDone, out2.AllDone)
	assert.Len(t, outbox.enqueued, 1, "retry must not re-enqueue workflow.task.completed")
}

// TestDeferTask_RetriedCall_IsIdempotent: a retry after a lost ack finds the
// deferring assignment completed and must not re-enqueue workflow.task.deferred.
func TestDeferTask_RetriedCall_IsIdempotent(t *testing.T) {
	tenantID, deferrerID := uuid.New(), uuid.New()
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), NodeKey: "sales/review", AssigneeMode: "single", RecordVersion: 1}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: deferrerID}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(assignment))

	in := port.DeferTaskInput{
		TaskID: taskID.String(), TenantID: tenantID.String(), UserID: deferrerID.String(),
		AssignmentID: assignment.ID.String(), Reason: "not ready yet", DeferredToNodeKey: "sales/prepare", RecordVersion: 1,
	}

	require.NoError(t, deps.DeferTask(context.Background(), in))
	require.NoError(t, deps.DeferTask(context.Background(), in), "a retried DeferTask must succeed idempotently, not error")

	assert.Len(t, outbox.enqueued, 1, "retry must not re-enqueue workflow.task.deferred")
}

func TestDeferTask_StaleRecordVersion_ConflictsAndChangesNothing(t *testing.T) {
	tenantID, deferrerID := uuid.New(), uuid.New()
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), NodeKey: "sales/review", RecordVersion: 3}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: deferrerID, IsActive: true}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(assignment))

	err := deps.DeferTask(context.Background(), port.DeferTaskInput{
		TaskID: taskID.String(), TenantID: tenantID.String(), UserID: deferrerID.String(),
		AssignmentID: assignment.ID.String(), Reason: "not ready yet", RecordVersion: 2,
	})
	require.ErrorIs(t, err, domain.ErrRecordVersionConflict)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	assert.True(t, appErr.NonRetryable())
	assert.NotEqual(t, domain.TaskStatusDeferred, task.Status)
	assert.True(t, assignment.IsActive)
	assert.Empty(t, outbox.enqueued)
}

// TestDeferTask_GetAssignmentError forces Assignments.GetByID to fail.
func TestDeferTask_GetAssignmentError(t *testing.T) {
	tenantID, deferrerID := uuid.New(), uuid.New()
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), NodeKey: "sales/review", RecordVersion: 1}
	assignments := newFakeAssignmentRepo()
	assignments.getByIDErr = errBoom
	deps, _ := newAssignmentTestDeps(newFakeTaskRepo(task), assignments)

	err := deps.DeferTask(context.Background(), port.DeferTaskInput{
		TaskID: taskID.String(), TenantID: tenantID.String(), UserID: deferrerID.String(),
		AssignmentID: uuid.New().String(), Reason: "not ready yet", RecordVersion: 1,
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "get assignment")
}

// TestDeferTask_MarkDeferredError forces the Tasks.UpdateStatus call that
// marks the task DEFERRED to fail.
func TestDeferTask_MarkDeferredError(t *testing.T) {
	tenantID, deferrerID := uuid.New(), uuid.New()
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), NodeKey: "sales/review", RecordVersion: 1}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: deferrerID}
	tasks := newFakeTaskRepo(task)
	tasks.updateStatusErr = errBoom
	deps, _ := newAssignmentTestDeps(tasks, newFakeAssignmentRepo(assignment))

	err := deps.DeferTask(context.Background(), port.DeferTaskInput{
		TaskID: taskID.String(), TenantID: tenantID.String(), UserID: deferrerID.String(),
		AssignmentID: assignment.ID.String(), Reason: "not ready yet", RecordVersion: 1,
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "mark task deferred")
}

// TestDeferTask_CompleteDeferringAssignmentError forces the
// Assignments.Complete call on the deferring assignment itself to fail.
func TestDeferTask_CompleteDeferringAssignmentError(t *testing.T) {
	tenantID, deferrerID := uuid.New(), uuid.New()
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), NodeKey: "sales/review", RecordVersion: 1}
	assignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: deferrerID}
	assignments := newFakeAssignmentRepo(assignment)
	assignments.completeErr = errBoom
	deps, _ := newAssignmentTestDeps(newFakeTaskRepo(task), assignments)

	err := deps.DeferTask(context.Background(), port.DeferTaskInput{
		TaskID: taskID.String(), TenantID: tenantID.String(), UserID: deferrerID.String(),
		AssignmentID: assignment.ID.String(), Reason: "not ready yet", RecordVersion: 1,
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "complete deferring assignment")
}

func TestReassignAssignment_VacatesOldInsertsNew(t *testing.T) {
	taskID, oldUser, newUser, adminUser := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	oldAssignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: oldUser}
	// A co-assignee on the same multi-assignee task, untouched by this
	// reassignment — exercises vacateAssignmentsFor's skip branch for an
	// active assignment that isn't the one being reassigned.
	coAssignee := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New()}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(oldAssignment, coAssignee))

	err := deps.ReassignAssignment(context.Background(), port.ReassignAssignmentInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), OldUserID: oldUser.String(),
		NewUserID: newUser.String(), AdminUserID: adminUser.String(), RecordVersion: 1,
	})
	require.NoError(t, err)
	assert.False(t, oldAssignment.IsActive)
	assert.True(t, coAssignee.IsActive, "an active assignment for a different user must not be vacated")
	require.Len(t, outbox.enqueued, 1)
	assert.Equal(t, domain.EventWorkflowTaskReassigned, outbox.enqueued[0].Type)
}

// TestReassignAssignment_RetriedCall_NoOp is the regression test for the
// retry-forever finding: a retried ReassignAssignment (newUser already
// active from a prior attempt whose ack was lost) must no-op rather than
// hit uq_workflow_task_assignment_active and retry forever.
func TestReassignAssignment_RetriedCall_NoOp(t *testing.T) {
	taskID, oldUser, newUser, adminUser := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	oldAssignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: oldUser}
	assignments := newFakeAssignmentRepo(oldAssignment)
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), assignments)

	in := port.ReassignAssignmentInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), OldUserID: oldUser.String(),
		NewUserID: newUser.String(), AdminUserID: adminUser.String(), RecordVersion: 1,
	}

	require.NoError(t, deps.ReassignAssignment(context.Background(), in))
	require.NoError(t, deps.ReassignAssignment(context.Background(), in), "a retried ReassignAssignment must succeed idempotently, not error")

	newUserActiveCount := 0
	for _, a := range assignments.byID {
		if a.UserID == newUser && a.IsActive {
			newUserActiveCount++
		}
	}
	assert.Equal(t, 1, newUserActiveCount, "retry must not create a second active assignment for newUser")
	assert.Len(t, outbox.enqueued, 1, "retry must not re-enqueue workflow.task.reassigned")
}

// Two concurrent reassign requests can share the same stale RecordVersion
// and OldUserID; only the first may win.
func TestReassignAssignment_ConcurrentOverridesShareStaleVersion_OnlyOneWins(t *testing.T) {
	taskID, oldUser, userX, userY, adminA, adminB := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	oldAssignment := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: oldUser}
	assignments := newFakeAssignmentRepo(oldAssignment)
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), assignments)

	// Both admins' requests captured the same pre-race record_version (1)
	// and the same OldUserID (the original assignee, still active for both
	// at HTTP-request time).
	fromAdminA := port.ReassignAssignmentInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), OldUserID: oldUser.String(),
		NewUserID: userX.String(), AdminUserID: adminA.String(), RecordVersion: 1,
	}
	fromAdminB := port.ReassignAssignmentInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), OldUserID: oldUser.String(),
		NewUserID: userY.String(), AdminUserID: adminB.String(), RecordVersion: 1,
	}

	require.NoError(t, deps.ReassignAssignment(context.Background(), fromAdminA), "the first arrival should win the race")

	err := deps.ReassignAssignment(context.Background(), fromAdminB)
	require.Error(t, err, "the second arrival must be rejected, not silently create a second active assignee")

	var activeUserIDs []uuid.UUID
	for _, a := range assignments.byID {
		if a.IsActive {
			activeUserIDs = append(activeUserIDs, a.UserID)
		}
	}
	assert.Equal(t, []uuid.UUID{userX}, activeUserIDs, "exactly one assignee (the race winner) must be active")
	require.Len(t, outbox.enqueued, 1, "only the winning reassignment enqueues workflow.task.reassigned")
}

func TestUpdateTaskStatus_Failed_EnqueuesTaskFailed(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	assignee := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New()}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(assignee))

	err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusFailed, RecordVersion: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, domain.TaskStatusFailed, task.Status)
	require.Len(t, outbox.enqueued, 1)
	assert.Equal(t, domain.EventWorkflowTaskFailed, outbox.enqueued[0].Type)

	var payload domain.WorkflowTaskFailedPayload
	require.NoError(t, json.Unmarshal(outbox.enqueued[0].Payload, &payload))
	assert.Equal(t, []uuid.UUID{assignee.UserID}, payload.AssigneeUserIDs, "assignee_user_ids must not be omitted — the schema requires it non-null")
}

func TestUpdateTaskStatus_Failed_VacatesTheAssignmentsAndStillNamesThem(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	assignee := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New(), IsActive: true}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo(assignee))

	err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusFailed, RecordVersion: 1,
	})
	require.NoError(t, err)
	assert.False(t, assignee.IsActive, "a failed task keeps no active assignment, as one failed by a cascade keeps none")

	require.Len(t, outbox.enqueued, 1)
	var payload domain.WorkflowTaskFailedPayload
	require.NoError(t, json.Unmarshal(outbox.enqueued[0].Payload, &payload))
	assert.Equal(t, []uuid.UUID{assignee.UserID}, payload.AssigneeUserIDs, "the failed event still names who held the task")
}

func TestUpdateTaskStatus_Failed_CarriesTheErrorClass(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo())

	err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusFailed, RecordVersion: 1,
		ErrorClass: "upstream_timeout",
	})
	require.NoError(t, err)

	require.Len(t, outbox.enqueued, 1)
	var payload domain.WorkflowTaskFailedPayload
	require.NoError(t, json.Unmarshal(outbox.enqueued[0].Payload, &payload))
	assert.Equal(t, "upstream_timeout", payload.ErrorClass)
	assert.Equal(t, "stage_fail", payload.CascadeSource)
}

func TestUpdateTaskStatus_NonFailed_NoEvent(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo())

	err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusCompleted, RecordVersion: 1,
	})
	require.NoError(t, err)
	assert.Empty(t, outbox.enqueued)
}

// A task whose scope the workflow abandoned is superseded like one an admin
// routed past: its assignments are vacated and the dashboards are told.
func TestUpdateTaskStatus_Superseded_VacatesAndEnqueuesTaskSuperseded(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), Status: domain.TaskStatusReady, RecordVersion: 1}
	assignee := &domain.TaskAssignment{ID: uuid.New(), TaskID: taskID, UserID: uuid.New(), IsActive: true}
	assignments := newFakeAssignmentRepo(assignee)
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), assignments)

	err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusSuperseded,
	})
	require.NoError(t, err)
	assert.Equal(t, domain.TaskStatusSuperseded, task.Status)
	assert.False(t, assignee.IsActive, "the superseded task keeps no active assignment")
	require.Len(t, outbox.enqueued, 1)
	assert.Equal(t, domain.EventWorkflowTaskSuperseded, outbox.enqueued[0].Type)
}

// A task already settled is not superseded: the abandonment can race the
// completion it was abandoned by.
func TestUpdateTaskStatus_Superseded_LeavesASettledTaskAlone(t *testing.T) {
	for _, status := range []domain.TaskStatus{domain.TaskStatusCompleted, domain.TaskStatusFailed, domain.TaskStatusSuperseded} {
		taskID := uuid.New()
		task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), Status: status, RecordVersion: 1}
		deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo())

		err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
			TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusSuperseded,
		})
		require.NoError(t, err)
		assert.Equal(t, status, task.Status)
		assert.Empty(t, outbox.enqueued, "status %s", status)
	}
}

// TestUpdateTaskStatus_GetTaskError forces Tasks.GetByID to fail.
func TestUpdateTaskStatus_GetTaskError(t *testing.T) {
	taskID := uuid.New()
	tasks := newFakeTaskRepo()
	tasks.getByIDErr = errBoom
	deps, _ := newAssignmentTestDeps(tasks, newFakeAssignmentRepo())

	err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusFailed, RecordVersion: 1,
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "get task")
}

// TestUpdateTaskStatus_ListActiveAssignmentsError forces
// Assignments.ListActiveByTask to fail once the status write to FAILED has
// already succeeded.
func TestUpdateTaskStatus_ListActiveAssignmentsError(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	assignments := newFakeAssignmentRepo()
	assignments.listActiveErr = errBoom
	deps, _ := newAssignmentTestDeps(newFakeTaskRepo(task), assignments)

	err := deps.UpdateTaskStatus(context.Background(), port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusFailed, RecordVersion: 1,
	})
	require.Error(t, err)
	assert.ErrorContains(t, err, "list active assignments")
}

// TestUpdateTaskStatus_RetriedCall_NoOp is the regression test for the
// idempotency finding: a lost-ack Temporal retry replays the same
// (stale-by-then) in.RecordVersion. UpdateTaskStatus must refetch and no-op
// once the task is already in the target status, not reuse in.RecordVersion
// for the write and hit an unclassified, retried-forever version conflict.
func TestUpdateTaskStatus_RetriedCall_NoOp(t *testing.T) {
	taskID := uuid.New()
	task := &domain.Task{ID: taskID, WorkflowInstanceID: uuid.New(), RecordVersion: 1}
	deps, outbox := newAssignmentTestDeps(newFakeTaskRepo(task), newFakeAssignmentRepo())

	in := port.UpdateTaskStatusInput{
		TaskID: taskID.String(), TenantID: uuid.New().String(), Status: domain.TaskStatusFailed, RecordVersion: 1,
	}
	require.NoError(t, deps.UpdateTaskStatus(context.Background(), in))
	require.NoError(t, deps.UpdateTaskStatus(context.Background(), in), "a retried UpdateTaskStatus must succeed idempotently, not error on the now-stale RecordVersion")
	assert.Len(t, outbox.enqueued, 1, "retry must not re-enqueue workflow.task.failed")
}

func TestCompleteAssignment_TheCompletedEventOfAConnectorStepCarriesItsTypeAndMappedOutputs(t *testing.T) {
	t.Parallel()
	email := "email.send"
	cases := []struct {
		name          string
		connectorType *string
		result        string
		wantOutputs   string
	}{
		{"a connector step", &email, `{"recipients":["a@example.com"],"attachment_hashes":["ab12"]}`, `{"recipients":["a@example.com"],"attachment_hashes":["ab12"]}`},
		{"a connector step with no outputs", &email, `{}`, `{}`},
		{"a connector step with no result", &email, "", ""},
		{"outputs too large for an event", &email, `{"body":"` + strings.Repeat("x", 201*1024) + `"}`, ""},
		{"outputs too large once escaped", &email, `{"body":"` + strings.Repeat("<", 40*1024) + `"}`, ""},
		{"a person's step", nil, `{"approved":true}`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			world := wkactNewWorld()
			deps, _ := wkactNewDeps(t, world)
			tenant := uuid.New()
			inst := world.addInstance(tenant, domain.InstanceStatusRunning)
			task := world.addTask(tenant, inst, "sales/issue", domain.TaskStatusInProgress)
			task.ConnectorType = tc.connectorType
			holder := world.addAssignment(tenant, task, true)

			_, err := deps.CompleteAssignment(context.Background(), port.CompleteAssignmentInput{
				TenantID: tenant.String(), TaskID: task.ID.String(), UserID: holder.UserID.String(), ResultJSON: tc.result,
			})

			require.NoError(t, err)
			events := world.eventsOfType(domain.EventWorkflowTaskCompleted)
			require.Len(t, events, 1)
			var data map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(events[0].Payload, &data))
			if tc.connectorType == nil {
				assert.NotContains(t, data, "connector_type")
			} else {
				assert.JSONEq(t, `"email.send"`, string(data["connector_type"]))
			}
			if tc.wantOutputs == "" {
				assert.NotContains(t, data, "mapped_outputs")
			} else {
				assert.JSONEq(t, tc.wantOutputs, string(data["mapped_outputs"]))
			}
		})
	}
}

func TestCompleteAssignment_ByService_NamesThePersonWhoDecided(t *testing.T) {
	t.Parallel()
	for _, heldBefore := range []bool{false, true} {
		world := wkactNewWorld()
		deps, _ := wkactNewDeps(t, world)
		tenant, decider := uuid.New(), uuid.New()
		inst := world.addInstance(tenant, domain.InstanceStatusRunning)
		task := world.addTask(tenant, inst, "sales/decide", domain.TaskStatusInProgress)
		assignee := world.addAssignment(tenant, task, true)
		if heldBefore {
			world.addAssignment(tenant, task, false).UserID = decider
		}
		in := port.CompleteAssignmentInput{
			TenantID: tenant.String(), TaskID: task.ID.String(), UserID: decider.String(), ResultJSON: `{"decision":"approve"}`, ByService: true,
		}

		out, err := deps.CompleteAssignment(context.Background(), in)

		require.NoError(t, err)
		assert.True(t, out.AllDone)
		assert.False(t, world.assignments[assignee.ID].IsActive)
		assert.Nil(t, world.assignments[assignee.ID].CompletedAt, "the assignee did not decide")
		requireDeciderCompletedOnce(t, world, task.ID, decider)

		out, err = deps.CompleteAssignment(context.Background(), in)
		require.NoError(t, err)
		assert.True(t, out.AllDone, "a retry after a lost answer changes nothing")
		requireDeciderCompletedOnce(t, world, task.ID, decider)
	}
}

func requireDeciderCompletedOnce(t *testing.T, world *wkactWorld, taskID, decider uuid.UUID) {
	t.Helper()
	completed := 0
	for _, a := range world.assignments {
		if a.TaskID == taskID && a.CompletedAt != nil {
			completed++
			assert.Equal(t, decider, a.UserID)
			assert.JSONEq(t, `{"decision":"approve"}`, string(a.ResultJSON))
		}
	}
	assert.Equal(t, 1, completed)
	events := world.eventsOfType(domain.EventWorkflowTaskCompleted)
	require.Len(t, events, 1)
	var data struct {
		CompletedByUserID uuid.UUID `json:"completed_by_user_id"`
	}
	require.NoError(t, json.Unmarshal(events[0].Payload, &data))
	assert.Equal(t, decider, data.CompletedByUserID)
}

func TestCompleteAssignment_ByService_AnAssigneeWhoDecidedCompletesTheirOwnAssignment(t *testing.T) {
	t.Parallel()
	world := wkactNewWorld()
	deps, _ := wkactNewDeps(t, world)
	tenant := uuid.New()
	task := world.addTask(tenant, world.addInstance(tenant, domain.InstanceStatusRunning), "sales/decide", domain.TaskStatusInProgress)
	holder := world.addAssignment(tenant, task, true)

	_, err := deps.CompleteAssignment(context.Background(), port.CompleteAssignmentInput{
		TenantID: tenant.String(), TaskID: task.ID.String(), UserID: holder.UserID.String(), ByService: true,
	})

	require.NoError(t, err)
	assert.Len(t, world.assignments, 1)
	assert.NotNil(t, world.assignments[holder.ID].CompletedAt)
}
