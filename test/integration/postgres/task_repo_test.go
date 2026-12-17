//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/fixtures"
)

func newTask(tenantID, instanceID uuid.UUID) *domain.Task {
	return &domain.Task{
		ID:                 uuid.New(),
		TenantID:           tenantID,
		WorkflowInstanceID: instanceID,
		NodeKey:            "finance/review",
		DepartmentID:       uuid.New(),
		Status:             domain.TaskStatusReady,
		AssigneeMode:       "single",
	}
}

func seedTaskAt(t *testing.T, superPool *pgcommon.Pool, ctx context.Context, id uuid.UUID, createdAt time.Time) {
	t.Helper()
	require.NoError(t, superPool.WithConn(ctx, func(ctx context.Context, conn *pgxpool.Conn) error {
		_, err := conn.Exec(ctx, `UPDATE workflow_task SET created_at = $2 WHERE id = $1`, id, createdAt)
		return err
	}))
}

func TestTaskRepo_CreateAndGetByID(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	tenantA := uuid.New()
	tenantB := uuid.New()
	inst := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, inst))

	task := newTask(tenantA, inst.ID)
	require.NoError(t, taskRepo.Create(ctx, task))
	assert.Equal(t, int64(1), task.RecordVersion)

	t.Run("same tenant can read it back", func(t *testing.T) {
		got, err := taskRepo.GetByID(ctx, tenantA, task.ID)
		require.NoError(t, err)
		assert.Equal(t, task.NodeKey, got.NodeKey)
	})

	t.Run("cross tenant sees not found", func(t *testing.T) {
		_, err := taskRepo.GetByID(ctx, tenantB, task.ID)
		assert.ErrorIs(t, err, domain.ErrNotFound)
	})

	t.Run("a task against a nonexistent instance is rejected", func(t *testing.T) {
		orphan := newTask(tenantA, uuid.New())
		assert.Error(t, taskRepo.Create(ctx, orphan))
	})
}

func TestTaskRepo_UpdateStatus(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	tenantA := uuid.New()
	inst := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, inst))
	task := newTask(tenantA, inst.ID)
	require.NoError(t, taskRepo.Create(ctx, task))

	t.Run("correct record_version succeeds and bumps it", func(t *testing.T) {
		updated, err := taskRepo.UpdateStatus(ctx, tenantA, task.ID, domain.TaskStatusInProgress, task.RecordVersion)
		require.NoError(t, err)
		assert.Equal(t, domain.TaskStatusInProgress, updated.Status)
		assert.Equal(t, task.RecordVersion+1, updated.RecordVersion)
		assert.Nil(t, updated.CompletedAt, "a non-terminal transition must not set completed_at")
	})

	t.Run("stale record_version returns a conflict, not not-found", func(t *testing.T) {
		_, err := taskRepo.UpdateStatus(ctx, tenantA, task.ID, domain.TaskStatusCompleted, task.RecordVersion)
		assert.ErrorIs(t, err, domain.ErrRecordVersionConflict)
	})
}

func TestTaskRepo_UpdateStatus_SetsCompletedAtOnlyForTerminalStatuses(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	for _, status := range []domain.TaskStatus{
		domain.TaskStatusCompleted, domain.TaskStatusDeferred, domain.TaskStatusFailed, domain.TaskStatusSuperseded,
	} {
		t.Run(string(status), func(t *testing.T) {
			tenantA := uuid.New()
			inst := newInstance(tenantA, time.Now().UTC())
			require.NoError(t, instanceRepo.Create(ctx, inst))
			task := newTask(tenantA, inst.ID)
			require.NoError(t, taskRepo.Create(ctx, task))

			updated, err := taskRepo.UpdateStatus(ctx, tenantA, task.ID, status, task.RecordVersion)
			require.NoError(t, err)
			require.NotNil(t, updated.CompletedAt)
			assert.WithinDuration(t, time.Now().UTC(), *updated.CompletedAt, 5*time.Second)
		})
	}
}

func TestTaskRepo_UpdateStatus_InvalidEnumSurfacesError(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	tenantA := uuid.New()
	inst := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, inst))
	task := newTask(tenantA, inst.ID)
	require.NoError(t, taskRepo.Create(ctx, task))

	_, err := taskRepo.UpdateStatus(ctx, tenantA, task.ID, domain.TaskStatus("NOT_A_REAL_STATUS"), task.RecordVersion)
	assert.Error(t, err)
}

func TestTaskRepo_BumpRecordVersion(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	tenantA := uuid.New()
	inst := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, inst))
	task := newTask(tenantA, inst.ID)
	require.NoError(t, taskRepo.Create(ctx, task))

	t.Run("matching record_version succeeds and bumps it", func(t *testing.T) {
		updated, err := taskRepo.BumpRecordVersion(ctx, tenantA, task.ID, task.RecordVersion)
		require.NoError(t, err)
		assert.Equal(t, task.RecordVersion+1, updated.RecordVersion)
	})

	t.Run("stale record_version returns a conflict, not not-found", func(t *testing.T) {
		_, err := taskRepo.BumpRecordVersion(ctx, tenantA, task.ID, task.RecordVersion)
		assert.ErrorIs(t, err, domain.ErrRecordVersionConflict)
	})

	t.Run("unknown task returns not-found, not a version conflict", func(t *testing.T) {
		_, err := taskRepo.BumpRecordVersion(ctx, tenantA, uuid.New(), 1)
		assert.ErrorIs(t, err, domain.ErrNotFound)
	})
}

func TestTaskRepo_ListByInstance_KeysetPagination(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	tenantA := uuid.New()
	inst := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, inst))

	base := time.Now().UTC().Add(-time.Hour)
	var seeded []uuid.UUID
	for i := 0; i < 4; i++ {
		task := newTask(tenantA, inst.ID)
		require.NoError(t, taskRepo.Create(ctx, task))
		seedTaskAt(t, superPool, ctx, task.ID, base.Add(time.Duration(i)*time.Minute))
		seeded = append(seeded, task.ID)
	}

	var collected []uuid.UUID
	var cursor *port.Cursor
	for {
		page, next, err := taskRepo.ListByInstance(ctx, tenantA, inst.ID, port.PageRequest{After: cursor, Limit: 2})
		require.NoError(t, err)
		for _, task := range page {
			collected = append(collected, task.ID)
		}
		if next == nil {
			break
		}
		cursor = next
	}

	require.Len(t, collected, 4)
	for i, id := range collected {
		assert.Equal(t, seeded[3-i], id, "page order mismatch at position %d", i)
	}
}

func TestTaskRepo_ListByTenant_Filters(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	assignmentRepo := postgres.NewTaskAssignmentRepo(appPool)
	ctx := context.Background()

	tenantA, tenantB := uuid.New(), uuid.New()
	instA := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, instA))

	ready := newTask(tenantA, instA.ID)
	require.NoError(t, taskRepo.Create(ctx, ready))

	inProgress := newTask(tenantA, instA.ID)
	require.NoError(t, taskRepo.Create(ctx, inProgress))
	_, err := taskRepo.UpdateStatus(ctx, tenantA, inProgress.ID, domain.TaskStatusInProgress, inProgress.RecordVersion)
	require.NoError(t, err)

	assignee := uuid.New()
	require.NoError(t, assignmentRepo.Create(ctx, &domain.TaskAssignment{
		ID: uuid.New(), TenantID: tenantA, TaskID: ready.ID, UserID: assignee,
	}))

	otherTenantTask := newTask(tenantB, instA.ID)
	instB := newInstance(tenantB, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, instB))
	otherTenantTask.WorkflowInstanceID = instB.ID
	require.NoError(t, taskRepo.Create(ctx, otherTenantTask))

	t.Run("unfiltered is tenant-scoped only", func(t *testing.T) {
		tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{}, port.PageRequest{Limit: 10})
		require.NoError(t, err)
		assert.Len(t, tasks, 2)
	})

	t.Run("status filter", func(t *testing.T) {
		status := domain.TaskStatusInProgress
		tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{Status: &status}, port.PageRequest{Limit: 10})
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.Equal(t, inProgress.ID, tasks[0].ID)
	})

	t.Run("workflow_instance_id filter", func(t *testing.T) {
		instC := newInstance(tenantA, time.Now().UTC())
		require.NoError(t, instanceRepo.Create(ctx, instC))
		otherInstanceTask := newTask(tenantA, instC.ID)
		require.NoError(t, taskRepo.Create(ctx, otherInstanceTask))

		tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{WorkflowInstanceID: &instC.ID}, port.PageRequest{Limit: 10})
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.Equal(t, otherInstanceTask.ID, tasks[0].ID)
	})

	t.Run("due_before filter", func(t *testing.T) {
		soonDue := newTask(tenantA, instA.ID)
		soon := time.Now().UTC().Add(time.Hour)
		soonDue.DueAt = &soon
		require.NoError(t, taskRepo.Create(ctx, soonDue))

		laterDue := newTask(tenantA, instA.ID)
		later := time.Now().UTC().Add(48 * time.Hour)
		laterDue.DueAt = &later
		require.NoError(t, taskRepo.Create(ctx, laterDue))

		cutoff := time.Now().UTC().Add(24 * time.Hour)
		tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{DueBefore: &cutoff}, port.PageRequest{Limit: 10})
		require.NoError(t, err)
		var ids []uuid.UUID
		for _, task := range tasks {
			ids = append(ids, task.ID)
		}
		assert.Contains(t, ids, soonDue.ID)
		assert.NotContains(t, ids, laterDue.ID)
	})

	t.Run("keyset pagination", func(t *testing.T) {
		tenantC := uuid.New()
		instD := newInstance(tenantC, time.Now().UTC())
		require.NoError(t, instanceRepo.Create(ctx, instD))

		base := time.Now().UTC().Add(-time.Hour)
		var seeded []uuid.UUID
		for i := 0; i < 3; i++ {
			task := newTask(tenantC, instD.ID)
			require.NoError(t, taskRepo.Create(ctx, task))
			seedTaskAt(t, superPool, ctx, task.ID, base.Add(time.Duration(i)*time.Minute))
			seeded = append(seeded, task.ID)
		}

		firstPage, next, err := taskRepo.ListByTenant(ctx, tenantC, port.TaskListFilter{}, port.PageRequest{Limit: 2})
		require.NoError(t, err)
		require.Len(t, firstPage, 2)
		require.NotNil(t, next)

		secondPage, next2, err := taskRepo.ListByTenant(ctx, tenantC, port.TaskListFilter{}, port.PageRequest{After: next, Limit: 2})
		require.NoError(t, err)
		require.Len(t, secondPage, 1)
		assert.Nil(t, next2)
		assert.Equal(t, seeded[0], secondPage[0].ID)
	})

	t.Run("assignee filter", func(t *testing.T) {
		tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{AssigneeUserID: &assignee}, port.PageRequest{Limit: 10})
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.Equal(t, ready.ID, tasks[0].ID)
	})

	t.Run("department filter matching nothing returns empty, not error", func(t *testing.T) {
		noMatch := uuid.New()
		tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{DepartmentID: &noMatch}, port.PageRequest{Limit: 10})
		require.NoError(t, err)
		assert.Empty(t, tasks)
	})

	t.Run("scope filter restricts to caller's departments and active assignments", func(t *testing.T) {
		t.Run("caller's own department sees that department's task only", func(t *testing.T) {
			tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{
				Scope: &port.ScopeFilter{DepartmentIDs: []uuid.UUID{ready.DepartmentID}, CallerUserID: uuid.New()},
			}, port.PageRequest{Limit: 10})
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			assert.Equal(t, ready.ID, tasks[0].ID)
		})

		t.Run("caller with an active assignment sees that task even outside their departments", func(t *testing.T) {
			tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{
				Scope: &port.ScopeFilter{DepartmentIDs: []uuid.UUID{uuid.New()}, CallerUserID: assignee},
			}, port.PageRequest{Limit: 10})
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			assert.Equal(t, ready.ID, tasks[0].ID)
		})

		t.Run("caller with no matching department or assignment sees nothing", func(t *testing.T) {
			tasks, _, err := taskRepo.ListByTenant(ctx, tenantA, port.TaskListFilter{
				Scope: &port.ScopeFilter{DepartmentIDs: []uuid.UUID{uuid.New()}, CallerUserID: uuid.New()},
			}, port.PageRequest{Limit: 10})
			require.NoError(t, err)
			assert.Empty(t, tasks)
		})
	})
}

func TestTaskRepo_ListByTenant_IncludeVacatedAnswersTheSameBeforeAndAfterTheVacate(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	assignmentRepo := postgres.NewTaskAssignmentRepo(appPool)
	ctx := context.Background()

	tenantA, tenantB := uuid.New(), uuid.New()
	user, replacement := uuid.New(), uuid.New()
	instA := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, instA))
	instB := newInstance(tenantB, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, instB))

	assign := func(tenantID, taskID, userID uuid.UUID) *domain.TaskAssignment {
		a := &domain.TaskAssignment{ID: uuid.New(), TenantID: tenantID, TaskID: taskID, UserID: userID}
		require.NoError(t, assignmentRepo.Create(ctx, a))
		return a
	}
	createTask := func(tenantID, instanceID uuid.UUID, status domain.TaskStatus) *domain.Task {
		task := newTask(tenantID, instanceID)
		require.NoError(t, taskRepo.Create(ctx, task))
		if status != domain.TaskStatusReady {
			_, err := taskRepo.UpdateStatus(ctx, tenantID, task.ID, status, task.RecordVersion)
			require.NoError(t, err)
		}
		return task
	}

	ready := createTask(tenantA, instA.ID, domain.TaskStatusReady)
	assign(tenantA, ready.ID, user)
	inProgress := createTask(tenantA, instA.ID, domain.TaskStatusInProgress)
	assign(tenantA, inProgress.ID, user)
	completed := createTask(tenantA, instA.ID, domain.TaskStatusCompleted)
	assign(tenantA, completed.ID, user)
	replaced := createTask(tenantA, instA.ID, domain.TaskStatusReady)
	moved := assign(tenantA, replaced.ID, user)
	_, err := assignmentRepo.VacateActive(ctx, tenantA, moved.ID)
	require.NoError(t, err)
	assign(tenantA, replaced.ID, replacement)
	otherTenant := createTask(tenantB, instB.ID, domain.TaskStatusReady)
	assign(tenantB, otherTenant.ID, user)

	list := func(t *testing.T, tenantID uuid.UUID, includeVacated bool) []uuid.UUID {
		t.Helper()
		tasks, _, err := taskRepo.ListByTenant(ctx, tenantID, port.TaskListFilter{AssigneeUserID: &user, IncludeVacated: includeVacated}, port.PageRequest{Limit: 50})
		require.NoError(t, err)
		ids := make([]uuid.UUID, len(tasks))
		for i, task := range tasks {
			ids[i] = task.ID
		}
		return ids
	}

	open := []uuid.UUID{ready.ID, inProgress.ID}
	assert.ElementsMatch(t, open, list(t, tenantA, true), "before the vacate: the open tasks, not the closed or replaced one")
	assert.ElementsMatch(t, []uuid.UUID{ready.ID, inProgress.ID, completed.ID}, list(t, tenantA, false), "without the flag the filter is unchanged")
	assert.ElementsMatch(t, []uuid.UUID{otherTenant.ID}, list(t, tenantB, true), "another tenant's rows stay in that tenant")

	vacated, err := assignmentRepo.VacateAllActiveByUser(ctx, tenantA, user)
	require.NoError(t, err)
	require.Len(t, vacated, 3, "the membership vacate ends the user's three active assignments in tenant A")

	assert.ElementsMatch(t, open, list(t, tenantA, true), "after the vacate: the same open tasks")
	assert.Empty(t, list(t, tenantA, false), "without the flag a vacated assignment matches nothing")
	assert.ElementsMatch(t, []uuid.UUID{otherTenant.ID}, list(t, tenantB, true), "the vacate in tenant A leaves tenant B alone")

	t.Run("a task reassigned after the vacate is no longer the user's", func(t *testing.T) {
		assign(tenantA, inProgress.ID, replacement)

		assert.ElementsMatch(t, []uuid.UUID{ready.ID}, list(t, tenantA, true))
	})
}

func TestTaskRepo_GetByInstanceAndNode(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	tenantA := uuid.New()
	inst := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, inst))

	t.Run("no task at this node is not-found", func(t *testing.T) {
		_, err := taskRepo.GetByInstanceAndNode(ctx, tenantA, inst.ID, "finance/review")
		assert.ErrorIs(t, err, domain.ErrNotFound)
	})

	first := newTask(tenantA, inst.ID)
	require.NoError(t, taskRepo.Create(ctx, first))
	seedTaskAt(t, superPool, ctx, first.ID, time.Now().UTC().Add(-time.Hour))

	second := newTask(tenantA, inst.ID) // same node_key ("finance/review") — a revisit
	require.NoError(t, taskRepo.Create(ctx, second))

	t.Run("returns the most recently created task at the node", func(t *testing.T) {
		got, err := taskRepo.GetByInstanceAndNode(ctx, tenantA, inst.ID, "finance/review")
		require.NoError(t, err)
		assert.Equal(t, second.ID, got.ID)
	})
}

func TestTaskRepo_UpdateScheduleDates(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instanceRepo := postgres.NewInstanceRepo(appPool)
	taskRepo := postgres.NewTaskRepo(appPool)
	ctx := context.Background()

	tenantA := uuid.New()
	inst := newInstance(tenantA, time.Now().UTC())
	require.NoError(t, instanceRepo.Create(ctx, inst))
	task := newTask(tenantA, inst.ID)
	require.NoError(t, taskRepo.Create(ctx, task))
	due := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)

	t.Run("correct record_version sets both dates and bumps the version", func(t *testing.T) {
		updated, err := taskRepo.UpdateScheduleDates(ctx, tenantA, task.ID, &due, nil, task.RecordVersion)
		require.NoError(t, err)
		require.NotNil(t, updated.DueAt)
		assert.True(t, updated.DueAt.Equal(due))
		assert.Nil(t, updated.FollowUpAt, "a date the move leaves empty is cleared")
		assert.Equal(t, task.RecordVersion+1, updated.RecordVersion)
		assert.Equal(t, task.Status, updated.Status)
	})

	t.Run("stale record_version returns a conflict, not not-found", func(t *testing.T) {
		_, err := taskRepo.UpdateScheduleDates(ctx, tenantA, task.ID, &due, &due, task.RecordVersion)
		assert.ErrorIs(t, err, domain.ErrRecordVersionConflict)
	})

	t.Run("another tenant's task is not found", func(t *testing.T) {
		_, err := taskRepo.UpdateScheduleDates(ctx, uuid.New(), task.ID, &due, nil, task.RecordVersion+1)
		assert.ErrorIs(t, err, domain.ErrNotFound)
	})
}

func TestTaskRepo_ListByTenant_TenderInstancesScopeAdmitsATendersTasksOnly(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instances, tasks := postgres.NewInstanceRepo(appPool), postgres.NewTaskRepo(appPool)
	ctx := context.Background()
	tenant := uuid.New()

	tender, other := newInstance(tenant, time.Now().UTC()), newInstance(tenant, time.Now().UTC())
	tender.SubjectType = domain.SubjectTypeTender
	require.NoError(t, instances.Create(ctx, tender))
	require.NoError(t, instances.Create(ctx, other))
	tenderTask, otherTask := newTask(tenant, tender.ID), newTask(tenant, other.ID)
	require.NoError(t, tasks.Create(ctx, tenderTask))
	require.NoError(t, tasks.Create(ctx, otherTask))

	items, _, err := tasks.ListByTenant(ctx, tenant, port.TaskListFilter{
		Scope: &port.ScopeFilter{CallerUserID: uuid.New(), TenderInstances: true},
	}, port.PageRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, tenderTask.ID, items[0].ID)
}
