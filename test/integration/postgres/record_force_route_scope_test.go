//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/eventbus"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/temporal"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/fixtures"
)

// The route record supersedes the tasks it names and nothing else: a task of a branch the route did not end stays
// open with its assignment, so its holder can still complete it (a superseded task cannot be completed).
func TestRecordForceRoute_SupersedesOnlyTheNamedTasks(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instances := postgres.NewInstanceRepo(appPool)
	tasks := postgres.NewTaskRepo(appPool)
	assignments := postgres.NewTaskAssignmentRepo(appPool)
	validator, err := eventbus.NewSchemaValidator()
	require.NoError(t, err)
	deps := &temporal.Deps{
		Instances: instances, Tasks: tasks, Assignments: assignments, Outbox: postgres.NewOutboxRepo(appPool),
		Transactor: postgres.NewTransactor(appPool), Validator: validator,
	}
	ctx := context.Background()

	tenantID := uuid.New()
	inst := newInstance(tenantID, time.Now().UTC())
	require.NoError(t, instances.Create(ctx, inst))
	open := func(node string) (*domain.Task, uuid.UUID) {
		task := newTask(tenantID, inst.ID)
		task.NodeKey = node
		require.NoError(t, tasks.Create(ctx, task))
		holder := uuid.New()
		require.NoError(t, assignments.Create(ctx, newTaskAssignment(tenantID, task.ID, holder)))
		return task, holder
	}
	named, _ := open("billing/Charge")
	kept, _ := open("warehouse/Pack")

	require.NoError(t, deps.RecordForceRoute(ctx, port.RecordForceRouteInput{
		InstanceID: inst.ID.String(), TenantID: tenantID.String(), OldNodeKeys: []domain.NodeKey{"billing/Charge"},
		TargetNodeID: "intake/Intake", Direction: domain.ForceRouteDirectionBack, AdminUserID: uuid.NewString(), RecordVersion: 1,
	}))

	got, err := tasks.GetByID(ctx, tenantID, named.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.TaskStatusSuperseded, got.Status)
	got, err = tasks.GetByID(ctx, tenantID, kept.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.TaskStatusReady, got.Status, "a task the route did not name stays open")
	active, err := assignments.ListActiveByTask(ctx, tenantID, kept.ID)
	require.NoError(t, err)
	assert.Len(t, active, 1)
}
