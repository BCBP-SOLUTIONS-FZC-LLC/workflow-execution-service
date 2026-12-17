//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/postgres"
	temporaladapter "github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/temporal"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/fixtures"
)

// The workflow writes every live node of the instance, and the instance read shows them all: a task of one
// branch and a receive wait of another, then the receive wait alone once the task ends.
func TestInstanceService_GetShowsEveryLiveNodeTheWorkflowWrote(t *testing.T) {
	superPool, superDSN := fixtures.NewTestPoolAndDSN(t)
	appPool := newAppRolePool(t, superPool, superDSN)
	instances := postgres.NewInstanceRepo(appPool)
	svc := &service.InstanceService{Instances: instances, Tasks: postgres.NewTaskRepo(appPool), Assignments: postgres.NewTaskAssignmentRepo(appPool)}
	workflowSide := &temporaladapter.Deps{Instances: instances, Transactor: postgres.NewTransactor(appPool)}
	ctx := context.Background()

	tenantID, id := uuid.New(), uuid.New()
	started := time.Now().UTC()
	require.NoError(t, instances.Create(ctx, &domain.Instance{
		ID: id, TenantID: tenantID, WorkflowID: uuid.New(), WorkflowVersionID: uuid.New(),
		SubjectID: "subj-" + id.String(), BusinessKey: "bk-" + id.String(), TemporalWorkflowID: "wf-" + id.String(),
		Status: domain.InstanceStatusRunning, CurrentNodeKeys: []string{}, TaskQueue: "wf-queue-default",
		StartedByUserID: uuid.New(), StartedAt: &started,
	}))
	write := func(keys ...domain.NodeKey) {
		require.NoError(t, workflowSide.UpdateInstanceNodes(ctx, port.UpdateInstanceNodesInput{
			InstanceID: id.String(), TenantID: tenantID.String(), NodeKeys: keys,
		}))
	}

	write("billing/Receive_Bid", "warehouse/Pack")
	got, _, err := svc.Get(ctx, tenantID, id, port.ReadScope{IsAdmin: true})
	require.NoError(t, err)
	assert.Equal(t, []string{"billing/Receive_Bid", "warehouse/Pack"}, got.CurrentNodeKeys)

	write("billing/Receive_Bid")
	got, _, err = svc.Get(ctx, tenantID, id, port.ReadScope{IsAdmin: true})
	require.NoError(t, err)
	assert.Equal(t, []string{"billing/Receive_Bid"}, got.CurrentNodeKeys)
}
