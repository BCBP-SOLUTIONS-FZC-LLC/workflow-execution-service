package service_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/service"
)

func TestSubjectTypes(t *testing.T) {
	instances, tasks := newFakeInstanceRepo(), newFakeTaskRepo()
	reader := &service.SubjectTypes{Instances: instances, Tasks: tasks}
	tenantID, instanceID := uuid.New(), uuid.New()
	instances.byID[instanceID] = &domain.Instance{ID: instanceID, TenantID: tenantID, SubjectType: domain.SubjectTypeTender}
	task := newReadyTask(tenantID, instanceID)
	tasks.byID[task.ID] = task

	got, err := reader.OfInstance(context.Background(), tenantID, instanceID)
	require.NoError(t, err)
	assert.Equal(t, port.SubjectTypeTender, got)
	got, err = reader.OfTask(context.Background(), tenantID, task.ID)
	require.NoError(t, err)
	assert.Equal(t, port.SubjectTypeTender, got)

	_, err = reader.OfInstance(context.Background(), tenantID, uuid.New())
	require.ErrorIs(t, err, port.ErrInstanceNotFound)
	_, err = reader.OfTask(context.Background(), tenantID, uuid.New())
	require.ErrorIs(t, err, port.ErrTaskNotFound)
}
