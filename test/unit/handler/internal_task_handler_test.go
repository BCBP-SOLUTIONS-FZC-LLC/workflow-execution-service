package handler_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

const internalTasksPath = "/api/v1/internal/tasks"

func TestInternalListTasks_ListsInTheQueryTenantWithoutScope(t *testing.T) {
	assignee := uuid.New()
	var gotTenant uuid.UUID
	var gotScope port.ReadScope
	var gotFilter port.TaskFilter
	var gotPage port.Page
	fake := &fakeTaskService{
		list: func(_ context.Context, tenantID uuid.UUID, scope port.ReadScope, filter port.TaskFilter, page port.Page) (port.PageResult[*port.Task], error) {
			gotTenant, gotScope, gotFilter, gotPage = tenantID, scope, filter, page
			return port.PageResult[*port.Task]{Items: []*port.Task{newFullyPopulatedTask()}, NextCursor: "next"}, nil
		},
	}
	router := newInternalRouter(newHandler(fake, &fakeEligibilityChecker{}))

	path := internalTasksPath + "?tenant_id=" + testTenantID.String() + "&assignee_user_id=" + assignee.String() +
		"&status=IN_PROGRESS&include_vacated=true&limit=7"
	w := do(router, internalReq(http.MethodGet, path, nil))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, testTenantID, gotTenant)
	assert.Equal(t, port.ReadScope{IsAdmin: true}, gotScope, "the system caller reads without department scope")
	require.NotNil(t, gotFilter.AssigneeUserID)
	assert.Equal(t, assignee, *gotFilter.AssigneeUserID)
	require.NotNil(t, gotFilter.Status)
	assert.Equal(t, port.TaskStatusInProgress, *gotFilter.Status)
	assert.True(t, gotFilter.IncludeVacated)
	assert.Equal(t, 7, gotPage.Limit)
	var body struct {
		Items []struct {
			ID                 uuid.UUID `json:"id"`
			WorkflowInstanceID uuid.UUID `json:"workflow_instance_id"`
			TenantID           uuid.UUID `json:"tenant_id"`
			Status             string    `json:"status"`
		} `json:"items"`
		NextCursor string `json:"next_cursor"`
	}
	decodeJSON(t, w.Body, &body)
	require.Len(t, body.Items, 1)
	assert.Equal(t, testTaskID, body.Items[0].ID)
	assert.Equal(t, testInstID, body.Items[0].WorkflowInstanceID)
	assert.Equal(t, testTenantID, body.Items[0].TenantID)
	assert.Equal(t, "READY", body.Items[0].Status)
	assert.Equal(t, "next", body.NextCursor)
}

func TestInternalListTasks_WithoutTheFlagKeepsActiveAssignmentsOnly(t *testing.T) {
	var gotFilter port.TaskFilter
	fake := &fakeTaskService{
		list: func(_ context.Context, _ uuid.UUID, _ port.ReadScope, filter port.TaskFilter, _ port.Page) (port.PageResult[*port.Task], error) {
			gotFilter = filter
			return port.PageResult[*port.Task]{}, nil
		},
	}
	router := newInternalRouter(newHandler(fake, &fakeEligibilityChecker{}))

	w := do(router, internalReq(http.MethodGet, internalTasksPath+"?tenant_id="+testTenantID.String()+"&assignee_user_id="+uuid.NewString(), nil))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.False(t, gotFilter.IncludeVacated)
}

func TestInternalListTasks_RefusesABadQuery(t *testing.T) {
	fake := &fakeTaskService{
		list: func(context.Context, uuid.UUID, port.ReadScope, port.TaskFilter, port.Page) (port.PageResult[*port.Task], error) {
			t.Fatal("must not list on a refused query")
			return port.PageResult[*port.Task]{}, nil
		},
	}
	router := newInternalRouter(newHandler(fake, &fakeEligibilityChecker{}))
	tenant := "tenant_id=" + testTenantID.String()
	for _, path := range []string{
		internalTasksPath,
		internalTasksPath + "?tenant_id=not-a-uuid",
		internalTasksPath + "?tenant_id=00000000-0000-0000-0000-000000000000",
		internalTasksPath + "?" + tenant + "&include_vacated=true",
		internalTasksPath + "?" + tenant + "&assignee_user_id=" + uuid.NewString() + "&include_vacated=yes",
		internalTasksPath + "?" + tenant + "&status=DONE",
		internalTasksPath + "?" + tenant + "&limit=0",
	} {
		w := do(router, internalReq(http.MethodGet, path, nil))
		assert.Equal(t, http.StatusBadRequest, w.Code, path)
	}
}

func TestInternalListTasks_TheIncludeVacatedRefusalNamesTheParameter(t *testing.T) {
	router := newInternalRouter(newHandler(&fakeTaskService{}, &fakeEligibilityChecker{}))

	w := do(router, internalReq(http.MethodGet, internalTasksPath+"?tenant_id="+testTenantID.String()+"&include_vacated=true", nil))

	require.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "include_vacated")
}
