package handler_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/inbound/http/handler"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

const internalTasksPath = "/api/v1/internal/tasks"

// fakeInstanceSubjects names every asked instance "tender-<id>" and "stage-<id>", unless err is set.
type fakeInstanceSubjects struct {
	err    error
	reads  *[][]uuid.UUID
	tenant *uuid.UUID
}

func (f fakeInstanceSubjects) OfInstances(_ context.Context, tenantID uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]port.InstanceSubject, error) {
	if f.reads != nil {
		*f.reads = append(*f.reads, ids)
	}
	if f.tenant != nil {
		*f.tenant = tenantID
	}
	if f.err != nil {
		return nil, f.err
	}
	named := make(map[uuid.UUID]port.InstanceSubject, len(ids))
	for _, id := range ids {
		named[id] = port.InstanceSubject{SubjectID: "tender-" + id.String(), BusinessKey: "stage-" + id.String()}
	}
	return named, nil
}

func newInternalListHandler(tasks *fakeTaskService, subjects port.InstanceSubjectReader) *handler.Handler {
	return handler.New(handler.Services{Tasks: tasks, Eligibility: &fakeEligibilityChecker{}, InstanceSubjects: subjects})
}

func TestInternalListTasks_ItemsNameTheirInstancesSubjectAndBusinessKeyFromOneReadPerPage(t *testing.T) {
	second := newFullyPopulatedTask()
	second.ID, second.WorkflowInstanceID = uuid.New(), uuid.New()
	third := newFullyPopulatedTask()
	third.ID = uuid.New()
	fake := &fakeTaskService{
		list: func(context.Context, uuid.UUID, port.ReadScope, port.TaskFilter, port.Page) (port.PageResult[*port.Task], error) {
			return port.PageResult[*port.Task]{Items: []*port.Task{newFullyPopulatedTask(), second, third}}, nil
		},
	}
	var reads [][]uuid.UUID
	var gotTenant uuid.UUID
	router := newInternalRouter(newInternalListHandler(fake, fakeInstanceSubjects{reads: &reads, tenant: &gotTenant}))

	w := do(router, internalReq(http.MethodGet, internalTasksPath+"?tenant_id="+testTenantID.String(), nil))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var body struct {
		Items []struct {
			ID          uuid.UUID `json:"id"`
			SubjectID   *string   `json:"subject_id"`
			BusinessKey *string   `json:"business_key"`
		} `json:"items"`
	}
	decodeJSON(t, w.Body, &body)
	require.Len(t, body.Items, 3)
	for i, instanceID := range []uuid.UUID{testInstID, second.WorkflowInstanceID, testInstID} {
		require.NotNil(t, body.Items[i].SubjectID, "item %d", i)
		require.NotNil(t, body.Items[i].BusinessKey, "item %d", i)
		assert.Equal(t, "tender-"+instanceID.String(), *body.Items[i].SubjectID)
		assert.Equal(t, "stage-"+instanceID.String(), *body.Items[i].BusinessKey)
	}
	require.Len(t, reads, 1, "one read for the whole page")
	assert.ElementsMatch(t, []uuid.UUID{testInstID, second.WorkflowInstanceID, testInstID}, reads[0])
	assert.Equal(t, testTenantID, gotTenant)
}

func TestInternalListTasks_AnInstanceThatCannotBeNamedFailsTheListInsteadOfShowingEmptyFields(t *testing.T) {
	fake := &fakeTaskService{
		list: func(context.Context, uuid.UUID, port.ReadScope, port.TaskFilter, port.Page) (port.PageResult[*port.Task], error) {
			return port.PageResult[*port.Task]{Items: []*port.Task{newFullyPopulatedTask()}}, nil
		},
	}
	router := newInternalRouter(newInternalListHandler(fake, fakeInstanceSubjects{err: errors.New("instance has no row")}))

	w := do(router, internalReq(http.MethodGet, internalTasksPath+"?tenant_id="+testTenantID.String(), nil))

	assert.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
	assert.NotContains(t, w.Body.String(), "items")
}

func TestListTasks_ThePublicListDoesNotCarrySubjectOrBusinessKey(t *testing.T) {
	fake := &fakeTaskService{
		list: func(context.Context, uuid.UUID, port.ReadScope, port.TaskFilter, port.Page) (port.PageResult[*port.Task], error) {
			return port.PageResult[*port.Task]{Items: []*port.Task{newFullyPopulatedTask()}}, nil
		},
	}
	h := newInternalListHandler(fake, fakeInstanceSubjects{err: errors.New("the public list must not read instances")})
	router := newRouter(h)
	r := req(http.MethodGet, "/api/v1/tasks", nil)
	r.Header.Set("x-tenant-roles", "tenant_admin")

	w := do(router, r)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.NotContains(t, w.Body.String(), "subject_id")
	assert.NotContains(t, w.Body.String(), "business_key")
}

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
	router := newInternalRouter(newInternalListHandler(fake, fakeInstanceSubjects{}))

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
	router := newInternalRouter(newInternalListHandler(fake, fakeInstanceSubjects{}))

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

func internalTaskPath(suffix string) string {
	return internalTasksPath + "/" + testTaskID.String() + suffix
}

func TestInternalGetTask_ReadsInTheQueryTenantWithoutScopeAndShowsEveryAssignment(t *testing.T) {
	var gotTenant, gotID uuid.UUID
	var gotScope port.ReadScope
	closed := newFullyPopulatedAssignment()
	closed.IsActive = false
	open := newFullyPopulatedAssignment()
	open.CompletedAt, open.ResultJSON = nil, nil
	fake := &fakeTaskService{
		get: func(_ context.Context, tenantID, taskID uuid.UUID, scope port.ReadScope) (*port.Task, []*port.TaskAssignment, error) {
			gotTenant, gotID, gotScope = tenantID, taskID, scope
			task := newFullyPopulatedTask()
			task.ExtrasJSON = json.RawMessage(`{"k":"v"}`)
			return task, []*port.TaskAssignment{open, closed}, nil
		},
	}
	router := newInternalRouter(newHandler(fake, &fakeEligibilityChecker{}))

	w := do(router, internalReq(http.MethodGet, internalTaskPath("?tenant_id="+testTenantID.String()), nil))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, testTenantID, gotTenant)
	assert.Equal(t, testTaskID, gotID)
	assert.Equal(t, port.ReadScope{IsAdmin: true}, gotScope, "the system caller reads without department scope")
	var body struct {
		ID          uuid.UUID       `json:"id"`
		Status      string          `json:"status"`
		PayloadJSON json.RawMessage `json:"payload_json"`
		Assignments []struct {
			UserID      uuid.UUID       `json:"user_id"`
			IsActive    bool            `json:"is_active"`
			CompletedAt *string         `json:"completed_at"`
			ResultJSON  json.RawMessage `json:"result_json"`
		} `json:"assignments"`
	}
	decodeJSON(t, w.Body, &body)
	assert.Equal(t, testTaskID, body.ID)
	assert.Equal(t, "READY", body.Status)
	assert.JSONEq(t, `{"k":"v"}`, string(body.PayloadJSON))
	require.Len(t, body.Assignments, 2)
	assert.True(t, body.Assignments[0].IsActive)
	assert.Nil(t, body.Assignments[0].CompletedAt)
	assert.False(t, body.Assignments[1].IsActive)
	require.NotNil(t, body.Assignments[1].CompletedAt)
	assert.JSONEq(t, `{"decision":"approve"}`, string(body.Assignments[1].ResultJSON))
	assert.Equal(t, testUserID, body.Assignments[1].UserID)
}

func TestInternalGetTask_ATaskOfAnotherTenantIsNotFound(t *testing.T) {
	fake := &fakeTaskService{
		get: func(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Task, []*port.TaskAssignment, error) {
			return nil, nil, port.ErrTaskNotFound
		},
	}
	router := newInternalRouter(newHandler(fake, &fakeEligibilityChecker{}))

	w := do(router, internalReq(http.MethodGet, internalTaskPath("?tenant_id="+uuid.NewString()), nil))

	require.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "TASK_NOT_FOUND")
}

func TestInternalGetTask_RefusesABadTenantOrId(t *testing.T) {
	fake := &fakeTaskService{
		get: func(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Task, []*port.TaskAssignment, error) {
			t.Fatal("must not read on a refused request")
			return nil, nil, nil
		},
	}
	router := newInternalRouter(newHandler(fake, &fakeEligibilityChecker{}))
	for _, path := range []string{
		internalTaskPath(""),
		internalTaskPath("?tenant_id=not-a-uuid"),
		internalTaskPath("?tenant_id=00000000-0000-0000-0000-000000000000"),
		internalTasksPath + "/not-a-uuid?tenant_id=" + testTenantID.String(),
	} {
		w := do(router, internalReq(http.MethodGet, path, nil))
		assert.Equal(t, http.StatusBadRequest, w.Code, path)
	}
}

func TestInternalCompleteTask(t *testing.T) {
	decider := uuid.New()
	body := func(change map[string]any) map[string]any {
		out := map[string]any{
			"tenant_id": testTenantID, "completed_by_user_id": decider,
			"result_json": map[string]any{"decision": "approve"}, "record_version": 3,
		}
		for k, v := range change {
			if v == nil {
				delete(out, k)
				continue
			}
			out[k] = v
		}
		return out
	}
	tender := fakeSubjectTypes{task: port.SubjectTypeTender}
	cases := []struct {
		name     string
		subjects fakeSubjectTypes
		body     map[string]any
		err      error
		want     int
		wantSent bool
	}{
		{name: "a Tender's task", subjects: tender, body: body(nil), want: http.StatusAccepted, wantSent: true},
		{name: "without a result", subjects: tender, body: body(map[string]any{"result_json": nil}), want: http.StatusAccepted, wantSent: true},
		{name: "another instance's task", body: body(nil), want: http.StatusForbidden},
		{name: "an unknown task", subjects: fakeSubjectTypes{err: port.ErrTaskNotFound}, body: body(nil), want: http.StatusNotFound},
		{name: "another tenant's task", subjects: tender, body: body(map[string]any{"tenant_id": uuid.New()}), want: http.StatusNotFound},
		{name: "a stale version", subjects: tender, body: body(nil), err: port.ErrRecordVersionConflict, want: http.StatusConflict, wantSent: true},
		{name: "no decider", subjects: tender, body: body(map[string]any{"completed_by_user_id": nil}), want: http.StatusBadRequest},
		{name: "no tenant", subjects: tender, body: body(map[string]any{"tenant_id": nil}), want: http.StatusBadRequest},
		{name: "no version", subjects: tender, body: body(map[string]any{"record_version": nil}), want: http.StatusBadRequest},
		{name: "a result that is no object", subjects: tender, body: body(map[string]any{"result_json": "yes"}), want: http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sent := false
			tasks := &fakeTaskService{completeByService: func(_ context.Context, tenantID, taskID, completedBy uuid.UUID, _ json.RawMessage, version int64) (*port.Task, error) {
				sent = true
				assert.Equal(t, testTenantID, tenantID)
				assert.Equal(t, testTaskID, taskID)
				assert.Equal(t, decider, completedBy)
				assert.Equal(t, int64(3), version)
				return &port.Task{ID: taskID}, tc.err
			}}
			router := newInternalRouter(handler.New(handler.Services{Tasks: tasks, SubjectTypes: tc.subjects}))

			w := do(router, internalReq(http.MethodPost, "/api/v1/internal/tasks/"+testTaskID.String()+"/complete", tc.body))

			assert.Equal(t, tc.want, w.Code, w.Body.String())
			assert.Equal(t, tc.wantSent, sent)
		})
	}
}
