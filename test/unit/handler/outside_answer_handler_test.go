package handler_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/inbound/http/handler"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

func completePath(node string) string {
	return instancePath(testInstID) + "/nodes/" + node + "/complete"
}

func firePath(node, boundary string) string {
	return instancePath(testInstID) + "/nodes/" + node + "/boundaries/" + boundary + "/fire"
}

type answered struct {
	key       string
	scope     port.ReadScope
	variables map[string]any
	calls     int
}

func recordingInstances(t *testing.T, a *answered, err error) *fakeInstanceService {
	return &fakeInstanceService{answerOutsideWait: func(_ context.Context, tenantID, instanceID uuid.UUID, scope port.ReadScope, key string, variables map[string]any) error {
		a.scope = scope
		a.calls++
		a.key, a.variables = key, variables
		assert.Equal(t, testTenantID, tenantID)
		assert.Equal(t, testInstID, instanceID)
		return err
	}}
}

// TestCompleteOutsideWait pins that a receive task is addressed by its node
// key, percent-encoded in the path, and its answer's variables are passed on.
func TestCompleteOutsideWait(t *testing.T) {
	var got answered
	router := newRouter(newInstanceHandler(recordingInstances(t, &got, nil)))

	w := do(router, asAdmin(req(http.MethodPost, completePath("finance%2FReceive_Bid"), map[string]any{"variables": map[string]any{"bid": "42"}})))

	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Equal(t, "finance/Receive_Bid", got.key)
	assert.Equal(t, map[string]any{"bid": "42"}, got.variables)
}

func TestCompleteOutsideWait_NeedsNoBody(t *testing.T) {
	var got answered
	router := newRouter(newInstanceHandler(recordingInstances(t, &got, nil)))

	w := do(router, asAdmin(req(http.MethodPost, completePath("finance%2FReceive_Bid"), nil)))

	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Empty(t, got.variables)
}

// TestFireOutsideBoundary pins that a boundary is addressed by its host and
// its own id, as dsl.BoundaryWaitKey joins them.
func TestFireOutsideBoundary(t *testing.T) {
	var got answered
	router := newRouter(newInstanceHandler(recordingInstances(t, &got, nil)))

	w := do(router, asAdmin(req(http.MethodPost, firePath("finance%2FPrepare", "Boundary_Withdraw"), nil)))

	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Equal(t, "finance/Prepare#Boundary_Withdraw", got.key)
}

// A non-admin caller is passed on with their identity and no department
// membership: only an admin or an assignee of the instance's tasks may answer,
// which the service decides.
func TestOutsideAnswer_NonAdminIsPassedOnAsAnIndividual(t *testing.T) {
	var got answered
	router := newRouter(newInstanceHandler(recordingInstances(t, &got, nil)))

	w := do(router, req(http.MethodPost, completePath("finance%2FReceive_Bid"), nil))

	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.False(t, got.scope.IsAdmin)
	assert.Equal(t, testUserID, got.scope.CallerUserID)
	assert.Empty(t, got.scope.Departments)
}

func TestOutsideAnswer_NotAuthorized_Forbidden(t *testing.T) {
	var got answered
	router := newRouter(newInstanceHandler(recordingInstances(t, &got, port.ErrNotAuthorizedForRead)))

	w := do(router, req(http.MethodPost, completePath("finance%2FReceive_Bid"), nil))

	assert.Equal(t, http.StatusForbidden, w.Code)
}

func TestOutsideAnswer_Errors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code int
		body string
	}{
		{"not an outside wait", port.ErrWaitNotFound, http.StatusNotFound, "WAIT_NOT_FOUND"},
		{"not waiting", port.ErrNotWaiting, http.StatusConflict, "NOT_WAITING"},
		{"no such instance", port.ErrInstanceNotFound, http.StatusNotFound, "INSTANCE_NOT_FOUND"},
		{"instance state", port.ErrInvalidInstanceState, http.StatusConflict, "INVALID_INSTANCE_STATE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got answered
			router := newRouter(newInstanceHandler(recordingInstances(t, &got, tc.err)))

			w := do(router, asAdmin(req(http.MethodPost, completePath("finance%2FReceive_Bid"), nil)))

			require.Equal(t, tc.code, w.Code)
			var body problemBody
			decodeJSON(t, w.Body, &body)
			assert.Equal(t, tc.body, body.Code)
		})
	}
}

func TestOutsideAnswer_BadRequests(t *testing.T) {
	router := newRouter(newInstanceHandler(&fakeInstanceService{}))

	w := do(router, asAdmin(req(http.MethodPost, "/api/v1/instances/not-a-uuid/nodes/finance%2FReceive_Bid/complete", nil)))
	assert.Equal(t, http.StatusBadRequest, w.Code)

	w = do(router, asAdmin(req(http.MethodPost, completePath("finance%2FReceive_Bid"), map[string]any{"variables": "not an object"})))
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestInternalOutsideAnswer(t *testing.T) {
	tender := fakeSubjectTypes{instance: port.SubjectTypeTender}
	routes := map[string]string{
		"/nodes/finance%2FReceive_Bid/complete":        "finance/Receive_Bid",
		"/nodes/finance%2FReview/boundaries/Late/fire": dsl.BoundaryWaitKey("finance/Review", "Late"),
	}
	cases := []struct {
		name     string
		subjects fakeSubjectTypes
		body     map[string]any
		err      error
		want     int
		wantSent bool
	}{
		{name: "a Tender's instance", subjects: tender, body: map[string]any{"tenant_id": testTenantID, "variables": map[string]any{"bid": "42"}}, want: http.StatusAccepted, wantSent: true},
		{name: "another instance", body: map[string]any{"tenant_id": testTenantID}, want: http.StatusForbidden},
		{name: "an unknown instance", subjects: tender, body: map[string]any{"tenant_id": uuid.New()}, want: http.StatusNotFound},
		{name: "nothing waits there", subjects: tender, body: map[string]any{"tenant_id": testTenantID, "variables": map[string]any{"bid": "42"}}, err: port.ErrNotWaiting, want: http.StatusConflict, wantSent: true},
		{name: "no tenant", subjects: tender, body: map[string]any{}, want: http.StatusBadRequest},
	}
	for _, tc := range cases {
		for path, key := range routes {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				var got answered
				router := newInternalRouter(handler.New(handler.Services{
					Instances: recordingInstances(t, &got, tc.err), SubjectTypes: tc.subjects,
				}))

				w := do(router, internalReq(http.MethodPost, internalInstancePath(path), tc.body))

				assert.Equal(t, tc.want, w.Code, w.Body.String())
				if !tc.wantSent {
					assert.Zero(t, got.calls)
					return
				}
				assert.Equal(t, key, got.key)
				assert.True(t, got.scope.IsAdmin, "the engine checks no person")
				assert.Equal(t, map[string]any{"bid": "42"}, got.variables)
			})
		}
	}
}
