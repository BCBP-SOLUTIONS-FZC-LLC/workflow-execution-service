package handler_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

const internalInstancesPath = "/api/v1/internal/instances"

func internalInstancePath(suffix string) string {
	return internalInstancesPath + "/" + testInstID.String() + suffix
}

func TestInternalGetInstance_ReadsInTheQueryTenantWithoutScope(t *testing.T) {
	var gotTenant, gotID uuid.UUID
	var gotScope port.ReadScope
	fake := &fakeInstanceService{
		get: func(_ context.Context, tenantID, instanceID uuid.UUID, scope port.ReadScope) (*port.Instance, []*port.Task, error) {
			gotTenant, gotID, gotScope = tenantID, instanceID, scope
			return &port.Instance{ID: instanceID, TenantID: tenantID, Status: port.InstanceStatusRunning, RecordVersion: 3}, nil, nil
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))

	w := do(router, internalReq(http.MethodGet, internalInstancePath("?tenant_id="+testTenantID.String()), nil))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, testTenantID, gotTenant)
	assert.Equal(t, testInstID, gotID)
	assert.True(t, gotScope.IsAdmin, "the system caller reads without department scope")
	var body struct {
		ID            uuid.UUID `json:"id"`
		RecordVersion int64     `json:"record_version"`
		Tasks         []any     `json:"tasks"`
	}
	decodeJSON(t, w.Body, &body)
	assert.Equal(t, testInstID, body.ID)
	assert.Equal(t, int64(3), body.RecordVersion)
	assert.NotNil(t, body.Tasks)
}

func TestInternalGetInstance_AnInstanceOfAnotherTenantIsNotFound(t *testing.T) {
	fake := &fakeInstanceService{
		get: func(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Instance, []*port.Task, error) {
			return nil, nil, port.ErrInstanceNotFound
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))

	w := do(router, internalReq(http.MethodGet, internalInstancePath("?tenant_id="+uuid.NewString()), nil))

	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestInternalListInstances_FindsTheInstanceBySubjectAndBusinessKey(t *testing.T) {
	var gotTenant uuid.UUID
	var gotScope port.ReadScope
	var gotFilter port.InstanceFilter
	fake := &fakeInstanceService{
		list: func(_ context.Context, tenantID uuid.UUID, scope port.ReadScope, filter port.InstanceFilter, _ port.Page) (port.PageResult[*port.Instance], error) {
			gotTenant, gotScope, gotFilter = tenantID, scope, filter
			return port.PageResult[*port.Instance]{Items: []*port.Instance{{ID: testInstID, TenantID: tenantID, Status: port.InstanceStatusRunning}}}, nil
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))

	w := do(router, internalReq(http.MethodGet, internalInstancesPath+"?tenant_id="+testTenantID.String()+"&subject_id=TND-1&business_key=STG-1", nil))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, testTenantID, gotTenant)
	assert.True(t, gotScope.IsAdmin)
	require.NotNil(t, gotFilter.SubjectID)
	assert.Equal(t, "TND-1", *gotFilter.SubjectID)
	require.NotNil(t, gotFilter.BusinessKey)
	assert.Equal(t, "STG-1", *gotFilter.BusinessKey)
	var body struct {
		Items []struct {
			ID uuid.UUID `json:"id"`
		} `json:"items"`
	}
	decodeJSON(t, w.Body, &body)
	require.Len(t, body.Items, 1)
	assert.Equal(t, testInstID, body.Items[0].ID)
}

func TestInternalInstanceReads_RefuseAMissingOrMalformedTenant(t *testing.T) {
	fake := &fakeInstanceService{
		get: func(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Instance, []*port.Task, error) {
			t.Fatal("must not read without a tenant")
			return nil, nil, nil
		},
		list: func(context.Context, uuid.UUID, port.ReadScope, port.InstanceFilter, port.Page) (port.PageResult[*port.Instance], error) {
			t.Fatal("must not list without a tenant")
			return port.PageResult[*port.Instance]{}, nil
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))
	for _, path := range []string{
		internalInstancePath(""), internalInstancePath("?tenant_id=not-a-uuid"),
		internalInstancesPath + "?subject_id=TND-1", internalInstancesPath + "?tenant_id=00000000-0000-0000-0000-000000000000",
	} {
		w := do(router, internalReq(http.MethodGet, path, nil))
		assert.Equal(t, http.StatusBadRequest, w.Code, path)
	}
}

type internalLifecycleCall struct {
	tenantID, instanceID uuid.UUID
	reason               string
	recordVersion        int64
}

func TestInternalInstanceLifecycle_SendsTheBodyTenantAndAnswers202(t *testing.T) {
	var got []internalLifecycleCall
	fake := &fakeInstanceService{
		pauseByService: func(_ context.Context, tenantID, instanceID uuid.UUID, reason string, v int64) error {
			got = append(got, internalLifecycleCall{tenantID, instanceID, reason, v})
			return nil
		},
		resumeByService: func(_ context.Context, tenantID, instanceID uuid.UUID, v int64) error {
			got = append(got, internalLifecycleCall{tenantID, instanceID, "", v})
			return nil
		},
		cancelByService: func(_ context.Context, tenantID, instanceID uuid.UUID, reason string, v int64) error {
			got = append(got, internalLifecycleCall{tenantID, instanceID, reason, v})
			return nil
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))
	cases := []struct {
		action string
		body   map[string]any
		want   internalLifecycleCall
	}{
		{"pause", map[string]any{"tenant_id": testTenantID, "reason": "tender on hold", "record_version": 4}, internalLifecycleCall{testTenantID, testInstID, "tender on hold", 4}},
		{"resume", map[string]any{"tenant_id": testTenantID, "record_version": 5}, internalLifecycleCall{testTenantID, testInstID, "", 5}},
		{"cancel", map[string]any{"tenant_id": testTenantID, "reason": "tender withdrawn", "record_version": 6}, internalLifecycleCall{testTenantID, testInstID, "tender withdrawn", 6}},
	}
	for _, tc := range cases {
		t.Run(tc.action, func(t *testing.T) {
			got = nil

			w := do(router, internalReq(http.MethodPost, internalInstancePath("/"+tc.action), tc.body))

			require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
			assert.Equal(t, []internalLifecycleCall{tc.want}, got)
		})
	}
}

func TestInternalInstanceLifecycle_RefusesABodyWithoutTenantOrVersion(t *testing.T) {
	fake := &fakeInstanceService{
		pauseByService: func(context.Context, uuid.UUID, uuid.UUID, string, int64) error {
			t.Fatal("must not pause on a refused body")
			return nil
		},
		resumeByService: func(context.Context, uuid.UUID, uuid.UUID, int64) error {
			t.Fatal("must not resume on a refused body")
			return nil
		},
		cancelByService: func(context.Context, uuid.UUID, uuid.UUID, string, int64) error {
			t.Fatal("must not cancel on a refused body")
			return nil
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))
	cases := []struct {
		action string
		body   map[string]any
	}{
		{"pause", map[string]any{"record_version": 4}},
		{"pause", map[string]any{"tenant_id": testTenantID}},
		{"resume", map[string]any{"tenant_id": "not-a-uuid", "record_version": 4}},
		{"resume", map[string]any{"tenant_id": uuid.Nil, "record_version": 4}},
		{"cancel", map[string]any{"tenant_id": testTenantID, "record_version": 4}},
		{"cancel", map[string]any{"tenant_id": testTenantID, "reason": "  ", "record_version": 4}},
	}
	for _, tc := range cases {
		w := do(router, internalReq(http.MethodPost, internalInstancePath("/"+tc.action), tc.body))
		assert.Equal(t, http.StatusBadRequest, w.Code, "%s %v", tc.action, tc.body)
	}
}

func TestInternalInstanceLifecycle_AnswersTheServiceErrorCodes(t *testing.T) {
	cases := []struct {
		err      error
		status   int
		wantCode string
	}{
		{port.ErrInstanceAlreadyTerminal, http.StatusConflict, "INSTANCE_ALREADY_TERMINAL"},
		{port.ErrInvalidInstanceState, http.StatusConflict, "INVALID_INSTANCE_STATE"},
		{port.ErrRecordVersionConflict, http.StatusConflict, "RECORD_VERSION_CONFLICT"},
		{port.ErrInstanceNotFound, http.StatusNotFound, "INSTANCE_NOT_FOUND"},
		{port.ErrTenantNotActive, http.StatusConflict, "TENANT_NOT_ACTIVE"},
	}
	for _, tc := range cases {
		t.Run(tc.wantCode, func(t *testing.T) {
			fake := &fakeInstanceService{
				cancelByService: func(context.Context, uuid.UUID, uuid.UUID, string, int64) error { return tc.err },
			}
			router := newInternalRouter(newInstanceHandler(fake))

			w := do(router, internalReq(http.MethodPost, internalInstancePath("/cancel"),
				map[string]any{"tenant_id": testTenantID, "reason": "tender withdrawn", "record_version": 4}))

			require.Equal(t, tc.status, w.Code, w.Body.String())
			var body problemBody
			decodeJSON(t, w.Body, &body)
			assert.Equal(t, tc.wantCode, body.Code)
		})
	}
}

func TestInternalMoveBaseDate_SendsTheBodyTenantAndDateAndAnswers202(t *testing.T) {
	var gotTenant, gotID uuid.UUID
	var gotDate time.Time
	var gotVersion int64
	fake := &fakeInstanceService{
		moveBaseDate: func(_ context.Context, tenantID, instanceID uuid.UUID, baseDate time.Time, v int64) error {
			gotTenant, gotID, gotDate, gotVersion = tenantID, instanceID, baseDate, v
			return nil
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))

	w := do(router, internalReq(http.MethodPost, internalInstancePath("/base-date"),
		map[string]any{"tenant_id": testTenantID, "base_date": "2027-01-15T11:00:00+02:00", "record_version": 4}))

	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	assert.Equal(t, testTenantID, gotTenant)
	assert.Equal(t, testInstID, gotID)
	assert.True(t, gotDate.Equal(time.Date(2027, 1, 15, 9, 0, 0, 0, time.UTC)), "base date %s", gotDate)
	assert.Equal(t, int64(4), gotVersion)
}

func TestInternalMoveBaseDate_RefusesABodyWithoutTenantDateOrVersion(t *testing.T) {
	fake := &fakeInstanceService{
		moveBaseDate: func(context.Context, uuid.UUID, uuid.UUID, time.Time, int64) error {
			t.Fatal("must not move the base date on a refused body")
			return nil
		},
	}
	router := newInternalRouter(newInstanceHandler(fake))
	for _, body := range []map[string]any{
		{"base_date": "2027-01-15T09:00:00Z", "record_version": 4},
		{"tenant_id": testTenantID, "record_version": 4},
		{"tenant_id": testTenantID, "base_date": "2027-01-15T09:00:00Z"},
		{"tenant_id": testTenantID, "base_date": "2027-01-15", "record_version": 4},
		{"tenant_id": testTenantID, "base_date": "0001-01-01T00:00:00Z", "record_version": 4},
	} {
		w := do(router, internalReq(http.MethodPost, internalInstancePath("/base-date"), body))
		assert.Equal(t, http.StatusBadRequest, w.Code, "%v", body)
	}
}

func TestInternalMoveBaseDate_AnswersTheServiceErrorCodes(t *testing.T) {
	cases := []struct {
		err      error
		status   int
		wantCode string
	}{
		{port.ErrInstanceAlreadyTerminal, http.StatusConflict, "INSTANCE_ALREADY_TERMINAL"},
		{port.ErrInvalidInstanceState, http.StatusConflict, "INVALID_INSTANCE_STATE"},
		{port.ErrRecordVersionConflict, http.StatusConflict, "RECORD_VERSION_CONFLICT"},
		{port.ErrInstanceNotFound, http.StatusNotFound, "INSTANCE_NOT_FOUND"},
	}
	for _, tc := range cases {
		t.Run(tc.wantCode, func(t *testing.T) {
			fake := &fakeInstanceService{
				moveBaseDate: func(context.Context, uuid.UUID, uuid.UUID, time.Time, int64) error { return tc.err },
			}
			router := newInternalRouter(newInstanceHandler(fake))

			w := do(router, internalReq(http.MethodPost, internalInstancePath("/base-date"),
				map[string]any{"tenant_id": testTenantID, "base_date": "2027-01-15T09:00:00Z", "record_version": 4}))

			require.Equal(t, tc.status, w.Code, w.Body.String())
			var body problemBody
			decodeJSON(t, w.Body, &body)
			assert.Equal(t, tc.wantCode, body.Code)
		})
	}
}
