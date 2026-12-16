package handler_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/inbound/http/handler"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

type fakeSubjectTypes struct {
	instance, task port.SubjectType
	err            error
}

func (f fakeSubjectTypes) OfInstance(_ context.Context, tenantID, id uuid.UUID) (port.SubjectType, error) {
	if tenantID != testTenantID || id != testInstID {
		return "", port.ErrInstanceNotFound
	}
	return f.instance, f.err
}

func (f fakeSubjectTypes) OfTask(_ context.Context, tenantID, id uuid.UUID) (port.SubjectType, error) {
	if tenantID != testTenantID || id != testTaskID {
		return "", port.ErrTaskNotFound
	}
	return f.task, f.err
}

func tenderAdminRoutes() map[string]string {
	inst := instancePath(testInstID)
	return map[string]string{
		inst + "/pause":                    `{"record_version":2}`,
		inst + "/resume":                   `{"record_version":2}`,
		inst + "/cancel":                   `{"reason":"x","record_version":2}`,
		inst + "/force-forward":            `{"target_node_key":"a/b","record_version":2}`,
		inst + "/force-back":               `{"record_version":2}`,
		inst + "/nodes/sales%2Fr/override": `{"new_user_id":"` + testInstID.String() + `","record_version":2}`,
		"/api/v1/tasks/" + testTaskID.String() + "/reassign": `{"new_user_id":"` + testInstID.String() + `","record_version":2}`,
	}
}

func tenderAdminServe(subjects port.SubjectTypeReader, calls *int, path, body, roles string) (int, string) {
	act := func() error { *calls++; return nil }
	instances := &fakeInstanceService{
		pause:        func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error { return act() },
		resume:       func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, int64) error { return act() },
		cancel:       func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error { return act() },
		forceForward: func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error { return act() },
		forceBack:    func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error { return act() },
		terminate:    func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string) error { return act() },
	}
	tasks := &fakeTaskService{
		reassign: func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID, int64) (*port.Task, error) {
			return &port.Task{}, act()
		},
		overrideAssignee: func(context.Context, port.AssigneeOverrideInput) (*port.AssigneeOverride, error) {
			return &port.AssigneeOverride{}, act()
		},
	}
	router := newRouter(handler.New(handler.Services{Instances: instances, Tasks: tasks, SubjectTypes: subjects}))
	r := req(http.MethodPost, path, json.RawMessage(body))
	r.Header.Set("x-tenant-roles", roles)
	w := do(router, r)
	return w.Code, w.Body.String()
}

func TestTenderAdmin_ActsOnATendersInstanceOnly(t *testing.T) {
	tender, none := port.SubjectTypeTender, port.SubjectType("")
	cases := []struct {
		name     string
		roles    string
		subjects fakeSubjectTypes
		wantErr  int
	}{
		{name: "a Tender's instance", roles: "tender_admin", subjects: fakeSubjectTypes{instance: tender, task: tender}},
		{name: "another instance", roles: "tender_admin", subjects: fakeSubjectTypes{instance: none, task: none}, wantErr: http.StatusForbidden},
		{name: "another instance, also a tenant admin", roles: "tender_admin,tenant_admin", subjects: fakeSubjectTypes{err: errors.New("not read")}},
		{name: "no admin role", roles: "tenant_member", subjects: fakeSubjectTypes{instance: tender, task: tender}, wantErr: http.StatusForbidden},
		{name: "an unknown instance", roles: "tender_admin", subjects: fakeSubjectTypes{err: port.ErrInstanceNotFound}, wantErr: http.StatusForbidden},
		{name: "a failed read", roles: "tender_admin", subjects: fakeSubjectTypes{err: errors.New("db down")}, wantErr: http.StatusInternalServerError},
	}
	for _, tc := range cases {
		for path, body := range tenderAdminRoutes() {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				calls := 0
				code, answer := tenderAdminServe(tc.subjects, &calls, path, body, tc.roles)
				if tc.wantErr != 0 {
					assert.Equal(t, tc.wantErr, code, answer)
					assert.Zero(t, calls)
					return
				}
				assert.Less(t, code, http.StatusMultipleChoices, answer)
				assert.Equal(t, 1, calls)
			})
		}
	}
}

func TestTenderAdmin_CannotTerminateATendersInstance(t *testing.T) {
	calls := 0
	code, answer := tenderAdminServe(fakeSubjectTypes{instance: port.SubjectTypeTender}, &calls, instancePath(testInstID)+"/terminate", `{"reason":"x"}`, "tender_admin")
	assert.Equal(t, http.StatusForbidden, code, answer)
	assert.Zero(t, calls)
}
