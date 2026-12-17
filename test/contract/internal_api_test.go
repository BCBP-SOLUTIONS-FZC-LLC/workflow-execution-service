package contract_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"

	httpadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/inbound/http"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/inbound/http/handler"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/test/contract"
)

const internalSpec = "../../api/internal-openapi.yaml"

type upPinger struct{}

func (upPinger) Ping(context.Context) error { return nil }

type upDB struct{}

func (upDB) Health(context.Context) httpadapter.DBHealth { return httpadapter.DBHealth{Healthy: true} }

type guard struct {
	count int32
	err   error
	got   [2]uuid.UUID
}

func (g *guard) CheckActiveInstances(_ context.Context, tenantID, workflowID uuid.UUID) (bool, int32, error) {
	g.got = [2]uuid.UUID{tenantID, workflowID}
	return g.count > 0, g.count, g.err
}

type pauser struct {
	err        error
	got        [2]uuid.UUID
	department *uuid.UUID
}

func (p *pauser) PauseUserTasks(_ context.Context, tenantID, userID uuid.UUID, departmentID *uuid.UUID) error {
	p.got = [2]uuid.UUID{tenantID, userID}
	p.department = departmentID
	return p.err
}

func internalRouter(g *guard, p *pauser) http.Handler {
	gin.SetMode(gin.TestMode)
	return httpadapter.NewRouter(httpadapter.RouterConfig{
		GinConfig: gincommon.Config{ServiceName: "workflow-execution-service", BuildVersion: "test", Domain: "workflow", Environment: "test"}, AppEnv: "test",
		Handler: handler.New(handler.Services{ArchiveGuard: g, UserTaskPauser: p}),
		DB:      upDB{}, Cache: upPinger{}, Temporal: upPinger{},
	}).Handler()
}

type exchange struct {
	name, method, path, body string
	identity                 bool // send the system caller identity headers
	want                     int
	validReq                 bool
}

func run(t *testing.T, spec *contract.Spec, router http.Handler, tc exchange) {
	t.Helper()
	var body *strings.Reader
	if tc.body != "" {
		body = strings.NewReader(tc.body)
	}
	var req *http.Request
	if body != nil {
		req = httptest.NewRequest(tc.method, tc.path, body)
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(tc.method, tc.path, nil)
	}
	if tc.identity {
		req.Header.Set("x-user-id", "iam-system")
		req.Header.Set("x-tenant-roles", "iam-system")
	}
	if tc.validReq {
		spec.Request(t, req)
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != tc.want {
		t.Fatalf("status %d, want %d: %s", w.Code, tc.want, w.Body.String())
	}
	spec.Response(t, req, w.Code, w.Header(), w.Body.Bytes())
}

func TestInternalContract_ActiveInstances(t *testing.T) {
	spec := contract.Load(t, internalSpec)
	tenantID, workflowID := uuid.New(), uuid.New()
	path := "/api/v1/internal/workflows/" + workflowID.String() + "/active-instances?tenant_id=" + tenantID.String()
	g := &guard{count: 2}
	router := internalRouter(g, &pauser{})

	for _, tc := range []exchange{
		{name: "active", method: http.MethodGet, path: path, identity: true, want: http.StatusOK, validReq: true},
		{name: "bad workflow id", method: http.MethodGet, path: "/api/v1/internal/workflows/nope/active-instances?tenant_id=" + tenantID.String(), identity: true, want: http.StatusBadRequest},
		{name: "no tenant", method: http.MethodGet, path: "/api/v1/internal/workflows/" + workflowID.String() + "/active-instances", identity: true, want: http.StatusBadRequest},
		{name: "no caller identity", method: http.MethodGet, path: path, want: http.StatusUnauthorized, validReq: true},
	} {
		t.Run(tc.name, func(t *testing.T) { run(t, spec, router, tc) })
	}
	if g.got != [2]uuid.UUID{tenantID, workflowID} {
		t.Errorf("guard asked about %v, want tenant %s workflow %s", g.got, tenantID, workflowID)
	}

	t.Run("guard failure", func(t *testing.T) {
		run(t, spec, internalRouter(&guard{err: errors.New("db down")}, &pauser{}),
			exchange{method: http.MethodGet, path: path, identity: true, want: http.StatusInternalServerError, validReq: true})
	})
}

func TestInternalContract_PauseTasks(t *testing.T) {
	spec := contract.Load(t, internalSpec)
	tenantID, userID := uuid.New(), uuid.New()
	path := "/api/v1/internal/users/" + userID.String() + "/pause-tasks"
	body := `{"tenant_id":"` + tenantID.String() + `"}`
	p := &pauser{}
	router := internalRouter(&guard{}, p)

	for _, tc := range []exchange{
		{name: "paused", method: http.MethodPost, path: path, body: body, identity: true, want: http.StatusNoContent, validReq: true},
		{name: "bad user id", method: http.MethodPost, path: "/api/v1/internal/users/nope/pause-tasks", body: body, identity: true, want: http.StatusBadRequest},
		{name: "no tenant", method: http.MethodPost, path: path, body: `{}`, identity: true, want: http.StatusBadRequest},
		{name: "no caller identity", method: http.MethodPost, path: path, body: body, want: http.StatusUnauthorized, validReq: true},
	} {
		t.Run(tc.name, func(t *testing.T) { run(t, spec, router, tc) })
	}
	if p.got != [2]uuid.UUID{tenantID, userID} {
		t.Errorf("paused %v, want tenant %s user %s", p.got, tenantID, userID)
	}

	t.Run("pauser failure", func(t *testing.T) {
		run(t, spec, internalRouter(&guard{}, &pauser{err: errors.New("db down")}),
			exchange{method: http.MethodPost, path: path, body: body, identity: true, want: http.StatusInternalServerError, validReq: true})
	})
}

// TestSpecs_AreValid holds both of this service's documents to OpenAPI 3:
// Swagger UI mounts them side by side.
func TestSpecs_AreValid(t *testing.T) {
	contract.Load(t, internalSpec)
	contract.Load(t, "../../docs/swagger/openapi.yaml")
}

type instanceService struct {
	port.InstanceService
	instance *port.Instance
	tasks    []*port.Task
	err      error
}

func (s *instanceService) Get(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Instance, []*port.Task, error) {
	return s.instance, s.tasks, s.err
}

func (s *instanceService) List(context.Context, uuid.UUID, port.ReadScope, port.InstanceFilter, port.Page) (port.PageResult[*port.Instance], error) {
	return port.PageResult[*port.Instance]{Items: []*port.Instance{s.instance}, NextCursor: "next"}, s.err
}

func (s *instanceService) PauseByService(context.Context, uuid.UUID, uuid.UUID, string, int64) error {
	return s.err
}

func (s *instanceService) ResumeByService(context.Context, uuid.UUID, uuid.UUID, int64) error {
	return s.err
}

func (s *instanceService) CancelByService(context.Context, uuid.UUID, uuid.UUID, string, int64) error {
	return s.err
}

func (s *instanceService) MoveBaseDate(context.Context, uuid.UUID, uuid.UUID, time.Time, int64) error {
	return s.err
}

func (s *instanceService) AnswerOutsideWait(context.Context, uuid.UUID, uuid.UUID, port.ReadScope, string, map[string]any) error {
	return s.err
}

type subjectTypes struct{ is port.SubjectType }

func (s subjectTypes) OfInstance(context.Context, uuid.UUID, uuid.UUID) (port.SubjectType, error) {
	return s.is, nil
}

func (s subjectTypes) OfTask(context.Context, uuid.UUID, uuid.UUID) (port.SubjectType, error) {
	return s.is, nil
}

type completingTasks struct {
	port.TaskService
	err error
}

func (s completingTasks) CompleteByService(_ context.Context, tenantID, taskID, _ uuid.UUID, _ json.RawMessage, _ int64) (*port.Task, error) {
	return &port.Task{ID: taskID, TenantID: tenantID, WorkflowInstanceID: uuid.New(), NodeKey: "sales/decide", TaskType: "userTask", DepartmentID: uuid.New(), Status: port.TaskStatusReady, RecordVersion: 1, AssigneeMode: "single"}, s.err
}

func TestInternalContract_TenderActions(t *testing.T) {
	spec := contract.Load(t, internalSpec)
	tenant := `"tenant_id":"` + uuid.NewString() + `"`
	node := "/api/v1/internal/instances/" + uuid.NewString() + "/nodes/sales%2FReceive"
	routes := map[string]struct {
		path, body string
		notFound   error
		refused    error
	}{
		"receive step": {node + "/complete", `{` + tenant + `,"variables":{"bid":1}}`, port.ErrWaitNotFound, port.ErrNotWaiting},
		"boundary":     {node + "/boundaries/Late/fire", `{` + tenant + `}`, port.ErrInstanceNotFound, port.ErrInvalidInstanceState},
		"task": {
			"/api/v1/internal/tasks/" + uuid.NewString() + "/complete",
			`{` + tenant + `,"completed_by_user_id":"` + uuid.NewString() + `","result_json":{"decision":"approve"},"record_version":1}`,
			port.ErrTaskNotFound, port.ErrInvalidTaskState,
		},
	}
	for name, r := range routes {
		for _, tc := range []struct {
			name    string
			subject port.SubjectType
			err     error
			want    int
		}{
			{"accepted", port.SubjectTypeTender, nil, http.StatusAccepted},
			{"not a Tender", "", nil, http.StatusForbidden},
			{"not found", port.SubjectTypeTender, r.notFound, http.StatusNotFound},
			{"refused", port.SubjectTypeTender, r.refused, http.StatusConflict},
		} {
			t.Run(name+" "+tc.name, func(t *testing.T) {
				router := routerOf(handler.Services{
					Instances: &instanceService{err: tc.err}, Tasks: completingTasks{err: tc.err}, SubjectTypes: subjectTypes{tc.subject},
				})
				run(t, spec, router, exchange{method: http.MethodPost, path: r.path, body: r.body, identity: true, want: tc.want, validReq: true})
			})
		}
	}
}

func instanceRouter(s *instanceService) http.Handler {
	return routerOf(handler.Services{Instances: s})
}

func routerOf(services handler.Services) http.Handler {
	gin.SetMode(gin.TestMode)
	return httpadapter.NewRouter(httpadapter.RouterConfig{
		GinConfig: gincommon.Config{ServiceName: "workflow-execution-service", BuildVersion: "test", Domain: "workflow", Environment: "test"}, AppEnv: "test",
		Handler: handler.New(services),
		DB:      upDB{}, Cache: upPinger{}, Temporal: upPinger{},
	}).Handler()
}

func TestInternalContract_Instances(t *testing.T) {
	spec := contract.Load(t, internalSpec)
	tenantID, instanceID := uuid.New(), uuid.New()
	at := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	due := at.Add(72 * time.Hour)
	instance := &port.Instance{
		ID: instanceID, TenantID: tenantID, WorkflowID: uuid.New(), WorkflowVersionID: uuid.New(),
		SubjectID: "tender-1", BusinessKey: "stage-1", TemporalWorkflowID: "tenant:t:instance:i",
		Status: port.InstanceStatusRunning, CurrentNodeKeys: []string{"review"}, SavedNodeKeys: []string{}, StartedByUserID: uuid.New(),
		BaseDate: &at, StartedAt: &at, RecordVersion: 3, CreatedAt: at, UpdatedAt: at,
	}
	tasks := []*port.Task{{
		ID: uuid.New(), TenantID: tenantID, WorkflowInstanceID: instanceID, NodeKey: "review",
		TaskType: "userTask", DepartmentID: uuid.New(), Status: port.TaskStatusReady, RecordVersion: 1,
		AssigneeMode: "single", AssigneeCount: 1, DueAt: &due, CreatedAt: at, UpdatedAt: at,
	}}
	ok := instanceRouter(&instanceService{instance: instance, tasks: tasks})
	base := "/api/v1/internal/instances"
	one := base + "/" + instanceID.String()
	tenantQuery := "?tenant_id=" + tenantID.String()
	pauseBody := `{"tenant_id":"` + tenantID.String() + `","record_version":3,"reason":"stage retry"}`
	resumeBody := `{"tenant_id":"` + tenantID.String() + `","record_version":4}`
	cancelBody := `{"tenant_id":"` + tenantID.String() + `","record_version":3,"reason":"stage closed"}`
	baseDateBody := `{"tenant_id":"` + tenantID.String() + `","record_version":3,"base_date":"2027-01-15T09:00:00Z"}`

	for _, tc := range []exchange{
		{name: "get", method: http.MethodGet, path: one + tenantQuery, identity: true, want: http.StatusOK, validReq: true},
		{name: "list", method: http.MethodGet, path: base + tenantQuery + "&subject_id=tender-1&business_key=stage-1", identity: true, want: http.StatusOK, validReq: true},
		{name: "get without tenant", method: http.MethodGet, path: one, identity: true, want: http.StatusBadRequest},
		{name: "list without tenant", method: http.MethodGet, path: base, identity: true, want: http.StatusBadRequest},
		{name: "pause", method: http.MethodPost, path: one + "/pause", body: pauseBody, identity: true, want: http.StatusAccepted, validReq: true},
		{name: "resume", method: http.MethodPost, path: one + "/resume", body: resumeBody, identity: true, want: http.StatusAccepted, validReq: true},
		{name: "cancel", method: http.MethodPost, path: one + "/cancel", body: cancelBody, identity: true, want: http.StatusAccepted, validReq: true},
		{name: "cancel without reason", method: http.MethodPost, path: one + "/cancel", body: resumeBody, identity: true, want: http.StatusBadRequest},
		{name: "base-date move", method: http.MethodPost, path: one + "/base-date", body: baseDateBody, identity: true, want: http.StatusAccepted, validReq: true},
		{name: "base-date move without a date", method: http.MethodPost, path: one + "/base-date", body: resumeBody, identity: true, want: http.StatusBadRequest},
		{name: "no caller identity", method: http.MethodGet, path: one + tenantQuery, want: http.StatusUnauthorized, validReq: true},
	} {
		t.Run(tc.name, func(t *testing.T) { run(t, spec, ok, tc) })
	}

	for _, tc := range []struct {
		name string
		path string
	}{{"get", one + tenantQuery}, {"list", base + tenantQuery}} {
		t.Run(tc.name+" declares every field it answers", func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.Header.Set("x-user-id", "iam-system")
			req.Header.Set("x-tenant-roles", "iam-system")
			w := httptest.NewRecorder()
			ok.ServeHTTP(w, req)
			spec.Undeclared(t, req, w.Code, w.Body.Bytes())
		})
	}

	for _, tc := range []struct {
		name string
		err  error
		want int
	}{
		{"not found", port.ErrInstanceNotFound, http.StatusNotFound},
		{"terminal", port.ErrInstanceAlreadyTerminal, http.StatusConflict},
		{"wrong state", port.ErrInvalidInstanceState, http.StatusConflict},
		{"stale version", port.ErrRecordVersionConflict, http.StatusConflict},
		{"tenant not active", port.ErrTenantNotActive, http.StatusConflict},
	} {
		t.Run("pause "+tc.name, func(t *testing.T) {
			run(t, spec, instanceRouter(&instanceService{err: tc.err}),
				exchange{method: http.MethodPost, path: one + "/pause", body: pauseBody, identity: true, want: tc.want, validReq: true})
		})
		t.Run("base-date move "+tc.name, func(t *testing.T) {
			run(t, spec, instanceRouter(&instanceService{err: tc.err}),
				exchange{method: http.MethodPost, path: one + "/base-date", body: baseDateBody, identity: true, want: tc.want, validReq: true})
		})
	}
}

type readingTasks struct {
	port.TaskService
	task        *port.Task
	assignments []*port.TaskAssignment
	err         error
}

func (s readingTasks) Get(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Task, []*port.TaskAssignment, error) {
	return s.task, s.assignments, s.err
}

func TestInternalContract_TaskRead(t *testing.T) {
	spec := contract.Load(t, internalSpec)
	tenantID, taskID, user := uuid.New(), uuid.New(), uuid.New()
	at := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	task := &port.Task{
		ID: taskID, TenantID: tenantID, WorkflowInstanceID: uuid.New(), NodeKey: "decide",
		TaskType: "userTask", DepartmentID: uuid.New(), Status: port.TaskStatusCompleted, RecordVersion: 5,
		AssigneeMode: "single", AssigneeCount: 0, CreatedAt: at, CompletedAt: &at, ExtrasJSON: json.RawMessage(`{"k":"v"}`),
	}
	assignments := []*port.TaskAssignment{{
		ID: uuid.New(), UserID: user, IsLead: true, AssignedAt: &at, CompletedAt: &at, VacatedAt: &at,
		ResultJSON: json.RawMessage(`{"decision":"approve"}`),
	}}
	path := "/api/v1/internal/tasks/" + taskID.String()
	query := "?tenant_id=" + tenantID.String()
	ok := routerOf(handler.Services{Tasks: readingTasks{task: task, assignments: assignments}})

	for _, tc := range []exchange{
		{name: "get", method: http.MethodGet, path: path + query, identity: true, want: http.StatusOK, validReq: true},
		{name: "get without tenant", method: http.MethodGet, path: path, identity: true, want: http.StatusBadRequest},
		{name: "no caller identity", method: http.MethodGet, path: path + query, want: http.StatusUnauthorized, validReq: true},
	} {
		t.Run(tc.name, func(t *testing.T) { run(t, spec, ok, tc) })
	}
	t.Run("not found", func(t *testing.T) {
		router := routerOf(handler.Services{Tasks: readingTasks{err: port.ErrTaskNotFound}})
		run(t, spec, router, exchange{method: http.MethodGet, path: path + query, identity: true, want: http.StatusNotFound, validReq: true})
	})
	t.Run("declares every field it answers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, path+query, nil)
		req.Header.Set("x-user-id", "iam-system")
		req.Header.Set("x-tenant-roles", "iam-system")
		w := httptest.NewRecorder()
		ok.ServeHTTP(w, req)
		spec.Undeclared(t, req, w.Code, w.Body.Bytes())
	})
}
