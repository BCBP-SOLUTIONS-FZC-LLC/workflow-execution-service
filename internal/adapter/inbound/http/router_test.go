package http

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/inbound/http/handler"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

var testGinConfig = gincommon.Config{ServiceName: "workflow-execution-service", BuildVersion: "test", Domain: "workflow", Environment: "test"}

type fakePinger struct{ err error }

func (f fakePinger) Ping(context.Context) error { return f.err }

type fakeDBPinger struct {
	health DBHealth
}

func (f fakeDBPinger) Health(context.Context) DBHealth { return f.health }

func testRouter(db DBPinger, cache, temporal Pinger) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "test",
		Handler:   handler.New(handler.Services{}),
		DB:        db, Cache: cache, Temporal: temporal,
	})
	return r.engine
}

func TestReadyz_AllHealthy_Returns200(t *testing.T) {
	r := testRouter(fakeDBPinger{health: DBHealth{Healthy: true}}, fakePinger{}, fakePinger{})

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	assert.Equal(t, http.StatusOK, w.Code)
}

func TestReadyz_DBUnhealthy_Returns503(t *testing.T) {
	r := testRouter(fakeDBPinger{health: DBHealth{Healthy: false}}, fakePinger{}, fakePinger{})

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestReadyz_CacheUnreachable_StaysReady(t *testing.T) {
	r := testRouter(fakeDBPinger{health: DBHealth{Healthy: true}}, fakePinger{err: errors.New("valkey down")}, fakePinger{})

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	assert.Equal(t, http.StatusOK, w.Code)
}

func TestReadyz_TemporalUnreachable_Returns503(t *testing.T) {
	r := testRouter(fakeDBPinger{health: DBHealth{Healthy: true}}, fakePinger{}, fakePinger{err: errors.New("temporal down")})

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestNewRouter_Healthz(t *testing.T) {
	r := testRouter(fakeDBPinger{}, fakePinger{}, fakePinger{})

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	assert.Equal(t, http.StatusOK, w.Code)
}

func TestNewRouter_InternalRoutesRequireTheSystemCaller(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "test",
		Handler:   handler.New(handler.Services{}),
		DB:        fakeDBPinger{}, Cache: fakePinger{}, Temporal: fakePinger{},
	})

	for _, route := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/internal/events/workflow-task"},
		{http.MethodGet, "/api/v1/internal/instances"},
		{http.MethodGet, "/api/v1/internal/instances/" + uuid.NewString()},
		{http.MethodPost, "/api/v1/internal/instances/" + uuid.NewString() + "/pause"},
		{http.MethodPost, "/api/v1/internal/instances/" + uuid.NewString() + "/resume"},
		{http.MethodPost, "/api/v1/internal/instances/" + uuid.NewString() + "/cancel"},
		{http.MethodPost, "/api/v1/internal/instances/" + uuid.NewString() + "/base-date"},
		{http.MethodGet, "/api/v1/internal/tasks"},
		{http.MethodGet, "/api/v1/internal/tasks/" + uuid.NewString()},
	} {
		w := httptest.NewRecorder()
		router.engine.ServeHTTP(w, httptest.NewRequest(route.method, route.path, nil))

		assert.Equal(t, http.StatusUnauthorized, w.Code, "%s %s without the system caller identity must be rejected before reaching the handler", route.method, route.path)
	}
}

type routerTestTasks struct {
	port.TaskService
	calls   int
	tenant  uuid.UUID
	scope   port.ReadScope
	include bool
}

func (f *routerTestTasks) List(_ context.Context, tenantID uuid.UUID, scope port.ReadScope, filter port.TaskFilter, _ port.Page) (port.PageResult[*port.Task], error) {
	f.calls++
	f.tenant, f.scope, f.include = tenantID, scope, filter.IncludeVacated
	return port.PageResult[*port.Task]{Items: []*port.Task{}}, nil
}

type routerTestSubjects struct{}

func (routerTestSubjects) OfInstances(context.Context, uuid.UUID, []uuid.UUID) (map[uuid.UUID]port.InstanceSubject, error) {
	return map[uuid.UUID]port.InstanceSubject{}, nil
}

func TestNewRouter_InternalTaskListAdmitsOnlyTheSystemCaller(t *testing.T) {
	gin.SetMode(gin.TestMode)
	tasks := &routerTestTasks{}
	router := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "test",
		Handler:   handler.New(handler.Services{Tasks: tasks, InstanceSubjects: routerTestSubjects{}}),
		DB:        fakeDBPinger{}, Cache: fakePinger{}, Temporal: fakePinger{},
	})
	tenantID, userID := uuid.New(), uuid.New()
	target := "/api/v1/internal/tasks?tenant_id=" + tenantID.String() + "&assignee_user_id=" + uuid.NewString() + "&include_vacated=true"

	userReq := httptest.NewRequest(http.MethodGet, target, nil)
	userReq.Header.Set("x-tenant-id", tenantID.String())
	userReq.Header.Set("x-user-id", userID.String())
	userReq.Header.Set("x-tenant-roles", "tenant_admin")
	w := httptest.NewRecorder()
	router.engine.ServeHTTP(w, userReq)
	assert.Equal(t, http.StatusUnauthorized, w.Code, "a user caller is refused")
	assert.Zero(t, tasks.calls)

	systemReq := httptest.NewRequest(http.MethodGet, target, nil)
	systemReq.Header.Set("x-user-id", userID.String())
	systemReq.Header.Set("x-tenant-roles", domain.SystemCaller)
	w = httptest.NewRecorder()
	router.engine.ServeHTTP(w, systemReq)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, 1, tasks.calls)
	assert.Equal(t, tenantID, tasks.tenant)
	assert.Equal(t, port.ReadScope{IsAdmin: true}, tasks.scope)
	assert.True(t, tasks.include)
}

func TestNewRouter_DevMode_MountsAsyncAPIRoute(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "dev",
		Handler:   handler.New(handler.Services{}),
		DB:        fakeDBPinger{}, Cache: fakePinger{}, Temporal: fakePinger{},
	})

	w := httptest.NewRecorder()
	router.engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/asyncapi", nil))

	assert.NotEqual(t, http.StatusNotFound, w.Code, "/asyncapi must be mounted in dev mode")
}

func TestNewRouter_NonDevMode_NoAsyncAPIRoute(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "production",
		Handler:   handler.New(handler.Services{}),
		DB:        fakeDBPinger{}, Cache: fakePinger{}, Temporal: fakePinger{},
	})

	w := httptest.NewRecorder()
	router.engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/asyncapi", nil))

	assert.Equal(t, http.StatusNotFound, w.Code, "/asyncapi must not be mounted outside dev mode")
}

func TestRouter_Handler_ReturnsUnderlyingEngine(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "test",
		Handler:   handler.New(handler.Services{}),
		DB:        fakeDBPinger{}, Cache: fakePinger{}, Temporal: fakePinger{},
	})

	require.NotNil(t, router.Handler())
}

func TestRouter_AnUnroutedPathIsAProblemDocument(t *testing.T) {
	r := testRouter(fakeDBPinger{}, fakePinger{}, fakePinger{})

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/no-such-route", nil))

	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Equal(t, "application/problem+json", w.Header().Get("Content-Type"))
	assert.Contains(t, w.Body.String(), `"errorCode":"ROUTE_NOT_FOUND"`)
}

type stubSubjectTypes struct {
	subject port.SubjectType
	err     error
}

func (s stubSubjectTypes) OfInstance(context.Context, uuid.UUID, uuid.UUID) (port.SubjectType, error) {
	return s.subject, s.err
}

func (s stubSubjectTypes) OfTask(context.Context, uuid.UUID, uuid.UUID) (port.SubjectType, error) {
	return s.subject, s.err
}

func certOf(caller string) string {
	return `By=spiffe://cluster.local/ns/workflow-app/sa/execution;Hash=ab;Subject="CN=a,O=b;c";URI=spiffe://cluster.local/` + caller
}

// An array body is refused with 400 by every action's binding, so 400 means the action was reached.
func TestRouter_ATendersInstanceIsActedOnThroughTheTenderServiceOnly(t *testing.T) {
	const admitted = "ns/tender-app/sa/tender-service"
	tender := stubSubjectTypes{subject: port.SubjectTypeTender}
	id := uuid.NewString()
	var paths []string
	for _, action := range []string{"claim", "complete", "defer", "reassign"} {
		paths = append(paths, "/api/v1/tasks/"+id+"/"+action)
	}
	for _, action := range []string{
		"pause", "resume", "cancel", "terminate", "force-forward", "force-back",
		"nodes/a/override", "nodes/a/complete", "nodes/a/boundaries/b/fire",
	} {
		paths = append(paths, "/api/v1/instances/"+id+"/"+action)
	}
	cases := []struct {
		name     string
		callers  []string
		subjects stubSubjectTypes
		cert     string
		want     int
	}{
		{"the Tender Service", []string{"tender-app/tender-service"}, tender, certOf(admitted), http.StatusBadRequest},
		{"a browser through the gateway", []string{"tender-app/tender-service"}, tender, certOf("ns/istio-system/sa/gateway"), http.StatusForbidden},
		{"the Tender Service named behind another peer", []string{"tender-app/tender-service"}, tender, certOf(admitted) + "," + certOf("ns/istio-system/sa/gateway"), http.StatusForbidden},
		{"a malformed identity", []string{"tender-app/tender-service"}, tender, "URI=tender-app/tender-service", http.StatusForbidden},
		{"no identity", []string{"tender-app/tender-service"}, tender, "", http.StatusForbidden},
		{"no mesh", nil, tender, "", http.StatusBadRequest},
		{"another domain's instance", []string{"tender-app/tender-service"}, stubSubjectTypes{}, "", http.StatusBadRequest},
		{"an unknown instance", []string{"tender-app/tender-service"}, stubSubjectTypes{err: port.ErrInstanceNotFound}, "", http.StatusBadRequest},
		{"a failed read", []string{"tender-app/tender-service"}, stubSubjectTypes{err: errors.New("db down")}, "", http.StatusInternalServerError},
	}
	for _, tc := range cases {
		router := NewRouter(RouterConfig{
			GinConfig: testGinConfig,
			AppEnv:    "test",
			Handler:   handler.New(handler.Services{SubjectTypes: tc.subjects, TenderCallers: tc.callers}),
		})
		for _, path := range paths {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				assert.Equal(t, tc.want, postAs(router, path, "[]", tc.cert).Code)
			})
		}
	}
}

func TestRouter_ATenderInstanceIsStartedByTheTenderServiceOnly(t *testing.T) {
	router := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "test",
		Handler:   handler.New(handler.Services{TenderCallers: []string{"tender-app/tender-worker"}}),
	})
	// context_json is refused after the caller is checked, so 400 means the caller was admitted.
	body := `{"subject_id":"t-1","business_key":"s-1","workflow_version_id":"` + uuid.NewString() + `","context_json":[],"subject_type":"tender"}`

	assert.Equal(t, http.StatusForbidden, postAs(router, "/api/v1/instances", body, "").Code)
	assert.Equal(t, http.StatusBadRequest, postAs(router, "/api/v1/instances", body, certOf("ns/tender-app/sa/tender-worker")).Code)
	assert.Equal(t, http.StatusBadRequest, postAs(router, "/api/v1/instances", strings.Replace(body, `,"subject_type":"tender"`, "", 1), "").Code)
}

func postAs(router *Router, path, body, cert string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("x-tenant-id", uuid.NewString())
	r.Header.Set("x-user-id", uuid.NewString())
	r.Header.Set("x-tenant-roles", "tenant_admin")
	if cert != "" {
		r.Header.Set("X-Forwarded-Client-Cert", cert)
	}
	w := httptest.NewRecorder()
	router.Handler().ServeHTTP(w, r)
	return w
}
