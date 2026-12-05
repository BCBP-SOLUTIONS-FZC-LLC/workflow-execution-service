package http

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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

func TestNewRouter_InternalTaskListAdmitsOnlyTheSystemCaller(t *testing.T) {
	gin.SetMode(gin.TestMode)
	tasks := &routerTestTasks{}
	router := NewRouter(RouterConfig{
		GinConfig: testGinConfig,
		AppEnv:    "test",
		Handler:   handler.New(handler.Services{Tasks: tasks}),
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
