package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/inbound/http/handler"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/observability"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
)

// TestMain registers the centralized metrics once for the whole package —
// internal_events.go's ingest/reroute/last-received counters are nil-guarded
// and silently no-op otherwise, which would make internal_events_test.go's
// sample-count assertions read zero forever.
func TestMain(m *testing.M) {
	_ = gincommon.ObservabilityMiddlewares(gincommon.Config{
		ServiceName: "workflow-execution-service", BuildVersion: "test", Domain: observability.Domain, Environment: "test",
	})
	observability.Register()
	os.Exit(m.Run())
}

var (
	testTenantID = uuid.MustParse("11111111-1111-1111-1111-111111111111")
	testUserID   = uuid.MustParse("22222222-2222-2222-2222-222222222222")
	testTaskID   = uuid.MustParse("33333333-3333-3333-3333-333333333333")
	testInstID   = uuid.MustParse("44444444-4444-4444-4444-444444444444")
)

// fakeTaskService is a hand-rolled fake (repo convention: no mockgen at the
// handler layer): one optional func field per port.TaskService method,
// falling back to a zero-value default when unset.
type fakeTaskService struct {
	list              func(context.Context, uuid.UUID, port.ReadScope, port.TaskFilter, port.Page) (port.PageResult[*port.Task], error)
	get               func(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Task, []*port.TaskAssignment, error)
	claim             func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, int64) (*port.Task, error)
	complete          func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, json.RawMessage, int64) (*port.Task, error)
	completeByService func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, json.RawMessage, int64) (*port.Task, error)
	deferTask         func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) (*port.Task, error)
	reassign          func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID, int64) (*port.Task, error)
	overrideAssignee  func(context.Context, port.AssigneeOverrideInput) (*port.AssigneeOverride, error)
	activeByUser      func(context.Context, uuid.UUID, uuid.UUID, port.Page) (port.PageResult[*port.ActiveUserTask], error)
}

func (f *fakeTaskService) List(ctx context.Context, tenantID uuid.UUID, scope port.ReadScope, filter port.TaskFilter, page port.Page) (port.PageResult[*port.Task], error) {
	if f.list != nil {
		return f.list(ctx, tenantID, scope, filter, page)
	}
	return port.PageResult[*port.Task]{}, nil
}

func (f *fakeTaskService) Get(ctx context.Context, tenantID, taskID uuid.UUID, scope port.ReadScope) (*port.Task, []*port.TaskAssignment, error) {
	if f.get != nil {
		return f.get(ctx, tenantID, taskID, scope)
	}
	return nil, nil, nil
}

func (f *fakeTaskService) Claim(ctx context.Context, tenantID, taskID, userID uuid.UUID, recordVersion int64) (*port.Task, error) {
	if f.claim != nil {
		return f.claim(ctx, tenantID, taskID, userID, recordVersion)
	}
	return nil, nil
}

func (f *fakeTaskService) CompleteByService(ctx context.Context, tenantID, taskID, completedBy uuid.UUID, resultJSON json.RawMessage, recordVersion int64) (*port.Task, error) {
	return f.completeByService(ctx, tenantID, taskID, completedBy, resultJSON, recordVersion)
}

func (f *fakeTaskService) Complete(ctx context.Context, tenantID, taskID, userID uuid.UUID, resultJSON json.RawMessage, recordVersion int64) (*port.Task, error) {
	if f.complete != nil {
		return f.complete(ctx, tenantID, taskID, userID, resultJSON, recordVersion)
	}
	return nil, nil
}

func (f *fakeTaskService) Defer(ctx context.Context, tenantID, taskID, userID uuid.UUID, reason string, recordVersion int64) (*port.Task, error) {
	if f.deferTask != nil {
		return f.deferTask(ctx, tenantID, taskID, userID, reason, recordVersion)
	}
	return nil, nil
}

func (f *fakeTaskService) Reassign(ctx context.Context, tenantID, taskID, actorUserID, newUserID uuid.UUID, recordVersion int64) (*port.Task, error) {
	if f.reassign != nil {
		return f.reassign(ctx, tenantID, taskID, actorUserID, newUserID, recordVersion)
	}
	return nil, nil
}

func (f *fakeTaskService) OverrideAssignee(ctx context.Context, in port.AssigneeOverrideInput) (*port.AssigneeOverride, error) {
	if f.overrideAssignee != nil {
		return f.overrideAssignee(ctx, in)
	}
	return nil, nil
}

func (f *fakeTaskService) ActiveByUser(ctx context.Context, tenantID, userID uuid.UUID, page port.Page) (port.PageResult[*port.ActiveUserTask], error) {
	if f.activeByUser != nil {
		return f.activeByUser(ctx, tenantID, userID, page)
	}
	return port.PageResult[*port.ActiveUserTask]{}, nil
}

var _ port.TaskService = (*fakeTaskService)(nil)

// fakeInstanceService is the hand-rolled fake for port.InstanceService,
// following fakeTaskService's exact convention: one optional func field per
// method, falling back to a zero-value default when unset.
type fakeInstanceService struct {
	start        func(context.Context, port.StartInstanceInput) (*port.Instance, error)
	list         func(context.Context, uuid.UUID, port.ReadScope, port.InstanceFilter, port.Page) (port.PageResult[*port.Instance], error)
	get          func(context.Context, uuid.UUID, uuid.UUID, port.ReadScope) (*port.Instance, []*port.Task, error)
	pause        func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error
	resume       func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, int64) error
	cancel       func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error
	terminate    func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string) error
	forceForward func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error
	forceBack    func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string, int64) error
	listEvents   func(context.Context, uuid.UUID, uuid.UUID, port.ReadScope, port.Page) (port.PageResult[*port.WorkflowEvent], error)

	pauseByService  func(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error
	resumeByService func(ctx context.Context, tenantID, instanceID uuid.UUID, recordVersion int64) error
	cancelByService func(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error
	moveBaseDate    func(ctx context.Context, tenantID, instanceID uuid.UUID, baseDate time.Time, recordVersion int64) error

	answerOutsideWait func(ctx context.Context, tenantID, instanceID uuid.UUID, scope port.ReadScope, key string, variables map[string]any) error
}

func (f *fakeInstanceService) AnswerOutsideWait(ctx context.Context, tenantID, instanceID uuid.UUID, scope port.ReadScope, key string, variables map[string]any) error {
	if f.answerOutsideWait != nil {
		return f.answerOutsideWait(ctx, tenantID, instanceID, scope, key, variables)
	}
	return nil
}

func (f *fakeInstanceService) Start(ctx context.Context, in port.StartInstanceInput) (*port.Instance, error) {
	if f.start != nil {
		return f.start(ctx, in)
	}
	return nil, nil
}

func (f *fakeInstanceService) List(ctx context.Context, tenantID uuid.UUID, scope port.ReadScope, filter port.InstanceFilter, page port.Page) (port.PageResult[*port.Instance], error) {
	if f.list != nil {
		return f.list(ctx, tenantID, scope, filter, page)
	}
	return port.PageResult[*port.Instance]{}, nil
}

func (f *fakeInstanceService) Get(ctx context.Context, tenantID, instanceID uuid.UUID, scope port.ReadScope) (*port.Instance, []*port.Task, error) {
	if f.get != nil {
		return f.get(ctx, tenantID, instanceID, scope)
	}
	return nil, nil, nil
}

func (f *fakeInstanceService) Pause(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string, recordVersion int64) error {
	if f.pause != nil {
		return f.pause(ctx, tenantID, instanceID, actorUserID, reason, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) Resume(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, recordVersion int64) error {
	if f.resume != nil {
		return f.resume(ctx, tenantID, instanceID, actorUserID, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) Cancel(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string, recordVersion int64) error {
	if f.cancel != nil {
		return f.cancel(ctx, tenantID, instanceID, actorUserID, reason, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) Terminate(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, reason string) error {
	if f.terminate != nil {
		return f.terminate(ctx, tenantID, instanceID, actorUserID, reason)
	}
	return nil
}

func (f *fakeInstanceService) ForceForward(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, targetNodeKey string, recordVersion int64) error {
	if f.forceForward != nil {
		return f.forceForward(ctx, tenantID, instanceID, actorUserID, targetNodeKey, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) ForceBack(ctx context.Context, tenantID, instanceID, actorUserID uuid.UUID, targetNodeKey string, recordVersion int64) error {
	if f.forceBack != nil {
		return f.forceBack(ctx, tenantID, instanceID, actorUserID, targetNodeKey, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) ListEvents(ctx context.Context, tenantID, instanceID uuid.UUID, scope port.ReadScope, page port.Page) (port.PageResult[*port.WorkflowEvent], error) {
	if f.listEvents != nil {
		return f.listEvents(ctx, tenantID, instanceID, scope, page)
	}
	return port.PageResult[*port.WorkflowEvent]{}, nil
}

func (f *fakeInstanceService) PauseByService(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error {
	if f.pauseByService != nil {
		return f.pauseByService(ctx, tenantID, instanceID, reason, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) ResumeByService(ctx context.Context, tenantID, instanceID uuid.UUID, recordVersion int64) error {
	if f.resumeByService != nil {
		return f.resumeByService(ctx, tenantID, instanceID, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) CancelByService(ctx context.Context, tenantID, instanceID uuid.UUID, reason string, recordVersion int64) error {
	if f.cancelByService != nil {
		return f.cancelByService(ctx, tenantID, instanceID, reason, recordVersion)
	}
	return nil
}

func (f *fakeInstanceService) MoveBaseDate(ctx context.Context, tenantID, instanceID uuid.UUID, baseDate time.Time, recordVersion int64) error {
	if f.moveBaseDate != nil {
		return f.moveBaseDate(ctx, tenantID, instanceID, baseDate, recordVersion)
	}
	return nil
}

var _ port.InstanceService = (*fakeInstanceService)(nil)

// fakeEligibilityChecker is the equivalent hand-rolled fake for
// port.EligibilityChecker.
type fakeEligibilityChecker struct {
	check func(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string) (bool, error)
}

func (f *fakeEligibilityChecker) CheckEligibility(ctx context.Context, tenantID, newUserID, departmentID uuid.UUID, requiredLevel string) (bool, error) {
	if f.check != nil {
		return f.check(ctx, tenantID, newUserID, departmentID, requiredLevel)
	}
	return true, nil
}

func (f *fakeEligibilityChecker) CheckEligibilityBatch(ctx context.Context, tenantID uuid.UUID, requests []port.EligibilityCheckRequest) ([]port.EligibilityResult, error) {
	results := make([]port.EligibilityResult, len(requests))
	for i, req := range requests {
		eligible, err := f.CheckEligibility(ctx, tenantID, req.NewUserID, req.DepartmentID, req.RequiredLevel)
		results[i] = port.EligibilityResult{Eligible: eligible, Err: err}
	}
	return results, nil
}

var _ port.EligibilityChecker = (*fakeEligibilityChecker)(nil)

type fakeWorkflowClient struct {
	reassignDelegate func(context.Context, port.ReassignDelegateInput) (int, error)
	cancelByDelegate func(context.Context, port.CancelByDelegateInput) (int, error)
	delegateImpact   func(context.Context, port.DelegateImpactInput) (port.DelegateImpactResult, error)
}

func (f *fakeWorkflowClient) ReassignDelegate(ctx context.Context, in port.ReassignDelegateInput) (int, error) {
	if f.reassignDelegate != nil {
		return f.reassignDelegate(ctx, in)
	}
	return 0, nil
}

func (f *fakeWorkflowClient) CancelByDelegate(ctx context.Context, in port.CancelByDelegateInput) (int, error) {
	if f.cancelByDelegate != nil {
		return f.cancelByDelegate(ctx, in)
	}
	return 0, nil
}

func (f *fakeWorkflowClient) DelegateImpact(ctx context.Context, in port.DelegateImpactInput) (port.DelegateImpactResult, error) {
	if f.delegateImpact != nil {
		return f.delegateImpact(ctx, in)
	}
	return port.DelegateImpactResult{}, nil
}

var _ port.WorkflowClient = (*fakeWorkflowClient)(nil)

// fakeCacheStore is the hand-rolled fake for port.CacheStore, backed by an
// in-memory map — used by the idempotency wrapper's tests. getErr, when set,
// forces Get to return an error (e.g. a transient cache-unavailable case).
type fakeCacheStore struct {
	data     map[string]string
	getErr   error
	setNXErr error
}

func newFakeCacheStore() *fakeCacheStore {
	return &fakeCacheStore{data: map[string]string{}}
}

func (f *fakeCacheStore) Get(_ context.Context, key string) (string, error) {
	if f.getErr != nil {
		return "", f.getErr
	}
	return f.data[key], nil
}

func (f *fakeCacheStore) Set(_ context.Context, key string, value string, _ time.Duration) error {
	f.data[key] = value
	return nil
}

func (f *fakeCacheStore) Del(_ context.Context, keys ...string) error {
	for _, k := range keys {
		delete(f.data, k)
	}
	return nil
}

func (f *fakeCacheStore) SetNX(_ context.Context, key string, value string, _ time.Duration) (bool, error) {
	if f.setNXErr != nil {
		return false, f.setNXErr
	}
	if _, exists := f.data[key]; exists {
		return false, nil
	}
	f.data[key] = value
	return true, nil
}

func (f *fakeCacheStore) Ping(_ context.Context) error { return nil }

var _ port.CacheStore = (*fakeCacheStore)(nil)

// setFailingCacheStore delegates to a real fakeCacheStore but always fails
// Set — used to exercise storeResult's "cache the real response" failure
// path independently of any other cache operation.
type setFailingCacheStore struct {
	*fakeCacheStore
}

func (f *setFailingCacheStore) Set(context.Context, string, string, time.Duration) error {
	return errors.New("cache set failed")
}

var _ port.CacheStore = (*setFailingCacheStore)(nil)

// delFailingCacheStore delegates to a real fakeCacheStore but always fails
// Del — used to exercise storeResult's "release the claim" failure path.
type delFailingCacheStore struct {
	*fakeCacheStore
}

func (f *delFailingCacheStore) Del(context.Context, ...string) error {
	return errors.New("cache del failed")
}

var _ port.CacheStore = (*delFailingCacheStore)(nil)

// fakeProcessedEventRepository is the hand-rolled fake for
// port.ProcessedEventRepository, backed by an in-memory set of
// "eventID:consumer" keys.
type fakeProcessedEventRepository struct {
	seen map[string]bool
}

func newFakeProcessedEventRepository() *fakeProcessedEventRepository {
	return &fakeProcessedEventRepository{seen: map[string]bool{}}
}

func processedKey(eventID uuid.UUID, consumer string) string {
	return eventID.String() + ":" + consumer
}

func (f *fakeProcessedEventRepository) IsProcessed(_ context.Context, eventID uuid.UUID, consumer string) (bool, error) {
	return f.seen[processedKey(eventID, consumer)], nil
}

func (f *fakeProcessedEventRepository) MarkProcessed(_ context.Context, eventID uuid.UUID, consumer string) error {
	f.seen[processedKey(eventID, consumer)] = true
	return nil
}

// processedLedger is the check-and-record half of a handler test's fake inbox.
type processedLedger interface {
	IsProcessed(ctx context.Context, eventID uuid.UUID, consumer string) (bool, error)
	MarkProcessed(ctx context.Context, eventID uuid.UUID, consumer string) error
}

// processThrough plays Process over a ledger: a recorded id is skipped, a failed apply records
// nothing, and a successful one records the id.
func processThrough(ctx context.Context, ledger processedLedger, env events.Envelope[json.RawMessage], consumer string, apply func(context.Context) error) error {
	eventID := uuid.MustParse(env.ID)
	seen, err := ledger.IsProcessed(ctx, eventID, consumer)
	if err != nil || seen {
		return err
	}
	if err := apply(ctx); err != nil {
		return err
	}
	return ledger.MarkProcessed(ctx, eventID, consumer)
}

func (f *fakeProcessedEventRepository) Process(ctx context.Context, env events.Envelope[json.RawMessage], consumer string, apply func(context.Context) error) error {
	return processThrough(ctx, f, env, consumer, apply)
}

func (f *fakeProcessedEventRepository) Prune(context.Context, time.Duration) (int64, error) {
	return 0, nil
}

var _ port.ProcessedEventRepository = (*fakeProcessedEventRepository)(nil)

// fakeRecencyGuard is the hand-rolled fake for port.RecencyGuard, backed by
// an in-memory map of scopeKey -> last-applied time.
type fakeRecencyGuard struct {
	last map[string]time.Time
}

func newFakeRecencyGuard() *fakeRecencyGuard {
	return &fakeRecencyGuard{last: map[string]time.Time{}}
}

func (f *fakeRecencyGuard) ShouldApply(_ context.Context, scopeKey string, eventTime time.Time) (bool, error) {
	last, ok := f.last[scopeKey]
	return !ok || eventTime.After(last), nil
}

func (f *fakeRecencyGuard) ShouldApplyUnlessOlder(_ context.Context, scopeKey string, eventTime time.Time) (bool, error) {
	last, ok := f.last[scopeKey]
	return !ok || !eventTime.Before(last), nil
}

func (f *fakeRecencyGuard) CheckAndCommit(_ context.Context, scopeKey string, eventTime time.Time) (bool, error) {
	last, ok := f.last[scopeKey]
	if ok && !eventTime.After(last) {
		return false, nil
	}
	f.last[scopeKey] = eventTime
	return true, nil
}

func (f *fakeRecencyGuard) Commit(_ context.Context, scopeKey string, eventTime time.Time) error {
	if last, ok := f.last[scopeKey]; !ok || eventTime.After(last) {
		f.last[scopeKey] = eventTime
	}
	return nil
}

// WithLock is a single-process test fake — no real locking needed, fn just
// runs directly.
func (f *fakeRecencyGuard) WithLock(ctx context.Context, _ string, fn func(context.Context) error) error {
	return fn(ctx)
}

var _ port.RecencyGuard = (*fakeRecencyGuard)(nil)

type fakeDelegationReconciler struct {
	reroute func(context.Context, port.DelegationRerouteInput) error
	reverse func(context.Context, port.DelegationReversalInput) error
}

func (f *fakeDelegationReconciler) Reroute(ctx context.Context, in port.DelegationRerouteInput) error {
	if f.reroute != nil {
		return f.reroute(ctx, in)
	}
	return nil
}

func (f *fakeDelegationReconciler) Reverse(ctx context.Context, in port.DelegationReversalInput) error {
	if f.reverse != nil {
		return f.reverse(ctx, in)
	}
	return nil
}

var _ port.DelegationReconciler = (*fakeDelegationReconciler)(nil)

type fakeUserSafetyNetReconciler struct {
	vacateAssignments func(context.Context, port.UserDeletedInput) error
}

func (f *fakeUserSafetyNetReconciler) VacateAssignments(ctx context.Context, in port.UserDeletedInput) error {
	if f.vacateAssignments != nil {
		return f.vacateAssignments(ctx, in)
	}
	return nil
}

var _ port.UserSafetyNetReconciler = (*fakeUserSafetyNetReconciler)(nil)

type fakeOOOAvailabilityReconciler struct {
	apply func(context.Context, port.UserAvailabilityInput) error
}

func (f *fakeOOOAvailabilityReconciler) Apply(ctx context.Context, in port.UserAvailabilityInput) error {
	if f.apply != nil {
		return f.apply(ctx, in)
	}
	return nil
}

var _ port.OOOAvailabilityReconciler = (*fakeOOOAvailabilityReconciler)(nil)

type fakeTenantLifecycleReconciler struct {
	apply func(context.Context, port.TenantLifecycleInput) error
}

func (f *fakeTenantLifecycleReconciler) Apply(ctx context.Context, in port.TenantLifecycleInput) error {
	if f.apply != nil {
		return f.apply(ctx, in)
	}
	return nil
}

var _ port.TenantLifecycleReconciler = (*fakeTenantLifecycleReconciler)(nil)

// fakeLogger records nothing by default; tests that care about a specific
// log call inject their own func fields.
type fakeLogger struct {
	warn func(string, map[string]any)
	info func(string, map[string]any)
}

func (f *fakeLogger) Debug(string, map[string]any) {}

func (f *fakeLogger) Info(msg string, fields map[string]any) {
	if f.info != nil {
		f.info(msg, fields)
	}
}

func (f *fakeLogger) Warn(msg string, fields map[string]any) {
	if f.warn != nil {
		f.warn(msg, fields)
	}
}

func (f *fakeLogger) Error(string, map[string]any) {}

var _ port.Logger = (*fakeLogger)(nil)

// eventsFakes bundles one fake per internal_events.go dependency so tests
// can construct a full handler.Services in one call and still reach into
// any individual fake's recorded state.
type eventsFakes struct {
	processedEvents *fakeProcessedEventRepository
	recency         *fakeRecencyGuard
	delegation      *fakeDelegationReconciler
	tenantLifecycle *fakeTenantLifecycleReconciler
	userSafetyNet   *fakeUserSafetyNetReconciler
	oooAvailability *fakeOOOAvailabilityReconciler
	log             *fakeLogger
}

func newEventsFakes() *eventsFakes {
	return &eventsFakes{
		processedEvents: newFakeProcessedEventRepository(),
		recency:         newFakeRecencyGuard(),
		delegation:      &fakeDelegationReconciler{},
		tenantLifecycle: &fakeTenantLifecycleReconciler{},
		userSafetyNet:   &fakeUserSafetyNetReconciler{},
		oooAvailability: &fakeOOOAvailabilityReconciler{},
		log:             &fakeLogger{},
	}
}

// erroringRecencyGuard forces every method to return err — used to exercise
// a handler's recency-check-failure branch without the fake's normal
// in-memory bookkeeping getting in the way.
type erroringRecencyGuard struct {
	err error
}

func (e *erroringRecencyGuard) ShouldApply(context.Context, string, time.Time) (bool, error) {
	return false, e.err
}

func (e *erroringRecencyGuard) ShouldApplyUnlessOlder(context.Context, string, time.Time) (bool, error) {
	return false, e.err
}

func (e *erroringRecencyGuard) CheckAndCommit(context.Context, string, time.Time) (bool, error) {
	return false, e.err
}

func (e *erroringRecencyGuard) Commit(context.Context, string, time.Time) error { return e.err }

func (e *erroringRecencyGuard) WithLock(context.Context, string, func(context.Context) error) error {
	return e.err
}

var _ port.RecencyGuard = (*erroringRecencyGuard)(nil)

// erroringProcessedEventRepository lets a test force IsProcessed and/or
// MarkProcessed to fail independently, to exercise a handler's
// "proceed anyway"/"still return 200" fallback branches.
type erroringProcessedEventRepository struct {
	isProcessedErr error
	recordErr      error
}

func (e *erroringProcessedEventRepository) IsProcessed(context.Context, uuid.UUID, string) (bool, error) {
	return false, e.isProcessedErr
}

func (e *erroringProcessedEventRepository) MarkProcessed(context.Context, uuid.UUID, string) error {
	return e.recordErr
}

func (e *erroringProcessedEventRepository) Process(ctx context.Context, _ events.Envelope[json.RawMessage], _ string, apply func(context.Context) error) error {
	if e.isProcessedErr != nil {
		return e.isProcessedErr
	}
	if err := apply(ctx); err != nil {
		return err
	}
	return e.recordErr
}

func (e *erroringProcessedEventRepository) Prune(context.Context, time.Duration) (int64, error) {
	return 0, nil
}

var _ port.ProcessedEventRepository = (*erroringProcessedEventRepository)(nil)

// erroringCommitRecencyGuard delegates ShouldApply/CheckAndCommit to a real
// fakeRecencyGuard but always fails Commit — used to exercise a handler's
// "log and proceed" fallback when the post-Apply recency commit fails.
type erroringCommitRecencyGuard struct {
	*fakeRecencyGuard
}

func (e *erroringCommitRecencyGuard) Commit(context.Context, string, time.Time) error {
	return errors.New("recency commit failed")
}

var _ port.RecencyGuard = (*erroringCommitRecencyGuard)(nil)

func newEventsHandlerWithRecency(f *eventsFakes, recency port.RecencyGuard) *handler.Handler {
	return handler.New(handler.Services{
		ProcessedEvents: f.processedEvents,
		Recency:         recency,
		Delegation:      f.delegation,
		TenantLifecycle: f.tenantLifecycle,
		UserSafetyNet:   f.userSafetyNet,
		OOOAvailability: f.oooAvailability,
		Log:             f.log,
	})
}

func newEventsHandlerWithProcessedEvents(f *eventsFakes, processedEvents port.ProcessedEventRepository) *handler.Handler {
	return handler.New(handler.Services{
		ProcessedEvents: processedEvents,
		Recency:         f.recency,
		Delegation:      f.delegation,
		TenantLifecycle: f.tenantLifecycle,
		UserSafetyNet:   f.userSafetyNet,
		OOOAvailability: f.oooAvailability,
		Log:             f.log,
	})
}

func newEventsHandler(f *eventsFakes) *handler.Handler {
	return handler.New(handler.Services{
		ProcessedEvents: f.processedEvents,
		Recency:         f.recency,
		Delegation:      f.delegation,
		TenantLifecycle: f.tenantLifecycle,
		UserSafetyNet:   f.userSafetyNet,
		OOOAvailability: f.oooAvailability,
		Log:             f.log,
	})
}

func newHandler(tasks *fakeTaskService, eligibility *fakeEligibilityChecker) *handler.Handler {
	return handler.New(handler.Services{Tasks: tasks, Eligibility: eligibility})
}

func newHandlerWithCache(tasks *fakeTaskService, eligibility *fakeEligibilityChecker, cache *fakeCacheStore) *handler.Handler {
	return handler.New(handler.Services{Tasks: tasks, Eligibility: eligibility, Cache: cache, IdempotencyTTL: time.Hour})
}

func newInstanceHandler(instances *fakeInstanceService) *handler.Handler {
	return handler.New(handler.Services{Instances: instances})
}

func newInstanceHandlerWithCache(instances *fakeInstanceService, cache *fakeCacheStore) *handler.Handler {
	return handler.New(handler.Services{Instances: instances, Cache: cache, IdempotencyTTL: time.Hour})
}

func newDelegateHandler(wc *fakeWorkflowClient) *handler.Handler {
	return handler.New(handler.Services{WorkflowClient: wc})
}

func newDelegateHandlerWithCache(wc *fakeWorkflowClient, cache *fakeCacheStore) *handler.Handler {
	return handler.New(handler.Services{WorkflowClient: wc, Cache: cache, IdempotencyTTL: time.Hour})
}

func newDelegateHandlerWithCacheAndLog(wc *fakeWorkflowClient, cache port.CacheStore, log *fakeLogger) *handler.Handler {
	return handler.New(handler.Services{WorkflowClient: wc, Cache: cache, IdempotencyTTL: time.Hour, Log: log})
}

// newRouter rebuilds the /api/v1 route table router.go registers in
// production — kept in sync with it by hand, since RegisterRoutes no longer
// exists as a shared function to call directly (router.go inlines it).
func newRouter(h *handler.Handler) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.UseRawPath = true
	for _, mw := range gincommon.ProtectedMiddlewares(gincommon.Config{ServiceName: "workflow-execution-service", BuildVersion: "test", Domain: observability.Domain, Environment: "test"}) {
		r.Use(mw)
	}
	rg := r.Group("/api/v1")

	tasks := rg.Group("/tasks")
	tasks.GET("", h.ListTasks)
	tasks.GET("/:id", h.GetTask)
	tasks.POST("/:id/claim", h.Idempotent(h.ClaimTask))
	tasks.POST("/:id/complete", h.Idempotent(h.CompleteTask))
	tasks.POST("/:id/defer", h.Idempotent(h.DeferTask))
	tasks.POST("/:id/reassign", h.Idempotent(h.ReassignTask))

	rg.GET("/workflows/active-by-user", h.ListActiveByUser)
	rg.POST("/instances/:id/nodes/:node/override", h.Idempotent(h.OverrideNodeAssignee))
	rg.POST("/instances/:id/nodes/:node/complete", h.Idempotent(h.CompleteOutsideWait))
	rg.POST("/instances/:id/nodes/:node/boundaries/:boundary/fire", h.Idempotent(h.FireOutsideBoundary))

	instances := rg.Group("/instances")
	instances.POST("", h.Idempotent(h.StartInstance))
	instances.GET("", h.ListInstances)
	instances.GET("/:id", h.GetInstance)
	instances.GET("/:id/events", h.ListInstanceEvents)
	instances.POST("/:id/pause", h.Idempotent(h.PauseInstance))
	instances.POST("/:id/resume", h.Idempotent(h.ResumeInstance))
	instances.POST("/:id/cancel", h.Idempotent(h.CancelInstance))
	instances.POST("/:id/terminate", h.Idempotent(h.TerminateInstance))
	instances.POST("/:id/force-forward", h.Idempotent(h.ForceForwardInstance))
	instances.POST("/:id/force-back", h.Idempotent(h.ForceBackInstance))

	return r
}

// newInternalRouter builds a BARE router (no gincommon.ProtectedMiddlewares,
// no middleware.RequireSystemCaller) for the /internal group's routes —
// these callers carry no gateway identity, and the caller-identity guard is a
// separate middleware-package concern tested on its own. Kept in sync by
// hand with router.go's /internal route table, for the same reason newRouter
// is above.
func newInternalRouter(h *handler.Handler) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.UseRawPath = true
	rg := r.Group("/api/v1/internal")

	workflows := rg.Group("/workflows")
	workflows.POST("/reassign-delegate", h.Idempotent(h.ReassignDelegate))
	workflows.POST("/cancel-by-delegate", h.Idempotent(h.CancelByDelegate))
	workflows.GET("/delegate-impact", h.DelegateImpact)

	rg.POST("/events/delegation", h.HandleDelegationEvents)
	rg.POST("/events/user-profile", h.HandleUserProfileEvents)
	rg.POST("/events/tenant", h.HandleTenantEvents)
	rg.POST("/events/workflow-task", h.HandleWorkflowTaskEvents)

	connectorTasks := rg.Group("/connector-tasks")
	connectorTasks.POST("/:id/complete", h.CompleteConnectorTask)
	connectorTasks.POST("/:id/fail", h.FailConnectorTask)

	instances := rg.Group("/instances")
	instances.GET("", h.InternalListInstances)
	instances.GET("/:id", h.InternalGetInstance)
	instances.POST("/:id/pause", h.Idempotent(h.InternalPauseInstance))
	instances.POST("/:id/resume", h.Idempotent(h.InternalResumeInstance))
	instances.POST("/:id/cancel", h.Idempotent(h.InternalCancelInstance))
	instances.POST("/:id/base-date", h.Idempotent(h.InternalMoveBaseDate))
	instances.POST("/:id/nodes/:node/complete", h.Idempotent(h.InternalCompleteOutsideWait))
	instances.POST("/:id/nodes/:node/boundaries/:boundary/fire", h.Idempotent(h.InternalFireOutsideBoundary))

	rg.GET("/tasks", h.InternalListTasks)
	rg.GET("/tasks/:id", h.InternalGetTask)
	rg.POST("/tasks/:id/complete", h.Idempotent(h.InternalCompleteTask))

	return r
}

func newConnectorTaskHandler(tasks *fakeConnectorTaskService) *handler.Handler {
	return handler.New(handler.Services{ConnectorTasks: tasks})
}

// internalReq is like req() but WITHOUT gateway identity headers — these
// routes ignore x-tenant-id/x-user-id entirely.
func internalReq(method, path string, body any) *http.Request {
	var r io.Reader
	if body != nil {
		r = jsonBody(body)
	}
	httpReq := httptest.NewRequest(method, path, r)
	httpReq.Header.Set("Content-Type", "application/json")
	return httpReq
}

// req builds a request with the standard gateway identity headers. Extra
// headers (x-tenant-roles, x-departments) can be layered on by the caller
// for scope-specific tests.
func req(method, path string, body any) *http.Request {
	var r io.Reader
	if body != nil {
		r = jsonBody(body)
	}
	httpReq := httptest.NewRequest(method, path, r)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-tenant-id", testTenantID.String())
	httpReq.Header.Set("x-user-id", testUserID.String())
	return httpReq
}

func do(router *gin.Engine, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	router.ServeHTTP(w, r)
	return w
}

func jsonBody(v any) io.Reader {
	b, _ := json.Marshal(v)
	return bytes.NewReader(b)
}

func decodeJSON(t *testing.T, body *bytes.Buffer, v any) {
	t.Helper()
	if err := json.Unmarshal(body.Bytes(), v); err != nil {
		t.Fatalf("decode response body: %v", err)
	}
}
