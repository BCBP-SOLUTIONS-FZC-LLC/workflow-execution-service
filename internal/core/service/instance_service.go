package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"reflect"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

var _ port.InstanceService = (*InstanceService)(nil)

const compiledPlanCacheTTL = time.Hour

func compiledPlanCacheKey(tenantID, versionID uuid.UUID) string {
	return "compiled_plan:" + tenantID.String() + ":" + versionID.String()
}

type InstanceService struct {
	Instances   port.InstanceRepository
	Tasks       port.TaskRepository
	Assignments port.TaskAssignmentRepository
	Outbox      port.OutboxRepository
	Transactor  port.Transactor
	Temporal    port.TemporalClient
	Definitions port.DefinitionServiceClient
	Eligibility port.EligibilityChecker
	Queues      port.ActiveTaskQueueRepository
	Grants      port.FeatureGrants
	Gate        port.TenantGate
	Validator   port.EventValidator
	Cache       port.CacheStore
	Log         port.Logger
}

func (s *InstanceService) logger() port.Logger {
	if s.Log != nil {
		return s.Log
	}
	return noopLogger{}
}

func (s *InstanceService) fetchCompiledWorkflow(ctx context.Context, tenantID, versionID uuid.UUID) (*port.CompiledWorkflow, error) {
	compiled, err := cachedCompiledWorkflow(ctx, s.Cache, s.Definitions, s.logger(), tenantID, versionID)
	if err != nil {
		s.logger().Warn("compiled-plan read from Definitions failed", map[string]any{"error": err.Error()})
	}
	return compiled, err
}

func (s *InstanceService) readCompiledWorkflow(ctx context.Context, tenantID, versionID uuid.UUID) (*port.CompiledWorkflow, error) {
	compiled, err := liveCompiledWorkflow(ctx, s.Cache, s.Definitions, s.logger(), tenantID, versionID)
	if err != nil {
		s.logger().Warn("compiled-plan read from Definitions failed", map[string]any{"error": err.Error()})
	}
	return compiled, err
}

func (s *InstanceService) Start(ctx context.Context, in port.StartInstanceInput) (*port.Instance, error) {
	in.BaseDate = storedPrecision(in.BaseDate)
	in.ContextJSON = nullContextAsEmptyObject(in.ContextJSON)
	if existing, err := s.matchingStart(ctx, in); err != nil {
		return nil, err
	} else if existing != nil {
		return s.resumeStart(ctx, existing)
	}
	if err := s.allowStart(ctx, in.TenantID); err != nil {
		return nil, err
	}
	compiled, err := s.readCompiledWorkflow(ctx, in.TenantID, in.WorkflowVersionID)
	if errors.Is(err, port.ErrDefinitionNotFound) {
		return nil, port.ErrVersionNotFound
	}
	if err != nil {
		return nil, err
	}
	if compiled.Status != "PUBLISHED" {
		return nil, port.ErrVersionNotPublished
	}
	if !compiled.IsValid {
		return nil, port.ErrVersionInvalid
	}

	mainPlan, err := decodeMainPlan(s.logger(), compiled.CompiledPlanJSON)
	if err != nil {
		return nil, err
	}

	if err := validateOverrideMap(mainPlan, in.OverrideMap); err != nil {
		return nil, err
	}

	if err := s.validateAssigneeEligibility(ctx, in.TenantID, mainPlan, in.OverrideMap); err != nil {
		return nil, err
	}

	overrideMapJSON, err := json.Marshal(overrideMapToStrings(in.OverrideMap))
	if err != nil {
		return nil, fmt.Errorf("marshal override_map: %w", err)
	}

	taskQueue, err := s.resolveTaskQueue(ctx, in.TenantID, mainPlan.TaskQueue)
	if err != nil {
		return nil, err
	}

	instanceID := uuid.New()
	temporalWorkflowID := temporalWorkflowIDFor(in.TenantID, instanceID)
	startedAt := time.Now().UTC()
	inst := &domain.Instance{
		ID:                 instanceID,
		TenantID:           in.TenantID,
		WorkflowID:         compiled.WorkflowID,
		WorkflowVersionID:  in.WorkflowVersionID,
		SubjectID:          in.SubjectID,
		SubjectType:        domain.SubjectType(in.SubjectType),
		BusinessKey:        in.BusinessKey,
		TemporalWorkflowID: temporalWorkflowID,
		Status:             domain.InstanceStatusRunning,
		CurrentNodeKeys:    []string{},
		ContextJSON:        in.ContextJSON,
		OverrideMap:        overrideMapJSON,
		TaskQueue:          taskQueue,
		StartedByUserID:    in.StartedByUserID,
		StartedAt:          &startedAt,
		BaseDate:           in.BaseDate,
	}

	txErr := s.Transactor.RunInTx(withTenantGUC(ctx, in.TenantID), func(ctx context.Context) error {
		if err := s.Instances.Create(ctx, inst); err != nil {
			return wrapInstanceErr(err)
		}
		sink := instanceEventSink{Outbox: s.Outbox, Validator: s.Validator}
		return sink.enqueueInstanceEvent(ctx, in.TenantID.String(), domain.EventWorkflowInstanceStarted, inst.ID.String(),
			in.StartedByUserID.String(), domain.NewWorkflowInstanceStartedPayload(domain.CommonCoreOf(inst), in.StartedByUserID))
	})
	if txErr != nil {
		if errors.Is(txErr, port.ErrDuplicateBusinessKey) {
			existing, err := s.matchingStart(ctx, in)
			if err != nil {
				return nil, err
			}
			if existing == nil {
				return nil, port.ErrDuplicateBusinessKey
			}
			return s.resumeStart(ctx, existing)
		}
		return nil, txErr
	}

	return s.launchWorkflow(ctx, inst)
}

// temporalWorkflowIDFor names the Temporal execution of one instance. It is built from the
// instance id, never from the subject and business key, so a reused key starts its own execution
// and opaque text that happens to join alike cannot share one.
func temporalWorkflowIDFor(tenantID, instanceID uuid.UUID) string {
	return "tenant:" + tenantID.String() + ":instance:" + instanceID.String()
}

func (s *InstanceService) matchingStart(ctx context.Context, in port.StartInstanceInput) (*domain.Instance, error) {
	existing, err := s.Instances.GetLiveByBusinessKey(ctx, in.TenantID, in.SubjectID, in.BusinessKey)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, nil
		}
		return nil, wrapInstanceErr(err)
	}
	if !existing.Status.IsLive() ||
		existing.WorkflowVersionID != in.WorkflowVersionID ||
		existing.StartedByUserID != in.StartedByUserID ||
		existing.SubjectType != domain.SubjectType(in.SubjectType) ||
		!sameBaseDate(existing.BaseDate, in.BaseDate) {
		return nil, nil
	}
	if _, ok := decodeContext(existing.ContextJSON); !ok {
		return nil, s.unreadableStart(existing, "context_json", errStoredContextNotJSON)
	}
	if !sameContext(existing.ContextJSON, in.ContextJSON) {
		return nil, nil
	}
	same, err := sameOverrideMap(existing.OverrideMap, in.OverrideMap)
	if err != nil {
		return nil, s.unreadableStart(existing, "override_map", err)
	}
	if !same {
		return nil, nil
	}
	return existing, nil
}

var errStoredContextNotJSON = errors.New("not valid JSON")

// storedPrecision cuts a base date to the microseconds Postgres keeps, so a repeated start and a
// retried move compare equal to the stored value.
func storedPrecision(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cut := t.Truncate(time.Microsecond)
	return &cut
}

func sameBaseDate(stored, requested *time.Time) bool {
	if stored == nil || requested == nil {
		return stored == requested
	}
	return stored.Equal(*requested)
}

func (s *InstanceService) unreadableStart(inst *domain.Instance, field string, cause error) error {
	s.logger().Error("the stored "+field+" of an instance cannot be read", map[string]any{
		"instance_id": inst.ID, "tenant_id": inst.TenantID, "business_key": inst.BusinessKey, "error": cause.Error(),
	})
	return fmt.Errorf("decode %s of instance %s: %w", field, inst.ID, cause)
}

func (s *InstanceService) resumeStart(ctx context.Context, existing *domain.Instance) (*port.Instance, error) {
	if existing.TemporalRunID != "" {
		return toPortInstance(existing), nil
	}
	if err := s.allowStart(ctx, existing.TenantID); err != nil {
		return nil, err
	}
	return s.launchWorkflow(ctx, existing)
}

func (s *InstanceService) allowStart(ctx context.Context, tenantID uuid.UUID) error {
	if s.Gate == nil {
		return nil
	}
	return s.Gate.Allow(ctx, tenantID)
}

func nullContextAsEmptyObject(raw []byte) []byte {
	if string(bytes.TrimSpace(raw)) == "null" {
		return []byte("{}")
	}
	return raw
}

func sameContext(stored, requested []byte) bool {
	a, okA := decodeContext(stored)
	b, okB := decodeContext(requested)
	return okA && okB && sameJSONValue(a, b)
}

func sameJSONValue(a, b any) bool {
	switch x := a.(type) {
	case json.Number:
		y, ok := b.(json.Number)
		return ok && sameNumber(x, y)
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if w, found := y[k]; !found || !sameJSONValue(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		return ok && slices.EqualFunc(x, y, sameJSONValue)
	default:
		return reflect.DeepEqual(a, b)
	}
}

func sameNumber(a, b json.Number) bool {
	x, okX := new(big.Rat).SetString(string(a))
	y, okY := new(big.Rat).SetString(string(b))
	if !okX || !okY {
		return a == b
	}
	return x.Cmp(y) == 0
}

func decodeContext(raw []byte) (any, bool) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, true
	}
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, false
	}
	if v == nil {
		return map[string]any{}, true
	}
	return v, true
}

func sameOverrideMap(stored []byte, requested map[string]uuid.UUID) (bool, error) {
	var have map[string]string
	if len(stored) > 0 {
		if err := json.Unmarshal(stored, &have); err != nil {
			return false, fmt.Errorf("not a JSON object of strings: %w", err)
		}
	}
	want := overrideMapToStrings(requested)
	if len(have) != len(want) {
		return false, nil
	}
	for k, v := range want {
		if have[k] != v {
			return false, nil
		}
	}
	return true, nil
}

func (s *InstanceService) launchWorkflow(ctx context.Context, inst *domain.Instance) (*port.Instance, error) {
	var overrides map[string]string
	if len(inst.OverrideMap) > 0 {
		if err := json.Unmarshal(inst.OverrideMap, &overrides); err != nil {
			return nil, s.unreadableStart(inst, "override_map", err)
		}
	}
	out, err := s.startWorkflowWithRetry(ctx, port.StartWorkflowInput{
		TemporalWorkflowID: inst.TemporalWorkflowID,
		TaskQueue:          inst.TaskQueue,
		TenantID:           inst.TenantID,
		InstanceID:         inst.ID,
		WorkflowVersionID:  inst.WorkflowVersionID,
		ContextJSON:        string(inst.ContextJSON),
		OverrideMap:        overrides,
		BaseDate:           inst.BaseDate,
	})
	if err != nil {
		s.logger().Error("StartWorkflow failed after workflow_instance was committed", map[string]any{
			"instance_id": inst.ID, "tenant_id": inst.TenantID, "business_key": inst.BusinessKey, "error": err.Error(),
		})
		return nil, fmt.Errorf("start workflow: %w", err)
	}
	if out.TemporalRunID != "" {
		inst.TemporalRunID = out.TemporalRunID
		if err := s.Instances.RecordRunID(ctx, inst.TenantID, inst.ID, out.TemporalRunID); err != nil {
			s.logger().Warn("could not record the run id of a workflow that started", map[string]any{
				"instance_id": inst.ID, "tenant_id": inst.TenantID, "error": err.Error(),
			})
		}
	}
	return s.afterWorkflowStarted(ctx, inst.TenantID, inst), nil
}

func (s *InstanceService) afterWorkflowStarted(ctx context.Context, tenantID uuid.UUID, inst *domain.Instance) *port.Instance {
	current, err := s.Instances.GetByID(ctx, tenantID, inst.ID)
	if err != nil {
		s.logger().Warn("could not re-read an instance whose workflow just started", map[string]any{
			"instance_id": inst.ID, "tenant_id": tenantID, "error": err.Error(),
		})
		return toPortInstance(inst)
	}
	if current.Status == domain.InstanceStatusTerminated {
		if err := s.Temporal.TerminateWorkflow(ctx, inst.TemporalWorkflowID, inst.TemporalRunID, "terminated while starting"); err != nil {
			s.logger().Error("TerminateWorkflow failed for an instance terminated while its workflow was starting", map[string]any{
				"instance_id": inst.ID, "tenant_id": tenantID, "error": err.Error(),
			})
		}
	}
	answer := toPortInstance(current)
	if answer.TemporalRunID == "" {
		answer.TemporalRunID = inst.TemporalRunID
	}
	return answer
}

const startWorkflowMaxAttempts = 3

func (s *InstanceService) startWorkflowWithRetry(ctx context.Context, in port.StartWorkflowInput) (port.StartWorkflowOutput, error) {
	var lastErr error
	for attempt := 1; attempt <= startWorkflowMaxAttempts; attempt++ {
		out, err := s.Temporal.StartWorkflow(ctx, in)
		if err == nil {
			return out, nil
		}
		lastErr = err
		if attempt < startWorkflowMaxAttempts {
			select {
			case <-ctx.Done():
				return port.StartWorkflowOutput{}, fmt.Errorf("start workflow retry: %w", ctx.Err())
			case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
			}
		}
	}
	return port.StartWorkflowOutput{}, lastErr
}

func (s *InstanceService) resolveTaskQueue(ctx context.Context, tenantID uuid.UUID, planQueue string) (string, error) {
	if s.Queues == nil {
		return "", errors.New("the tenant task queue registry is not configured")
	}
	if s.Grants != nil {
		granted, err := s.Grants.HasFeature(ctx, tenantID, domain.FeatureDedicatedWorkflowQueue)
		if err == nil {
			return s.queueForGrant(ctx, tenantID, planQueue, granted)
		}
		s.logger().Warn("dedicated_workflow_queue grant not readable, deciding the task queue from the registry", map[string]any{
			"tenant_id": tenantID.String(), "error": err.Error(),
		})
	}
	return s.queueFromRegistry(ctx, tenantID, planQueue)
}

// queueForGrant follows the grant and keeps the registry in agreement with it,
// so that if the grant later cannot be read the registry gives the same answer.
// A granted tenant whose queue is not registered yet starts on the plan queue:
// workers learn of a new queue only on their topology interval, so a start on
// it would wait with no poller. The queue is registered for the next start.
func (s *InstanceService) queueForGrant(ctx context.Context, tenantID uuid.UUID, planQueue string, granted bool) (string, error) {
	name := domain.TenantTaskQueueName(tenantID)
	queue, err := s.Queues.GetByQueueName(ctx, name)
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return "", fmt.Errorf("look up the tenant task queue: %w", err)
	}
	found := err == nil

	if !granted {
		if found && queue.Routable {
			if err := s.Queues.StopRouting(ctx, name); err != nil {
				s.logger().Warn("could not stop routing to the tenant task queue after the grant read false", map[string]any{
					"tenant_id": tenantID.String(), "queue": name, "error": err.Error(),
				})
			}
		}
		return planQueue, nil
	}
	if found && queue.Routable {
		return name, nil
	}
	if _, err := s.Queues.Register(ctx, tenantID, name); err != nil {
		return "", fmt.Errorf("register the tenant task queue: %w", err)
	}
	if found {
		return name, nil
	}
	return planQueue, nil
}

func (s *InstanceService) queueFromRegistry(ctx context.Context, tenantID uuid.UUID, planQueue string) (string, error) {
	name := domain.TenantTaskQueueName(tenantID)
	queue, err := s.Queues.GetByQueueName(ctx, name)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return planQueue, nil
		}
		return "", fmt.Errorf("look up the tenant task queue: %w", err)
	}
	if !queue.Routable {
		return planQueue, nil
	}
	return name, nil
}
