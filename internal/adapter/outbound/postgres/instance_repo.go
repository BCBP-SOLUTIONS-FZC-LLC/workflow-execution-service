package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/postgres/db"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

var (
	_ port.InstanceRepository        = (*InstanceRepo)(nil)
	_ port.InstanceSubjectRepository = (*InstanceRepo)(nil)
)

type InstanceRepo struct {
	pool *pgcommon.Pool
}

func NewInstanceRepo(pool *pgcommon.Pool) *InstanceRepo {
	return &InstanceRepo{pool: pool}
}

func (r *InstanceRepo) Create(ctx context.Context, inst *domain.Instance) error {
	ctx = withTenantGUC(ctx, inst.TenantID)
	return exec(ctx, r.pool, func(dbtx db.DBTX) error {
		row, err := db.New(dbtx).CreateWorkflowInstance(ctx, db.CreateWorkflowInstanceParams{
			ID:                 inst.ID,
			TenantID:           inst.TenantID,
			WorkflowID:         inst.WorkflowID,
			WorkflowVersionID:  inst.WorkflowVersionID,
			SubjectID:          inst.SubjectID,
			BusinessKey:        inst.BusinessKey,
			TemporalWorkflowID: inst.TemporalWorkflowID,
			TemporalRunID:      toNullableText(inst.TemporalRunID),
			Status:             db.WorkflowInstanceStatus(inst.Status),
			CurrentNodeKeys:    inst.CurrentNodeKeys,
			ContextJson:        inst.ContextJSON,
			OverrideMap:        inst.OverrideMap,
			TaskQueue:          inst.TaskQueue,
			StartedByUserID:    inst.StartedByUserID,
			StartedAt:          toPgtypeTimestamptz(inst.StartedAt),
			BaseDate:           toPgtypeTimestamptz(inst.BaseDate),
			SubjectType: db.NullWorkflowSubjectType{
				WorkflowSubjectType: db.WorkflowSubjectType(inst.SubjectType), Valid: inst.SubjectType != "",
			},
		})
		if err != nil {
			return mapErr(err)
		}
		*inst = *instanceFromDB(row)
		return nil
	})
}

func (r *InstanceRepo) GetByID(ctx context.Context, tenantID, id uuid.UUID) (*domain.Instance, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var inst *domain.Instance
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		row, err := db.New(dbtx).GetWorkflowInstance(ctx, id)
		if err != nil {
			return mapErr(err)
		}
		inst = instanceFromDB(row)
		return nil
	})
	return inst, err
}

func (r *InstanceRepo) ListSubjects(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]port.InstanceSubject, error) {
	ctx = withTenantGUC(ctx, tenantID)
	subjects := make(map[uuid.UUID]port.InstanceSubject, len(ids))
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListInstanceSubjects(ctx, db.ListInstanceSubjectsParams{TenantID: tenantID, Column2: ids})
		if err != nil {
			return mapErr(err)
		}
		for _, row := range rows {
			subjects[row.ID] = port.InstanceSubject{SubjectID: row.SubjectID, BusinessKey: row.BusinessKey}
		}
		return nil
	})
	return subjects, err
}

func (r *InstanceRepo) GetLiveByBusinessKey(ctx context.Context, tenantID uuid.UUID, subjectID, businessKey string) (*domain.Instance, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var inst *domain.Instance
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		row, err := db.New(dbtx).GetLiveWorkflowInstanceByBusinessKey(ctx, db.GetLiveWorkflowInstanceByBusinessKeyParams{
			TenantID: tenantID, SubjectID: subjectID, BusinessKey: businessKey,
		})
		if err != nil {
			return mapErr(err)
		}
		inst = instanceFromDB(row)
		return nil
	})
	return inst, err
}

func (r *InstanceRepo) RecordRunID(ctx context.Context, tenantID, id uuid.UUID, runID string) error {
	ctx = withTenantGUC(ctx, tenantID)
	return exec(ctx, r.pool, func(dbtx db.DBTX) error {
		n, err := db.New(dbtx).SetWorkflowInstanceRunID(ctx, db.SetWorkflowInstanceRunIDParams{
			ID: id, TemporalRunID: toNullableText(runID),
		})
		if err != nil {
			return mapErr(err)
		}
		if n == 0 {
			return domain.ErrNotFound
		}
		return nil
	})
}

func (r *InstanceRepo) UpdateStatus(
	ctx context.Context,
	tenantID, id uuid.UUID,
	status domain.InstanceStatus,
	recordVersion int64,
) (*domain.Instance, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var inst *domain.Instance
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		q := db.New(dbtx)
		row, err := q.UpdateWorkflowInstanceStatus(ctx, db.UpdateWorkflowInstanceStatusParams{
			ID:            id,
			Status:        db.WorkflowInstanceStatus(status),
			RecordVersion: recordVersion,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			_, probeErr := q.GetWorkflowInstance(ctx, id)
			return notFoundOrVersionConflict(probeErr)
		}
		if err != nil {
			return mapErr(err)
		}
		inst = instanceFromDB(row)
		return nil
	})
	return inst, err
}

func (r *InstanceRepo) ListByTenant(
	ctx context.Context,
	tenantID uuid.UUID,
	filter port.InstanceListFilter,
	page port.PageRequest,
) ([]*domain.Instance, *port.Cursor, error) {
	ctx = withTenantGUC(ctx, tenantID)
	limit := clampLimit(page.Limit)

	params := db.ListWorkflowInstancesByTenantParams{
		TenantID: tenantID,
		Limit:    pageLimit(limit),
	}
	if filter.Status != nil {
		params.Status = db.NullWorkflowInstanceStatus{WorkflowInstanceStatus: db.WorkflowInstanceStatus(*filter.Status), Valid: true}
	}
	params.Statuses = make([]string, len(filter.Statuses))
	for i, s := range filter.Statuses {
		params.Statuses[i] = string(s)
	}
	params.InstanceID = toPgtypeUUID(filter.InstanceID)
	params.SubjectID = toPgtypeTextPtr(filter.SubjectID)
	params.BusinessKey = toPgtypeTextPtr(filter.BusinessKey)
	if filter.WorkflowVersionID != nil {
		params.WorkflowVersionID = toPgtypeUUID(filter.WorkflowVersionID)
	}
	if filter.StartedAfter != nil {
		params.StartedAfter = toPgtypeTimestamptz(filter.StartedAfter)
	}
	if filter.StartedBefore != nil {
		params.StartedBefore = toPgtypeTimestamptz(filter.StartedBefore)
	}
	if filter.Scope != nil {
		params.EnforceScope = true
		params.ScopeDepartmentIds = filter.Scope.DepartmentIDs
		params.ScopeCallerUserID = filter.Scope.CallerUserID
		params.ScopeTenderInstances = filter.Scope.TenderInstances
	}
	if page.After != nil {
		params.CursorCreatedAt = toPgtypeTimestamptz(&page.After.CreatedAt)
		params.CursorID = toPgtypeUUID(&page.After.ID)
	}

	var instances []*domain.Instance
	var next *port.Cursor
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListWorkflowInstancesByTenant(ctx, params)
		if err != nil {
			return mapErr(err)
		}
		trimmed, cursor := paginate(rows, limit, func(row db.WorkflowInstance) (time.Time, uuid.UUID) {
			return row.CreatedAt, row.ID
		})
		next = cursor
		instances = make([]*domain.Instance, len(trimmed))
		for i, row := range trimmed {
			instances[i] = instanceFromDB(row)
		}
		return nil
	})
	return instances, next, err
}

func (r *InstanceRepo) CountActiveByWorkflow(ctx context.Context, tenantID, workflowID uuid.UUID) (int64, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var count int64
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		var err error
		count, err = db.New(dbtx).CountActiveInstancesByWorkflow(ctx, db.CountActiveInstancesByWorkflowParams{
			TenantID: tenantID, WorkflowID: workflowID,
		})
		if err != nil {
			return mapErr(err)
		}
		return nil
	})
	return count, err
}

func (r *InstanceRepo) UpdateCurrentNodeKeys(
	ctx context.Context,
	tenantID, id uuid.UUID,
	currentNodeKeys []string,
	recordVersion int64,
) (*domain.Instance, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var inst *domain.Instance
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		q := db.New(dbtx)
		row, err := q.UpdateWorkflowInstanceCurrentNodeKeys(ctx, db.UpdateWorkflowInstanceCurrentNodeKeysParams{
			ID:              id,
			CurrentNodeKeys: currentNodeKeys,
			RecordVersion:   recordVersion,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			_, probeErr := q.GetWorkflowInstance(ctx, id)
			return notFoundOrVersionConflict(probeErr)
		}
		if err != nil {
			return mapErr(err)
		}
		inst = instanceFromDB(row)
		return nil
	})
	return inst, err
}

func (r *InstanceRepo) UpdateBaseDate(
	ctx context.Context,
	tenantID, id uuid.UUID,
	baseDate time.Time,
	recordVersion int64,
) (*domain.Instance, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var inst *domain.Instance
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		q := db.New(dbtx)
		row, err := q.UpdateWorkflowInstanceBaseDate(ctx, db.UpdateWorkflowInstanceBaseDateParams{
			ID:            id,
			BaseDate:      toPgtypeTimestamptz(&baseDate),
			RecordVersion: recordVersion,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			_, probeErr := q.GetWorkflowInstance(ctx, id)
			return notFoundOrVersionConflict(probeErr)
		}
		if err != nil {
			return mapErr(err)
		}
		inst = instanceFromDB(row)
		return nil
	})
	return inst, err
}
