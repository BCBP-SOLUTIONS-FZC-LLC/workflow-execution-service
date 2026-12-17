package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/adapter/outbound/postgres/db"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

var _ port.TaskAssignmentRepository = (*TaskAssignmentRepo)(nil)

type TaskAssignmentRepo struct {
	pool *pgcommon.Pool
}

func NewTaskAssignmentRepo(pool *pgcommon.Pool) *TaskAssignmentRepo {
	return &TaskAssignmentRepo{pool: pool}
}

func (r *TaskAssignmentRepo) Create(ctx context.Context, a *domain.TaskAssignment) error {
	ctx = withTenantGUC(ctx, a.TenantID)
	assignedAt := a.AssignedAt
	if assignedAt == nil {
		now := time.Now().UTC()
		assignedAt = &now
	}
	return exec(ctx, r.pool, func(dbtx db.DBTX) error {
		row, err := db.New(dbtx).CreateWorkflowTaskAssignment(ctx, db.CreateWorkflowTaskAssignmentParams{
			ID:         a.ID,
			TenantID:   a.TenantID,
			TaskID:     a.TaskID,
			UserID:     a.UserID,
			AssignedBy: toPgtypeUUID(a.AssignedBy),
			Reason:     toNullableText(a.Reason),
			IsLead:     a.IsLead,
			AssignedAt: toPgtypeTimestamptz(assignedAt),
		})
		if err != nil {
			return mapErr(err)
		}
		*a = *taskAssignmentFromDB(row)
		return nil
	})
}

func (r *TaskAssignmentRepo) GetByID(ctx context.Context, tenantID, id uuid.UUID) (*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignment *domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		row, err := db.New(dbtx).GetWorkflowTaskAssignment(ctx, id)
		if err != nil {
			return mapErr(err)
		}
		assignment = taskAssignmentFromDB(row)
		return nil
	})
	return assignment, err
}

func (r *TaskAssignmentRepo) ListActiveByTask(
	ctx context.Context,
	tenantID, taskID uuid.UUID,
) ([]*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignments []*domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListActiveAssignmentsByTask(ctx, taskID)
		if err != nil {
			return mapErr(err)
		}
		assignments = make([]*domain.TaskAssignment, len(rows))
		for i, row := range rows {
			assignments[i] = taskAssignmentFromDB(row)
		}
		return nil
	})
	return assignments, err
}

func (r *TaskAssignmentRepo) ListByTask(
	ctx context.Context,
	tenantID, taskID uuid.UUID,
) ([]*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignments []*domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListAssignmentsByTask(ctx, db.ListAssignmentsByTaskParams{
			TenantID: tenantID,
			TaskID:   taskID,
		})
		if err != nil {
			return mapErr(err)
		}
		assignments = make([]*domain.TaskAssignment, len(rows))
		for i, row := range rows {
			assignments[i] = taskAssignmentFromDB(row)
		}
		return nil
	})
	return assignments, err
}

func (r *TaskAssignmentRepo) ListByTaskAndUser(
	ctx context.Context,
	tenantID, taskID, userID uuid.UUID,
) ([]*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignments []*domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListAssignmentsByTaskAndUser(ctx, db.ListAssignmentsByTaskAndUserParams{
			TenantID: tenantID,
			TaskID:   taskID,
			UserID:   userID,
		})
		if err != nil {
			return mapErr(err)
		}
		assignments = make([]*domain.TaskAssignment, len(rows))
		for i, row := range rows {
			assignments[i] = taskAssignmentFromDB(row)
		}
		return nil
	})
	return assignments, err
}

func (r *TaskAssignmentRepo) ListActiveByUser(
	ctx context.Context,
	tenantID, userID uuid.UUID,
) ([]*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignments []*domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListActiveAssignmentsByUser(ctx, db.ListActiveAssignmentsByUserParams{
			TenantID: tenantID,
			UserID:   userID,
		})
		if err != nil {
			return mapErr(err)
		}
		assignments = make([]*domain.TaskAssignment, len(rows))
		for i, row := range rows {
			assignments[i] = taskAssignmentFromDB(row)
		}
		return nil
	})
	return assignments, err
}

func (r *TaskAssignmentRepo) ListActiveByReasonTag(
	ctx context.Context,
	tenantID uuid.UUID,
	tag string,
) ([]*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignments []*domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListActiveAssignmentsByReasonTag(ctx, db.ListActiveAssignmentsByReasonTagParams{
			TenantID: tenantID,
			Tag:      tag,
		})
		if err != nil {
			return mapErr(err)
		}
		assignments = make([]*domain.TaskAssignment, len(rows))
		for i, row := range rows {
			assignments[i] = taskAssignmentFromDB(row)
		}
		return nil
	})
	return assignments, err
}

func (r *TaskAssignmentRepo) CountActiveByTasks(ctx context.Context, tenantID uuid.UUID, taskIDs []uuid.UUID) (map[uuid.UUID]int, error) {
	counts := make(map[uuid.UUID]int, len(taskIDs))
	if len(taskIDs) == 0 {
		return counts, nil
	}
	ctx = withTenantGUC(ctx, tenantID)
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).CountActiveAssignmentsByTasks(ctx, db.CountActiveAssignmentsByTasksParams{TenantID: tenantID, TaskIds: taskIDs})
		if err != nil {
			return mapErr(err)
		}
		for _, row := range rows {
			counts[row.TaskID] = int(row.AssigneeCount)
		}
		return nil
	})
	return counts, err
}

func (r *TaskAssignmentRepo) ListActiveByTasks(ctx context.Context, tenantID uuid.UUID, taskIDs []uuid.UUID) (map[uuid.UUID][]*domain.TaskAssignment, error) {
	assignments := make(map[uuid.UUID][]*domain.TaskAssignment, len(taskIDs))
	if len(taskIDs) == 0 {
		return assignments, nil
	}
	ctx = withTenantGUC(ctx, tenantID)
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListActiveAssignmentsByTasks(ctx, db.ListActiveAssignmentsByTasksParams{TenantID: tenantID, TaskIds: taskIDs})
		if err != nil {
			return mapErr(err)
		}
		for _, row := range rows {
			assignments[row.TaskID] = append(assignments[row.TaskID], taskAssignmentFromDB(row))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return assignments, nil
}

func (r *TaskAssignmentRepo) ListActiveByUserPaginated(
	ctx context.Context,
	tenantID, userID uuid.UUID,
	page port.PageRequest,
) ([]port.ActiveUserTaskRow, *port.Cursor, error) {
	ctx = withTenantGUC(ctx, tenantID)
	limit := clampLimit(page.Limit)

	params := db.ListActiveTasksByUserParams{
		TenantID: tenantID,
		UserID:   userID,
		Limit:    pageLimit(limit),
	}
	if page.After != nil {
		params.CursorCreatedAt = toPgtypeTimestamptz(&page.After.CreatedAt)
		params.CursorID = toPgtypeUUID(&page.After.ID)
	}

	var out []port.ActiveUserTaskRow
	var next *port.Cursor
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).ListActiveTasksByUser(ctx, params)
		if err != nil {
			return mapErr(err)
		}
		trimmed, cursor := paginate(rows, limit, func(row db.ListActiveTasksByUserRow) (time.Time, uuid.UUID) {
			return row.CreatedAt, row.TaskID
		})
		next = cursor
		out = make([]port.ActiveUserTaskRow, len(trimmed))
		for i, row := range trimmed {
			out[i] = port.ActiveUserTaskRow{
				TaskID:             row.TaskID,
				WorkflowInstanceID: row.WorkflowInstanceID,
				NodeKey:            row.NodeKey,
				UserID:             row.UserID,
				DepartmentID:       row.DepartmentID,
				Status:             domain.TaskStatus(row.Status),
				RecordVersion:      row.RecordVersion,
				CreatedAt:          row.CreatedAt,
			}
		}
		return nil
	})
	return out, next, err
}

func (r *TaskAssignmentRepo) VacateAllActiveByUser(ctx context.Context, tenantID, userID uuid.UUID) ([]*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignments []*domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		rows, err := db.New(dbtx).VacateAllActiveAssignmentsByUser(ctx, db.VacateAllActiveAssignmentsByUserParams{
			TenantID: tenantID, UserID: userID,
		})
		if err != nil {
			return mapErr(err)
		}
		assignments = make([]*domain.TaskAssignment, len(rows))
		for i, row := range rows {
			assignments[i] = taskAssignmentFromDB(row)
		}
		return nil
	})
	return assignments, err
}

func (r *TaskAssignmentRepo) Vacate(ctx context.Context, tenantID, id uuid.UUID) (*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignment *domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		row, err := db.New(dbtx).VacateWorkflowTaskAssignment(ctx, id)
		if err != nil {
			return mapErr(err)
		}
		assignment = taskAssignmentFromDB(row)
		return nil
	})
	return assignment, err
}

func (r *TaskAssignmentRepo) VacateActive(ctx context.Context, tenantID, id uuid.UUID) (*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignment *domain.TaskAssignment
	err := exec(ctx, r.pool, func(dbtx db.DBTX) error {
		row, err := db.New(dbtx).VacateActiveWorkflowTaskAssignment(ctx, id)
		if err != nil {
			return mapErr(err)
		}
		assignment = taskAssignmentFromDB(row)
		return nil
	})
	return assignment, err
}

func (r *TaskAssignmentRepo) Complete(
	ctx context.Context,
	tenantID, id uuid.UUID,
	resultJSON json.RawMessage,
	taskRecordVersion int64,
) (*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignment *domain.TaskAssignment
	err := execTx(ctx, r.pool, func(dbtx db.DBTX) error {
		q := db.New(dbtx)
		current, err := q.GetWorkflowTaskAssignment(ctx, id)
		if err != nil {
			return mapErr(err)
		}
		// The task row is locked before any assignment row, so two assignees completing at once
		// queue on the task and the later one loses on the version instead of deadlocking.
		if err := bumpTaskRecordVersion(ctx, q, current.TaskID, taskRecordVersion); err != nil {
			return err
		}
		row, err := q.CompleteWorkflowTaskAssignment(ctx, db.CompleteWorkflowTaskAssignmentParams{
			ID:         id,
			ResultJson: resultJSON,
		})
		if err != nil {
			return mapErr(err)
		}
		assignment = taskAssignmentFromDB(row)
		return nil
	})
	return assignment, err
}

func (r *TaskAssignmentRepo) SetLead(ctx context.Context, tenantID, taskID, id uuid.UUID, taskRecordVersion int64) (*domain.TaskAssignment, error) {
	return r.moveLead(ctx, tenantID, taskID, id, taskRecordVersion, func(q *db.Queries, ctx context.Context) (db.WorkflowTaskAssignment, error) {
		return q.SetTaskAssignmentLead(ctx, db.SetTaskAssignmentLeadParams{ID: id, TaskID: taskID})
	})
}

func (r *TaskAssignmentRepo) ClaimLead(ctx context.Context, tenantID, taskID, id uuid.UUID, taskRecordVersion int64) (*domain.TaskAssignment, error) {
	return r.moveLead(ctx, tenantID, taskID, id, taskRecordVersion, func(q *db.Queries, ctx context.Context) (db.WorkflowTaskAssignment, error) {
		return q.ClaimTaskAssignmentLead(ctx, db.ClaimTaskAssignmentLeadParams{ID: id, TaskID: taskID})
	})
}

func (r *TaskAssignmentRepo) moveLead(
	ctx context.Context,
	tenantID, taskID, id uuid.UUID,
	taskRecordVersion int64,
	promote func(*db.Queries, context.Context) (db.WorkflowTaskAssignment, error),
) (*domain.TaskAssignment, error) {
	ctx = withTenantGUC(ctx, tenantID)
	var assignment *domain.TaskAssignment
	err := execTx(ctx, r.pool, func(dbtx db.DBTX) error {
		q := db.New(dbtx)
		if err := bumpTaskRecordVersion(ctx, q, taskID, taskRecordVersion); err != nil {
			return err
		}
		if err := q.ClearOtherTaskAssignmentLeads(ctx, db.ClearOtherTaskAssignmentLeadsParams{
			TaskID: taskID,
			ID:     id,
		}); err != nil {
			return mapErr(err)
		}
		row, err := promote(q, ctx)
		if err != nil {
			return mapErr(err)
		}
		assignment = taskAssignmentFromDB(row)
		return nil
	})
	return assignment, err
}

func bumpTaskRecordVersion(ctx context.Context, q *db.Queries, taskID uuid.UUID, recordVersion int64) error {
	_, err := q.BumpWorkflowTaskRecordVersion(ctx, db.BumpWorkflowTaskRecordVersionParams{
		ID:            taskID,
		RecordVersion: recordVersion,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		_, probeErr := q.GetWorkflowTask(ctx, taskID)
		return notFoundOrVersionConflict(probeErr)
	}
	if err != nil {
		return mapErr(err)
	}
	return nil
}
