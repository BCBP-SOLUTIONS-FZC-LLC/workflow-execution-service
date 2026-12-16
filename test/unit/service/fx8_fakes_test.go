package service_test

import (
	"context"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
)

func (r *fakeAssignmentRepo) ListByTaskAndUser(_ context.Context, _, taskID, userID uuid.UUID) ([]*domain.TaskAssignment, error) {
	var out []*domain.TaskAssignment
	for _, a := range r.byID {
		if a.TaskID == taskID && a.UserID == userID {
			out = append(out, a)
		}
	}
	return out, nil
}

func (r *fakeAssignmentRepo) ListByTask(_ context.Context, _, taskID uuid.UUID) ([]*domain.TaskAssignment, error) {
	if r.listByTaskErr != nil {
		return nil, r.listByTaskErr
	}
	var out []*domain.TaskAssignment
	for _, a := range r.byID {
		if a.TaskID == taskID {
			out = append(out, a)
		}
	}
	return out, nil
}
