package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

const (
	taskTypeUser    = "userTask"
	taskTypeService = "serviceTask"
)

func taskTypeOf(task *domain.Task) string {
	if task.ConnectorType != nil && *task.ConnectorType != "" {
		return taskTypeService
	}
	return taskTypeUser
}

// toPortTasksWithAssignments maps a page of tasks and fills each one's active assignments with one query.
func toPortTasksWithAssignments(ctx context.Context, repo port.TaskAssignmentRepository, tenantID uuid.UUID, tasks []*domain.Task) ([]*port.Task, error) {
	out := make([]*port.Task, len(tasks))
	if len(tasks) == 0 {
		return out, nil
	}
	active, err := repo.ListActiveByTasks(ctx, tenantID, taskIDs(tasks))
	if err != nil {
		return nil, err
	}
	for i, t := range tasks {
		out[i] = toPortTask(t)
		out[i].Assignments = toPortTaskAssignments(active[t.ID])
		out[i].AssigneeCount = len(out[i].Assignments)
	}
	return out, nil
}

func taskIDs(tasks []*domain.Task) []uuid.UUID {
	ids := make([]uuid.UUID, len(tasks))
	for i, t := range tasks {
		ids[i] = t.ID
	}
	return ids
}

func toPortTaskAssignments(assignments []*domain.TaskAssignment) []*port.TaskAssignment {
	out := make([]*port.TaskAssignment, len(assignments))
	for i, a := range assignments {
		out[i] = toPortTaskAssignment(a)
	}
	return out
}

// toPortTasksWithCounts maps a page of tasks and fills each one's active assignee count with one query.
func toPortTasksWithCounts(ctx context.Context, assignments port.TaskAssignmentRepository, tenantID uuid.UUID, tasks []*domain.Task) ([]*port.Task, error) {
	out := make([]*port.Task, len(tasks))
	if len(tasks) == 0 {
		return out, nil
	}
	counts, err := assignments.CountActiveByTasks(ctx, tenantID, taskIDs(tasks))
	if err != nil {
		return nil, err
	}
	for i, t := range tasks {
		out[i] = toPortTask(t)
		out[i].AssigneeCount = counts[t.ID]
	}
	return out, nil
}
