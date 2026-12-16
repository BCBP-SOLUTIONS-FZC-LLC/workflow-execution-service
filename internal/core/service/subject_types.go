package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

type SubjectTypes struct {
	Instances port.InstanceRepository
	Tasks     port.TaskRepository
}

func (s *SubjectTypes) OfInstance(ctx context.Context, tenantID, instanceID uuid.UUID) (port.SubjectType, error) {
	inst, err := s.Instances.GetByID(ctx, tenantID, instanceID)
	if err != nil {
		return "", wrapInstanceErr(err)
	}
	return port.SubjectType(inst.SubjectType), nil
}

func (s *SubjectTypes) OfTask(ctx context.Context, tenantID, taskID uuid.UUID) (port.SubjectType, error) {
	task, err := s.Tasks.GetByID(ctx, tenantID, taskID)
	if err != nil {
		return "", wrapTaskErr(err)
	}
	return s.OfInstance(ctx, tenantID, task.WorkflowInstanceID)
}
