package service

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

type InstanceSubjects struct {
	Instances port.InstanceSubjectRepository
}

func (s *InstanceSubjects) OfInstances(ctx context.Context, tenantID uuid.UUID, instanceIDs []uuid.UUID) (map[uuid.UUID]port.InstanceSubject, error) {
	if len(instanceIDs) == 0 {
		return map[uuid.UUID]port.InstanceSubject{}, nil
	}
	unique := slices.Clone(instanceIDs)
	slices.SortFunc(unique, func(a, b uuid.UUID) int { return slices.Compare(a[:], b[:]) })
	unique = slices.Compact(unique)

	found, err := s.Instances.ListSubjects(ctx, tenantID, unique)
	if err != nil {
		return nil, fmt.Errorf("read instance subjects: %w", err)
	}
	for _, id := range unique {
		if _, ok := found[id]; !ok {
			return nil, fmt.Errorf("instance %s of a listed task has no row", id)
		}
	}
	return found, nil
}
