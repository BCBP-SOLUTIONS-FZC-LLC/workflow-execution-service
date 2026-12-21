package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/service"
)

type subjectRepo struct {
	rows  map[uuid.UUID]port.InstanceSubject
	err   error
	reads [][]uuid.UUID
}

func (r *subjectRepo) ListSubjects(_ context.Context, _ uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]port.InstanceSubject, error) {
	r.reads = append(r.reads, ids)
	if r.err != nil {
		return nil, r.err
	}
	found := map[uuid.UUID]port.InstanceSubject{}
	for _, id := range ids {
		if row, ok := r.rows[id]; ok {
			found[id] = row
		}
	}
	return found, nil
}

func TestInstanceSubjects_NamesEachInstanceWithOneReadAndNoRepeatedId(t *testing.T) {
	a, b := uuid.New(), uuid.New()
	repo := &subjectRepo{rows: map[uuid.UUID]port.InstanceSubject{
		a: {SubjectID: "tender-1", BusinessKey: "stage-1"},
		b: {SubjectID: "tender-2", BusinessKey: "stage-2"},
	}}
	reader := &service.InstanceSubjects{Instances: repo}

	got, err := reader.OfInstances(context.Background(), uuid.New(), []uuid.UUID{a, b, a})

	require.NoError(t, err)
	assert.Equal(t, repo.rows, got)
	require.Len(t, repo.reads, 1, "one read for the whole page")
	assert.ElementsMatch(t, []uuid.UUID{a, b}, repo.reads[0], "a repeated instance is asked for once")
}

func TestInstanceSubjects_NoInstancesMeansNoRead(t *testing.T) {
	repo := &subjectRepo{}
	reader := &service.InstanceSubjects{Instances: repo}

	got, err := reader.OfInstances(context.Background(), uuid.New(), nil)

	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Empty(t, repo.reads)
}

func TestInstanceSubjects_AnInstanceThatIsNotFoundIsAnError(t *testing.T) {
	known, missing := uuid.New(), uuid.New()
	repo := &subjectRepo{rows: map[uuid.UUID]port.InstanceSubject{known: {SubjectID: "tender-1", BusinessKey: "stage-1"}}}
	reader := &service.InstanceSubjects{Instances: repo}

	_, err := reader.OfInstances(context.Background(), uuid.New(), []uuid.UUID{known, missing})

	require.Error(t, err)
	assert.NotErrorIs(t, err, port.ErrInstanceNotFound, "the caller did not ask for the instance, so this must not answer 404")
	assert.Contains(t, err.Error(), missing.String())
}

func TestInstanceSubjects_ARepositoryFailureIsReturned(t *testing.T) {
	boom := errors.New("db down")
	reader := &service.InstanceSubjects{Instances: &subjectRepo{err: boom}}

	_, err := reader.OfInstances(context.Background(), uuid.New(), []uuid.UUID{uuid.New()})

	require.ErrorIs(t, err, boom)
}
