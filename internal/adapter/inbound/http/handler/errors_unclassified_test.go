package handler

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
)

func problemOf(err error) *problem.Error {
	status, code, detail := mapErr(err)
	return mappedProblem(err, status, code, detail, invalidParamsFor(err))
}

func TestMappedProblem_AnErrorNoCaseKnows_IsLeftUnclassifiedSoThePlatformCountsAndLogsIt(t *testing.T) {
	p := problemOf(errors.New("pq: connection reset"))

	assert.True(t, p.Unclassified(), "an unexpected error must reach the library unclassified, so the platform counts it and logs its error chain")
	require.Equal(t, http.StatusInternalServerError, p.Status())
}

func TestMappedProblem_AnErrorACaseKnows_IsClassified(t *testing.T) {
	for name, err := range map[string]error{
		"task not found":    port.ErrTaskNotFound,
		"a passed deadline": context.DeadlineExceeded,
	} {
		assert.False(t, problemOf(err).Unclassified(), "%s is a known failure and must not count as unclassified", name)
	}
}
