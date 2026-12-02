package handler_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"
)

func TestBindErrors_AreTheSharedValidationFailedProblem(t *testing.T) {
	inst := w25aInstancePath(testInstID, "")
	cases := []struct {
		name       string
		body       string
		wantDetail string
		wantFields []problem.FieldError
	}{
		{
			name: "field bounds are stated by the shared messages",
			body: `{"reason":"` + strings.Repeat("r", 501) + `","record_version":0}`,
			wantFields: []problem.FieldError{
				{Field: "reason", Message: "must be at most 500 characters"},
				{Field: "record_version", Message: "is required"},
			},
		},
		{
			name:       "malformed JSON has the shared detail",
			body:       `{"record_version":`,
			wantDetail: "The request body is not valid JSON.",
		},
		{
			name:       "an empty body has the shared detail",
			body:       ` `,
			wantDetail: "The request body is empty.",
		},
		{
			name:       "a field of the wrong type is named with its expected kind",
			body:       `{"record_version":"three"}`,
			wantFields: []problem.FieldError{{Field: "record_version", Message: "must be an integer"}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := w20aNewValidationRig()

			w := rig.send(http.MethodPost, inst+"/pause", tc.body, true)

			require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			require.True(t, problem.IsProblemContentType(w.Header().Get("Content-Type")))
			p, err := problem.Decode(w.Body)
			require.NoError(t, err)
			assert.Equal(t, "VALIDATION_FAILED", p.ErrorCode)
			assert.Equal(t, "https://errors.company.com/platform/validation-failed", p.Type)
			assert.Equal(t, http.StatusBadRequest, p.Status)
			if tc.wantDetail != "" {
				assert.Equal(t, tc.wantDetail, p.Detail)
			}
			assert.ElementsMatch(t, tc.wantFields, p.ValidationErrors)
			assert.Empty(t, rig.calls)
		})
	}
}
