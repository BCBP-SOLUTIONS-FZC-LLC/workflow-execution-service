package handler_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"
)

func TestStrictBody_RefusalsAreTheSharedStrictBindingProblem(t *testing.T) {
	cases := []struct {
		name       string
		body       string
		wantDetail string
		wantFields []problem.FieldError
	}{
		{
			name:       "data after the JSON value",
			body:       `{"record_version":3} {}`,
			wantDetail: "The request body has data after the JSON value.",
		},
		{
			name:       "a field the endpoint does not define",
			body:       `{"record_version":3,"colour":"red"}`,
			wantFields: []problem.FieldError{{Field: "colour", Message: "is not a known field"}},
		},
		{
			name:       "a field named in another letter case",
			body:       `{"Record_Version":3}`,
			wantFields: []problem.FieldError{{Field: "Record_Version", Message: "is not a known field"}},
		},
		{
			name: "a wrong-case name and an unknown one are named together",
			body: `{"Record_Version":3,"colour":"red"}`,
			wantFields: []problem.FieldError{
				{Field: "Record_Version", Message: "is not a known field"},
				{Field: "colour", Message: "is not a known field"},
			},
		},
		{
			name: "a number too large for a float64 does not hide a wrong-case name or an unknown one",
			body: `{"Record_Version":3,"colour":1e400}`,
			wantFields: []problem.FieldError{
				{Field: "Record_Version", Message: "is not a known field"},
				{Field: "colour", Message: "is not a known field"},
			},
		},
		{
			name:       "a name repeated within one object",
			body:       `{"record_version":3,"record_version":4}`,
			wantFields: []problem.FieldError{{Field: "record_version", Message: "appears more than once"}},
		},
		{
			name:       "a wrong JSON type is reported before a wrong-case name",
			body:       `{"record_version":"3","Reason":"x"}`,
			wantFields: []problem.FieldError{{Field: "record_version", Message: "must be an integer"}},
		},
		{
			name:       "a body that is not an object",
			body:       `[1]`,
			wantDetail: "The request body must be an object.",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := w20aNewValidationRig()

			w := rig.send(http.MethodPost, w25aInstancePath(testInstID, "")+"/pause", tc.body, true)

			require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			p, err := problem.Decode(w.Body)
			require.NoError(t, err)
			assert.Equal(t, "VALIDATION_FAILED", p.ErrorCode)
			if tc.wantDetail != "" {
				assert.Equal(t, tc.wantDetail, p.Detail)
			}
			assert.ElementsMatch(t, tc.wantFields, p.ValidationErrors)
			assert.Empty(t, rig.calls)
		})
	}
}
