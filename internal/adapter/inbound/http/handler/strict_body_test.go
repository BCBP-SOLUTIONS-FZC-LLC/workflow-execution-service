package handler

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type strictInner struct {
	Name string `json:"name"`
}

type strictEmbedded struct {
	Note string `json:"note"`
}

type strictBody struct {
	strictEmbedded
	ID       string                 `json:"id"`
	Inner    *strictInner           `json:"inner"`
	Items    []strictInner          `json:"items"`
	ByKey    map[string]strictInner `json:"by_key"`
	Raw      json.RawMessage        `json:"raw"`
	Anything any                    `json:"anything"`
	Skipped  string                 `json:"-"`
}

func TestCheckFieldCase(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []string
	}{
		{name: "known fields at every depth", body: `{"id":"a","note":"n","inner":{"name":"x"},"items":[{"name":"y"}],"by_key":{"k":{"name":"z"}},"raw":{"free":1},"anything":{"free":2}}`},
		{name: "an unknown field is left to the shared binding", body: `{"extra":1,"inner":{"name":"x","other":2}}`},
		{name: "a field name in the wrong case", body: `{"ID":"a"}`, want: []string{"ID"}},
		{name: "a nested name in the wrong case", body: `{"inner":{"Name":"x"}}`, want: []string{"inner.Name"}},
		{name: "a wrong-case name inside a list", body: `{"items":[{"name":"y"},{"NAME":"z"}]}`, want: []string{"items[1].NAME"}},
		{name: "a wrong-case name inside a map value", body: `{"by_key":{"k":{"Name":"z"}}}`, want: []string{"by_key.k.Name"}},
		{name: "every wrong-case name, sorted", body: `{"Note":1,"ID":2,"inner":{"nAME":3}}`, want: []string{"ID", "Note", "inner.nAME"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkFieldCase([]byte(tt.body), &strictBody{})
			if tt.want == nil {
				require.NoError(t, err)
				return
			}
			var unknown *unknownFieldsError
			require.True(t, errors.As(err, &unknown), "error %v", err)
			assert.Equal(t, tt.want, unknown.names)
		})
	}
}

func TestCheckFieldCase_ReportsAtMostTwentyNames(t *testing.T) {
	fields := make([]string, 0, 30)
	for i := range 30 {
		variant := []byte("anything")
		for bit := range variant {
			if i&(1<<bit) != 0 {
				variant[bit] -= 'a' - 'A'
			}
		}
		if i == 0 {
			variant[0] = 'A'
		}
		fields = append(fields, fmt.Sprintf("%q:1", string(variant)))
	}

	err := checkFieldCase([]byte("{"+strings.Join(fields, ",")+"}"), &strictBody{})

	var unknown *unknownFieldsError
	require.True(t, errors.As(err, &unknown))
	assert.Len(t, unknown.names, maxReportedUnknownFields)
}
