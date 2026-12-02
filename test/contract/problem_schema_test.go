package contract_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"
)

type problemSchemas struct {
	Components struct {
		Schemas map[string]any `yaml:"schemas"`
	} `yaml:"components"`
}

func loadProblemSchemas(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var doc problemSchemas
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	return doc.Components.Schemas
}

func TestSpecs_ProblemSchemas_AreTheSharedLibraryCopy(t *testing.T) {
	shared := loadProblemSchemas(t, problem.OpenAPIComponents())
	for _, spec := range []string{publicSpec, "../../api/internal-openapi.yaml"} {
		t.Run(spec, func(t *testing.T) {
			raw, err := os.ReadFile(spec)
			require.NoError(t, err)
			schemas := loadProblemSchemas(t, raw)
			for _, name := range []string{"ProblemDetails", "ValidationError"} {
				assert.Equal(t, shared[name], schemas[name], "%s must be platform-gincommon's copy", name)
			}
		})
	}
}
