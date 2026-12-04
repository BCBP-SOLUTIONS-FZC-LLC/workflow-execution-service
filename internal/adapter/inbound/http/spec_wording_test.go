package http

import (
	"regexp"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var nodeKeyShape = regexp.MustCompile(`^[^/\s]+/[^/\s]+$`)

func loadPublicSpec(t *testing.T) *openapi3.T {
	t.Helper()
	doc, err := openapi3.NewLoader().LoadFromFile(publicSpecPath)
	require.NoError(t, err)
	return doc
}

// A node key is "<department id>/<node id>" (dsl.NodeKey), identical to the Definition Service's
// PlanNode.node_key; the Swagger examples must show that shape (mfe-dashboard handoff, item 3b).
func TestPublicSpec_NodeKeyExamplesAreDepartmentSlashNode(t *testing.T) {
	doc := loadPublicSpec(t)

	path := doc.Components.Parameters["NodeKeyPath"].Value
	require.NotNil(t, path)
	assert.Regexp(t, nodeKeyShape, path.Example)
	assert.Contains(t, path.Description, "<department id>/<node id>")

	checked := 0
	for name, ref := range doc.Components.Schemas {
		prop, ok := ref.Value.Properties["node_key"]
		if !ok {
			continue
		}
		checked++
		if prop.Value.Example != nil {
			assert.Regexp(t, nodeKeyShape, prop.Value.Example, "schema %s node_key example", name)
		}
	}
	assert.Positive(t, checked, "no schema with a node_key property was found")

	override := doc.Components.Schemas["OverrideMap"].Value
	require.NotNil(t, override)
	for key := range override.Example.(map[string]any) {
		assert.Regexp(t, nodeKeyShape, key, "OverrideMap example key")
	}
}

// Under assignee_mode=all only the lead acts for the group; anyone else is refused NOT_ASSIGNEE
// (task_service currentAssignee; workflow spec §2.3; handoff item 3a).
func TestPublicSpec_AllModeIsLeadOnly(t *testing.T) {
	doc := loadPublicSpec(t)

	mode := doc.Components.Schemas["AssigneeMode"].Value.Description
	assert.Contains(t, mode, "only the lead")
	assert.Contains(t, mode, "NOT_ASSIGNEE")
	assert.NotContains(t, mode, "every assigned user must complete")

	lead := doc.Components.Schemas["AssignmentRecord"].Value.Properties["is_lead"].Value.Description
	assert.Contains(t, lead, "NOT_ASSIGNEE")
}

// The override answers 200 with the override record, never 202 (handler StatusOK; spec WF-UX-5).
func TestPublicSpec_NodeOverrideAnswers200Not202(t *testing.T) {
	doc := loadPublicSpec(t)

	op := doc.Paths.Find("/api/v1/instances/{id}/nodes/{node}/override").Post
	require.NotNil(t, op)
	assert.NotNil(t, op.Responses.Status(200))
	assert.Nil(t, op.Responses.Status(202))
}
