package graph

import (
	"strings"
	"testing"

	"github.com/xbcio/xflow/types"
)

func schemaRefDef(schema map[string]any, ref string) *types.WorkflowDef {
	return &types.WorkflowDef{
		Name: "schema-ref",
		Nodes: []types.NodeDef{
			{Name: "fetch_user", Type: "test.noop", OutputSchema: schema},
			{Name: "notify", Type: "test.noop", Parameters: map[string]any{"to": ref}},
		},
		Connections: types.Connections{
			"fetch_user": {"main": {Targets: []types.Connection{{Node: "notify", Input: "main"}}}},
		},
	}
}

var userSchema = map[string]any{
	"type": "object",
	"properties": map[string]any{
		"vip_level": map[string]any{"type": "number"},
		"profile": map[string]any{
			"type":       "object",
			"properties": map[string]any{"city": map[string]any{"type": "string"}},
		},
		"meta":  map[string]any{"type": "object"},
		"items": map[string]any{"type": "array"},
	},
}

func TestOutputSchemaRefs_MissingField(t *testing.T) {
	_, err := Compile(schemaRefDef(userSchema, "${{ $nodes['fetch_user'].email }}"))
	if err == nil {
		t.Fatal("expected compile error for undeclared field")
	}
	for _, want := range []string{"notify", "fetch_user", "email"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q should mention %q", err, want)
		}
	}
}

func TestOutputSchemaRefs_MissingNestedField(t *testing.T) {
	_, err := Compile(schemaRefDef(userSchema, "$nodes['fetch_user'].profile['zip'] == 1"))
	if err == nil || !strings.Contains(err.Error(), "profile.zip") {
		t.Fatalf("expected profile.zip error, got %v", err)
	}
}

func TestOutputSchemaRefs_Allowed(t *testing.T) {
	cases := map[string]struct {
		schema map[string]any
		ref    string
	}{
		"present":       {userSchema, "$nodes['fetch_user'].vip_level > 3"},
		"nested":        {userSchema, "${{ $nodes['fetch_user'].profile.city }}"},
		"open object":   {userSchema, "${{ $nodes['fetch_user'].meta.anything }}"},
		"array":         {userSchema, "${{ $nodes['fetch_user'].items.length }}"},
		"dynamic":       {userSchema, "${{ $nodes['fetch_user'][$vars.k] }}"},
		"index":         {userSchema, "${{ $nodes['fetch_user'].items[0].x }}"},
		"whole output":  {userSchema, "${{ $nodes['fetch_user'] }}"},
		"no schema":     {nil, "${{ $nodes['fetch_user'].email }}"},
		"no properties": {map[string]any{"type": "object"}, "${{ $nodes['fetch_user'].email }}"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Compile(schemaRefDef(tc.schema, tc.ref)); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestOutputSchemaRefs_DescriptorFallback pins the fallback an apiserver or SDK
// caller installs: a node whose definition declares no output_schema is
// checked against its type descriptor's OutputSchema.
func TestOutputSchemaRefs_DescriptorFallback(t *testing.T) {
	lookup := func(nodeType string, _ int) map[string]any {
		if nodeType == "test.http" {
			return map[string]any{
				"type": "object",
				"properties": map[string]any{
					"status_code": map[string]any{"type": "integer"},
				},
			}
		}
		return nil
	}
	def := func(ref string) *types.WorkflowDef {
		return &types.WorkflowDef{
			Name: "fallback",
			Nodes: []types.NodeDef{
				{Name: "fetch", Type: "test.http"},
				{Name: "use", Type: "test.noop", Parameters: map[string]any{"v": ref}},
			},
			Connections: types.Connections{
				"fetch": {"main": {Targets: []types.Connection{{Node: "use", Input: "main"}}}},
			},
		}
	}
	options := CompileOptions{DescriptorOutputSchema: lookup}

	if _, err := CompileWithOptions(def("${{ $nodes['fetch'].status_code }}"), options); err != nil {
		t.Fatalf("declared field rejected: %v", err)
	}
	_, err := CompileWithOptions(def("${{ $nodes['fetch'].statusCode }}"), options)
	if err == nil || !strings.Contains(err.Error(), "statusCode") {
		t.Fatalf("expected statusCode typo error, got %v", err)
	}

	// Without the lookup the same definition is accepted: the fallback is
	// opt-in, so a caller with no registry keeps the old behavior.
	if _, err := Compile(def("${{ $nodes['fetch'].statusCode }}")); err != nil {
		t.Fatalf("no lookup should skip the check: %v", err)
	}

	// An explicit definition-level schema wins over the descriptor.
	defWithSchema := def("${{ $nodes['fetch'].ok }}")
	defWithSchema.Nodes[0].OutputSchema = map[string]any{
		"type":       "object",
		"properties": map[string]any{"ok": map[string]any{"type": "boolean"}},
	}
	if _, err := CompileWithOptions(defWithSchema, options); err != nil {
		t.Fatalf("explicit schema should win: %v", err)
	}
}

func TestValidateWorkflowDefinitionWithDescriptorOutputSchemas(t *testing.T) {
	def := &types.WorkflowDef{
		Name: "validate-fallback",
		Nodes: []types.NodeDef{
			{Name: "fetch", Type: "test.http"},
			{Name: "use", Type: "test.noop", Parameters: map[string]any{"v": "${{ $nodes['fetch'].statusCode }}"}},
		},
		Connections: types.Connections{
			"fetch": {"main": {Targets: []types.Connection{{Node: "use", Input: "main"}}}},
		},
	}
	lookup := func(nodeType string, _ int) map[string]any {
		if nodeType == "test.http" {
			return map[string]any{
				"type":       "object",
				"properties": map[string]any{"status_code": map[string]any{"type": "integer"}},
			}
		}
		return nil
	}
	diags := ValidateWorkflowDefinitionWithOptions(def, DefinitionValidationOptions{DescriptorOutputSchema: lookup})
	if len(diags) != 1 || diags[0].Code != DefinitionDiagnosticOutputSchema {
		t.Fatalf("diagnostics = %#v, want one output_schema_ref", diags)
	}
	if !strings.Contains(diags[0].Message, "statusCode") {
		t.Fatalf("message %q should name the typo", diags[0].Message)
	}
}
