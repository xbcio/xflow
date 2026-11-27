package graph

import (
	"sort"

	"github.com/xbcio/xflow/types"
)

// DefinitionDiagnostic is one node-level definition finding that does not need
// a successfully compiled Graph. The validate endpoint merges these with the
// compiler's first error and the ParamSpec findings, so an author sees several
// independent problems in one response instead of fixing them one compile at a
// time.
type DefinitionDiagnostic struct {
	Code    string
	Node    string
	Path    string
	Message string
	Hint    string
}

// DefinitionDiagnostic codes.
const (
	DefinitionDiagnosticTemplateForm = "template_form"
	DefinitionDiagnosticCredential   = "credential_ref"
	DefinitionDiagnosticOutputSchema = "output_schema_ref"
)

// ValidateWorkflowDefinition runs the definition-level checks Compile performs
// after the graph shape is known, independently of Compile's first-error exit:
//
//   - validateTemplateForm (the "${{ }} must wrap the whole value" rule);
//   - validateCredentialRefs (an undeclared literal credential name);
//   - validateOutputSchemaRefs (a $nodes['x'].field path not declared by x's
//     output_schema).
//
// It walks sub-graph bodies for the template rule. It intentionally does not
// re-implement node-type policy or graph-topology passes: those are reported by
// CompileWithResolverOptions itself.
func ValidateWorkflowDefinition(def *types.WorkflowDef) []DefinitionDiagnostic {
	return ValidateWorkflowDefinitionWithOptions(def, DefinitionValidationOptions{})
}

// DefinitionValidationOptions are the optional, non-DSL controls for
// ValidateWorkflowDefinitionWithOptions.
type DefinitionValidationOptions struct {
	// DescriptorOutputSchema resolves a node type's declared output schema
	// when the node itself declares none. See CompileOptions.DescriptorOutputSchema.
	DescriptorOutputSchema func(nodeType string, version int) map[string]any
}

// ValidateWorkflowDefinitionWithOptions is ValidateWorkflowDefinition with the
// registry-backed output-schema fallback a caller such as the validate
// endpoint supplies.
func ValidateWorkflowDefinitionWithOptions(def *types.WorkflowDef, options DefinitionValidationOptions) []DefinitionDiagnostic {
	if def == nil {
		return nil
	}
	policy, active := effectiveNodeTypePolicy(CompileOptions{})
	agentSafe := active && policy.AgentSafe

	var out []DefinitionDiagnostic
	if err := validateCredentialRefs(def, agentSafe); err != nil {
		out = append(out, DefinitionDiagnostic{Code: DefinitionDiagnosticCredential, Message: err.Error()})
	}
	if err := validateOutputSchemaRefs(def, options.DescriptorOutputSchema); err != nil {
		out = append(out, DefinitionDiagnostic{Code: DefinitionDiagnosticOutputSchema, Message: err.Error()})
	}
	collectTemplateDiagnostics(def.Nodes, "", &out)
	sortDiagnostics(out)
	return out
}

func collectTemplateDiagnostics(nodes []types.NodeDef, prefix string, out *[]DefinitionDiagnostic) {
	for i := range nodes {
		nd := &nodes[i]
		name := prefix + nd.Name
		keys := make([]string, 0, len(nd.Parameters))
		for key := range nd.Parameters {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, param := range keys {
			if IsHostSourceParam(nd.Type, param) {
				continue
			}
			meta := NodeMeta{Name: name, Type: nd.Type}
			if err := rejectMalformedTemplate(meta, param, nd.Parameters[param]); err != nil {
				*out = append(*out, DefinitionDiagnostic{
					Code:    DefinitionDiagnosticTemplateForm,
					Node:    name,
					Path:    "/parameters/" + escapePointerToken(param),
					Message: err.Error(),
				})
			}
		}
		if members, ok := SubgraphBodyMembers(nd.Parameters); ok {
			collectTemplateDiagnostics(members, name+"/", out)
		}
	}
}

// sortDiagnostics gives the response a deterministic order: by node, then path,
// then code, with the definition-wide findings (empty node) first.
func sortDiagnostics(diags []DefinitionDiagnostic) {
	sort.SliceStable(diags, func(i, j int) bool {
		if diags[i].Node != diags[j].Node {
			return diags[i].Node < diags[j].Node
		}
		if diags[i].Path != diags[j].Path {
			return diags[i].Path < diags[j].Path
		}
		return diags[i].Code < diags[j].Code
	})
}
