package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sort"

	"gopkg.in/yaml.v3"

	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/internal/nativeroute"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// maxValidateBodyBytes caps POST /v1/workflows/validate independently of the
// 8 MiB decodeJSON cap. Validation is a design-time convenience that an agent
// may call in a tight self-correction loop; 512 KiB is enough for a definition
// plus editor metadata and keeps a hostile body from making the compiler work
// for free.
const maxValidateBodyBytes int64 = 512 << 10

// validateWorkflowRequest is the canonical request body:
//
//	{"workflow": {...}, "strict": true}
//
// "workflow" may be omitted, in which case the body itself is decoded as a
// WorkflowDef. YAML bodies are accepted in either shape. "strict" defaults to
// true when omitted.
type validateWorkflowRequest struct {
	Workflow *types.WorkflowDef `json:"workflow,omitempty"`
	Strict   *bool              `json:"strict,omitempty"`
}

// validateDiagnostic is one compile-level finding. It is deliberately not a
// ParamIssue: compile diagnostics have no severity or node-parameter path.
type validateDiagnostic struct {
	Code    string `json:"code"`
	Node    string `json:"node,omitempty"`
	Path    string `json:"path,omitempty"`
	Message string `json:"message"`
	Hint    string `json:"hint,omitempty"`
}

type validateWorkflowSummary struct {
	NodeCount           int      `json:"node_count"`
	EntryNodes          []string `json:"entry_nodes"`
	TerminalNodes       []string `json:"terminal_nodes"`
	AllowCycles         bool     `json:"allow_cycles"`
	RequiredCredentials []string `json:"required_credentials"`
}

type validateWorkflowResponse struct {
	Valid         bool                    `json:"valid"`
	CompileErrors []validateDiagnostic    `json:"compile_errors"`
	ParamIssues   []graph.ParamIssue      `json:"param_issues"`
	Warnings      []string                `json:"warnings"`
	Summary       validateWorkflowSummary `json:"summary"`
}

// handleValidateWorkflow validates a definition without persisting anything:
// no registry write, no execution, no audit mutation. It is the design-time
// loop an agent uses before POST /v1/workflows.
func (m *workflowControlModule) handleValidateWorkflow(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	req, ok := decodeValidateWorkflowRequest(w, r)
	if !ok {
		return
	}
	resp := m.validateWorkflow(r.Context(), req.Workflow, req.Strict == nil || *req.Strict)
	writeData(w, r, http.StatusOK, resp)
}

// decodeValidateWorkflowRequest reads at most maxValidateBodyBytes and accepts
// JSON or YAML, wrapper shape or raw WorkflowDef. On failure it has already
// written the error envelope.
func decodeValidateWorkflowRequest(w http.ResponseWriter, r *http.Request) (validateWorkflowRequest, bool) {
	defer func() { _ = r.Body.Close() }()
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValidateBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeFail(w, r, http.StatusRequestEntityTooLarge, "request_too_large", "request body too large")
			return validateWorkflowRequest{}, false
		}
		writeFail(w, r, http.StatusBadRequest, "bad_request", "invalid request body")
		return validateWorkflowRequest{}, false
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		writeFail(w, r, http.StatusBadRequest, "workflow_invalid", "workflow is required")
		return validateWorkflowRequest{}, false
	}
	if !json.Valid(trimmed) {
		converted, err := yamlToJSON(trimmed)
		if err != nil {
			writeFail(w, r, http.StatusBadRequest, "bad_request", "invalid JSON or YAML")
			return validateWorkflowRequest{}, false
		}
		data = converted
	}

	var wrapper struct {
		Workflow json.RawMessage `json:"workflow"`
		Strict   *bool           `json:"strict"`
	}
	if err := json.Unmarshal(data, &wrapper); err != nil {
		writeFail(w, r, http.StatusBadRequest, "bad_request", "invalid JSON or YAML")
		return validateWorkflowRequest{}, false
	}
	var def types.WorkflowDef
	if len(wrapper.Workflow) > 0 && !bytes.Equal(bytes.TrimSpace(wrapper.Workflow), []byte("null")) {
		if err := json.Unmarshal(wrapper.Workflow, &def); err != nil {
			writeFail(w, r, http.StatusBadRequest, "workflow_invalid", "workflow is not a valid definition")
			return validateWorkflowRequest{}, false
		}
	} else if err := json.Unmarshal(data, &def); err != nil {
		writeFail(w, r, http.StatusBadRequest, "workflow_invalid", "workflow is not a valid definition")
		return validateWorkflowRequest{}, false
	}
	return validateWorkflowRequest{Workflow: &def, Strict: wrapper.Strict}, true
}

// yamlToJSON converts a YAML document to the JSON shape encoding/json decodes.
// yaml.v3 may produce non-string map keys (an unquoted true/false port name in
// connections is a real DSL sample), so keys are normalized to strings.
func yamlToJSON(data []byte) ([]byte, error) {
	var doc any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	return json.Marshal(normalizeYAMLKeys(doc))
}

func normalizeYAMLKeys(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			x[k] = normalizeYAMLKeys(child)
		}
		return x
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, child := range x {
			out[toStringKey(k)] = normalizeYAMLKeys(child)
		}
		return out
	case []any:
		for i, child := range x {
			x[i] = normalizeYAMLKeys(child)
		}
		return x
	default:
		return v
	}
}

func toStringKey(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		if x {
			return "true"
		}
		return "false"
	case nil:
		return "null"
	default:
		b, _ := json.Marshal(x)
		return string(b)
	}
}

// validateWorkflow is the pure half of the handler. It performs no store or
// registry writes; the only registry access is the read-only sub-workflow
// resolver, which honors Principal.AllowedWorkflows.
func (m *workflowControlModule) validateWorkflow(ctx context.Context, def *types.WorkflowDef, strict bool) validateWorkflowResponse {
	resp := validateWorkflowResponse{
		CompileErrors: []validateDiagnostic{},
		ParamIssues:   []graph.ParamIssue{},
		Warnings:      []string{},
		Summary: validateWorkflowSummary{
			EntryNodes:          []string{},
			TerminalNodes:       []string{},
			RequiredCredentials: []string{},
		},
	}
	if def == nil {
		resp.CompileErrors = append(resp.CompileErrors, validateDiagnostic{
			Code: "workflow_invalid", Message: "workflow is required",
		})
		return resp
	}

	ns := namespace.FromContext(ctx)
	def.Namespace = string(ns)

	lookup := m.descriptorLookup
	if lookup == nil {
		lookup = execution.RegistryDescriptorLookup
	}
	descriptorOutputSchemas := descriptorOutputSchemaLookup(lookup)

	// Expand first: node_templates are part of every later check, and the
	// expansion error is itself a compile diagnostic.
	expanded := def
	if e, err := graph.ExpandNodeTemplates(def); err != nil {
		resp.CompileErrors = append(resp.CompileErrors, validateDiagnostic{Code: "workflow_compile_failed", Message: err.Error()})
	} else {
		expanded = e
	}

	g, compileErr := graph.CompileWithResolverOptions(ctx, def, m.subWorkflowResolver(ctx, ns), graph.CompileOptions{
		DescriptorOutputSchema: descriptorOutputSchemas,
		NodeFeatures:           m.nodeFeatures(ctx, ns),
	})
	if compileErr != nil {
		resp.CompileErrors = append(resp.CompileErrors, validateDiagnostic{Code: "workflow_compile_failed", Message: compileErr.Error()})
	} else {
		resp.Warnings = append(resp.Warnings, g.Warnings()...)
	}

	// Independent definition-level checks, so a first compile error does not
	// hide a credential, template or output-schema defect.
	seen := make(map[string]struct{}, len(resp.CompileErrors))
	for _, d := range resp.CompileErrors {
		seen[d.Message] = struct{}{}
	}
	for _, d := range graph.ValidateWorkflowDefinitionWithOptions(expanded, graph.DefinitionValidationOptions{
		DescriptorOutputSchema: descriptorOutputSchemas,
	}) {
		if _, ok := seen[d.Message]; ok {
			continue
		}
		resp.CompileErrors = append(resp.CompileErrors, validateDiagnostic{
			Code: d.Code, Node: d.Node, Path: d.Path, Message: d.Message, Hint: d.Hint,
		})
	}

	validate := graph.ValidateParams
	validateMap := graph.ValidateParamsInMapBody
	if strict {
		validate = graph.ValidateParamsStrict
		validateMap = graph.ValidateParamsStrictInMapBody
	}
	resp.ParamIssues = execution.ValidateWorkflowParamsWithOptions(expanded, lookup, execution.ParamValidationOptions{
		Validate:          validate,
		ValidateInMapBody: validateMap,
		OnUnknownType: func(nodeType string, _ int, node string) {
			m.paramValidationMetrics.ObserveSkipped(nodeType)
			resp.Warnings = append(resp.Warnings,
				"node \""+node+"\": type \""+nodeType+"\" is not registered in this server process; its parameters were not validated")
		},
	})

	resp.Summary = summarizeValidatedDefinition(expanded)
	resp.Valid = len(resp.CompileErrors) == 0 && !graph.HasParamErrors(resp.ParamIssues)
	return resp
}

// descriptorOutputSchemaLookup adapts a DescriptorLookup to the
// engine/graph compiler's output-schema fallback. An unknown type yields nil,
// which leaves the check off for that node (a runner-only type has no
// descriptor in this process).
func descriptorOutputSchemaLookup(lookup execution.DescriptorLookup) func(nodeType string, version int) map[string]any {
	if lookup == nil {
		return nil
	}
	return func(nodeType string, version int) map[string]any {
		d, ok := lookup(nodeType, version)
		if !ok {
			return nil
		}
		return d.OutputSchema
	}
}

// descriptorOutputSchemas is descriptorOutputSchemaLookup over the module's
// descriptor source, defaulting to the process registry like every other
// ParamSpec consumer here.
func (m *workflowControlModule) descriptorOutputSchemas() func(nodeType string, version int) map[string]any {
	lookup := m.descriptorLookup
	if lookup == nil {
		lookup = execution.RegistryDescriptorLookup
	}
	return descriptorOutputSchemaLookup(lookup)
}

// nodeFeatures is the compiler's NodeFeatures hook: the runner features a node
// needs, resolved against the artifacts of ns. Only xflow.native has any.
func (m *workflowControlModule) nodeFeatures(ctx context.Context, ns namespace.Namespace) func(types.NodeDef) ([]string, error) {
	return func(nd types.NodeDef) ([]string, error) {
		return nativeroute.Features(ctx, m.artifacts, string(ns), nd)
	}
}

func summarizeValidatedDefinition(def *types.WorkflowDef) validateWorkflowSummary {
	summary := validateWorkflowSummary{
		NodeCount:           len(def.Nodes),
		EntryNodes:          []string{},
		TerminalNodes:       []string{},
		AllowCycles:         def.Options != nil && def.Options.AllowCycles,
		RequiredCredentials: []string{},
	}
	targets := make(map[string]struct{})
	sources := make(map[string]struct{})
	for source, ports := range def.Connections {
		sources[source] = struct{}{}
		for _, pc := range ports {
			for _, target := range pc.Targets {
				targets[target.Node] = struct{}{}
			}
		}
	}
	for _, nd := range def.Nodes {
		if nd.Disabled {
			continue
		}
		if _, ok := targets[nd.Name]; !ok {
			summary.EntryNodes = append(summary.EntryNodes, nd.Name)
		}
		if _, ok := sources[nd.Name]; !ok {
			summary.TerminalNodes = append(summary.TerminalNodes, nd.Name)
		}
	}
	sort.Strings(summary.EntryNodes)
	sort.Strings(summary.TerminalNodes)
	for name := range def.Credentials {
		summary.RequiredCredentials = append(summary.RequiredCredentials, name)
	}
	sort.Strings(summary.RequiredCredentials)
	return summary
}
