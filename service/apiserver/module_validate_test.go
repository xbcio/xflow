package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/engine/graph"
	"github.com/xbcio/xflow/types"
)

func validateTestWorkflow() *types.WorkflowDef {
	return &types.WorkflowDef{
		Name:    "validate-check",
		Version: "v1",
		Nodes: []types.NodeDef{
			{Name: "Start", Type: "xflow.start"},
			{Name: "Fetch", Type: "xflow.http", Parameters: map[string]any{
				"method": "GET",
				"url":    "https://example.com/health",
			}},
		},
		Connections: types.Connections{
			"Start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "Fetch"}}}},
		},
	}
}

func decodeValidateResponse(t *testing.T, resp *http.Response) validateWorkflowResponse {
	t.Helper()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var env struct {
		Data validateWorkflowResponse `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	return env.Data
}

func issueCodes(issues []graph.ParamIssue) []string {
	out := make([]string, 0, len(issues))
	for _, is := range issues {
		out = append(out, is.Code)
	}
	return out
}

func TestValidateWorkflowEndpointAcceptsWrapperRawJSONAndYAML(t *testing.T) {
	mux := newControlMux(&fakeControlFacade{})

	t.Run("wrapper", func(t *testing.T) {
		resp := doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
			validateWorkflowRequest{Workflow: validateTestWorkflow()})
		got := decodeValidateResponse(t, resp)
		if !got.Valid {
			t.Fatalf("valid = false; compile_errors=%+v param_issues=%+v", got.CompileErrors, got.ParamIssues)
		}
		if got.Summary.NodeCount != 2 || len(got.Summary.EntryNodes) != 1 || got.Summary.EntryNodes[0] != "Start" {
			t.Fatalf("summary = %+v", got.Summary)
		}
		if len(got.Summary.TerminalNodes) != 1 || got.Summary.TerminalNodes[0] != "Fetch" {
			t.Fatalf("terminal nodes = %v", got.Summary.TerminalNodes)
		}
	})

	t.Run("raw JSON", func(t *testing.T) {
		body, err := json.Marshal(validateTestWorkflow())
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, PathWorkflowValidate, bytes.NewReader(body))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		got := decodeValidateResponse(t, rec.Result())
		if !got.Valid {
			t.Fatalf("raw definition invalid: %+v %+v", got.CompileErrors, got.ParamIssues)
		}
	})

	t.Run("YAML", func(t *testing.T) {
		body := `
name: validate-check
version: v1
nodes:
  - name: Start
    type: xflow.start
  - name: Fetch
    type: xflow.http
    parameters:
      method: GET
      url: https://example.com/health
connections:
  Start:
    main:
      targets:
        - node: Fetch
`
		req := httptest.NewRequest(http.MethodPost, PathWorkflowValidate, strings.NewReader(body))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		got := decodeValidateResponse(t, rec.Result())
		if !got.Valid {
			t.Fatalf("YAML definition invalid: %+v %+v", got.CompileErrors, got.ParamIssues)
		}
	})
}

func TestValidateWorkflowEndpointStrictUnknownFieldAndHint(t *testing.T) {
	mux := newControlMux(&fakeControlFacade{})
	def := validateTestWorkflow()
	def.Nodes[1].Parameters["options"] = map[string]any{"timeot": "5s"}

	resp := doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: def, Strict: boolPtr(true)})
	got := decodeValidateResponse(t, resp)
	if got.Valid {
		t.Fatal("valid = true, want false for an unknown field")
	}
	if len(got.ParamIssues) != 1 {
		t.Fatalf("param issues = %+v, want one", got.ParamIssues)
	}
	issue := got.ParamIssues[0]
	if issue.Code != graph.ParamIssueCodeUnknownField || issue.Severity != graph.ParamIssueError {
		t.Fatalf("issue = %+v, want unknown_field error", issue)
	}
	if issue.Node != "Fetch" || issue.Path != "/parameters/options/timeot" {
		t.Fatalf("issue target = %s %s", issue.Node, issue.Path)
	}
	if !strings.Contains(issue.Hint, "timeout") {
		t.Fatalf("hint = %q, want the timeout suggestion", issue.Hint)
	}

	// strict false restores the historical permissive behavior.
	resp = doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: def, Strict: boolPtr(false)})
	got = decodeValidateResponse(t, resp)
	if !got.Valid {
		t.Fatalf("strict=false still invalid: %+v", got.ParamIssues)
	}
}

func TestValidateWorkflowEndpointASTDiagnostics(t *testing.T) {
	mux := newControlMux(&fakeControlFacade{})
	def := validateTestWorkflow()
	def.Nodes = []types.NodeDef{
		{Name: "Start", Type: "xflow.start"},
		{Name: "Check", Type: "xflow.if", Parameters: map[string]any{"condition": "$ctx.ok"}},
	}
	def.Connections = types.Connections{
		"Start": {"main": types.PortConnections{Targets: []types.Connection{{Node: "Check"}}}},
	}

	got := decodeValidateResponse(t, doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: def}))
	if got.Valid {
		t.Fatal("valid = true, want false for an unknown expression root")
	}
	if len(got.ParamIssues) != 1 || got.ParamIssues[0].Code != graph.ParamIssueCodeUnknownRoot {
		t.Fatalf("issues = %+v, want unknown_root", got.ParamIssues)
	}

	def.Nodes[1].Parameters["condition"] = "toJson($input)"
	got = decodeValidateResponse(t, doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: def}))
	if len(got.ParamIssues) != 1 || got.ParamIssues[0].Code != graph.ParamIssueCodeUnknownFunction {
		t.Fatalf("issues = %+v, want unknown_function", got.ParamIssues)
	}

	def.Nodes[1].Parameters["condition"] = "a +"
	got = decodeValidateResponse(t, doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: def}))
	if len(got.ParamIssues) != 1 || !strings.Contains(got.ParamIssues[0].Message, "(1:") {
		t.Fatalf("issues = %+v, want the parser position", got.ParamIssues)
	}
}

func TestValidateWorkflowEndpointWarnsOnUnknownNodeType(t *testing.T) {
	mux := newControlMux(&fakeControlFacade{})
	def := validateTestWorkflow()
	def.Nodes = append(def.Nodes, types.NodeDef{Name: "Custom", Type: "custom.unregistered"})

	got := decodeValidateResponse(t, doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: def}))
	if !got.Valid {
		t.Fatalf("valid = false; %+v", got.CompileErrors)
	}
	if len(got.Warnings) != 1 || !strings.Contains(got.Warnings[0], "custom.unregistered") {
		t.Fatalf("warnings = %v, want the unregistered-type warning", got.Warnings)
	}
}

func TestValidateWorkflowEndpointRejectsOversizedBody(t *testing.T) {
	mux := newControlMux(&fakeControlFacade{})
	body := strings.Repeat(" ", int(maxValidateBodyBytes)+1)
	req := httptest.NewRequest(http.MethodPost, PathWorkflowValidate, strings.NewReader(body))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
}

func TestValidateWorkflowEndpointRequiresWorkflowReadScope(t *testing.T) {
	allowed := authzModule(t,
		staticPrincipalAuth{principal: Principal{Subject: "reader", Namespace: "default", Scopes: []string{ScopeWorkflowRead}}},
		ScopeAuthorizer{}, NewInMemoryAuditSink())
	mux := http.NewServeMux()
	allowed.registerAuthzRoutes(mux)

	resp := doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: validateTestWorkflow()})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("reader status = %d, want 200", resp.StatusCode)
	}

	denied := authzModule(t,
		staticPrincipalAuth{principal: Principal{Subject: "mallory", Namespace: "default"}},
		ScopeAuthorizer{}, NewInMemoryAuditSink())
	mux = http.NewServeMux()
	denied.registerAuthzRoutes(mux)
	resp = doJSON(t, mux, http.MethodPost, PathWorkflowValidate,
		validateWorkflowRequest{Workflow: validateTestWorkflow()})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unscoped status = %d, want 403", resp.StatusCode)
	}
}

// fakeSubWorkflowResolver lets the AllowedWorkflows wrapper be tested without a
// registry.
type fakeSubWorkflowResolver struct {
	target graph.SubWorkflowTarget
	err    error
}

func (f fakeSubWorkflowResolver) ResolveSubWorkflow(context.Context, graph.SubWorkflowRef) (graph.SubWorkflowTarget, error) {
	return f.target, f.err
}

func TestAllowedWorkflowResolverMasksDisallowedSubworkflow(t *testing.T) {
	principal := Principal{Subject: "reader", AllowedWorkflows: []string{"wf-allowed"}}
	r := allowedWorkflowResolver{
		inner:     fakeSubWorkflowResolver{target: graph.SubWorkflowTarget{WorkflowID: "wf-hidden"}},
		principal: principal,
	}
	_, err := r.ResolveSubWorkflow(context.Background(), graph.SubWorkflowRef{Name: "hidden"})
	if !errors.Is(err, backend.ErrWorkflowNotFound) {
		t.Fatalf("err = %v, want the identical not-found error", err)
	}

	r.inner = fakeSubWorkflowResolver{target: graph.SubWorkflowTarget{WorkflowID: "wf-allowed"}}
	if _, err := r.ResolveSubWorkflow(context.Background(), graph.SubWorkflowRef{Name: "allowed"}); err != nil {
		t.Fatalf("allowed subworkflow rejected: %v", err)
	}
}

func boolPtr(v bool) *bool { return &v }
