package main

import (
	"net/http"
	"strings"
	"testing"
)

func TestAuthoringTools(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, call mockAPICall) bool {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/node-types":
			writeOK(w, http.StatusOK, map[string]any{
				"param_validation_mode": "warn",
				"node_types": []any{
					map[string]any{"node_type": "xflow.http", "node_version": 1, "schema": map[string]any{"type": "object"}},
				},
			})
			return true
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/node-types/"):
			writeOK(w, http.StatusOK, map[string]any{"node_type": "xflow.http", "type": "object"})
			return true
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/validate":
			writeOK(w, http.StatusOK, map[string]any{
				"valid": true, "compile_errors": []any{}, "param_issues": []any{}, "warnings": []any{},
			})
			return true
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows":
			writeOK(w, http.StatusCreated, map[string]any{"workflow_id": "wf-new"})
			return true
		case r.Method == http.MethodPut && r.URL.Path == "/v1/workflows/wf-1":
			writeOK(w, http.StatusOK, map[string]any{"workflow_id": "wf-1"})
			return true
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/wf-1/rollback":
			writeOK(w, http.StatusOK, map[string]any{"workflow_id": "wf-1", "version": "v1"})
			return true
		}
		return false
	}

	responses, stderr := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_list_node_types", map[string]any{"format": "jsonschema"}),
		toolCall(2, "xflow_get_node_schema", map[string]any{"types": []string{"xflow.http", "xflow.if"}, "format": "jsonschema"}),
		toolCall(3, "xflow_validate_workflow", map[string]any{"workflow": map[string]any{"name": "wf", "nodes": []any{}}}),
		toolCall(4, "xflow_save_workflow", map[string]any{"workflow": map[string]any{"name": "wf", "nodes": []any{}}, "workflow_id": "wf-1"}),
		toolCall(5, "xflow_rollback_workflow", map[string]any{"workflow_id": "wf-1", "version": "v1"}),
		toolCall(6, "xflow_save_workflow", map[string]any{"workflow": map[string]any{"name": "wf", "nodes": []any{}}}),
	)
	if t.Failed() {
		t.Logf("stderr: %s", stderr)
	}
	if len(responses) != 6 {
		t.Fatalf("responses = %d, want 6", len(responses))
	}
	for i, resp := range responses {
		if _, isErr := toolPayload(t, resp); isErr {
			t.Fatalf("call %d failed: %#v", i+1, resp)
		}
	}

	var sawValidate, sawCreate, sawReplace, sawRollback bool
	for _, call := range api.calls() {
		switch {
		case call.path == "/v1/workflows/validate":
			sawValidate = true
		case call.method == http.MethodPost && call.path == "/v1/workflows":
			sawCreate = true
		case call.method == http.MethodPut && call.path == "/v1/workflows/wf-1":
			sawReplace = true
		case strings.HasSuffix(call.path, "/rollback"):
			sawRollback = true
		}
	}
	if !sawValidate || !sawCreate || !sawReplace || !sawRollback {
		t.Fatalf("requests validate=%v create=%v replace=%v rollback=%v", sawValidate, sawCreate, sawReplace, sawRollback)
	}
}

func TestSaveWorkflowRefusesInvalidDefinition(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, call mockAPICall) bool {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/validate" {
			writeOK(w, http.StatusOK, map[string]any{
				"valid": false,
				"compile_errors": []any{
					map[string]any{"code": "workflow_compile_failed", "message": "boom"},
				},
				"param_issues": []any{},
				"warnings":     []any{},
			})
			return true
		}
		return false
	}
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_save_workflow", map[string]any{"workflow": map[string]any{"name": "wf", "nodes": []any{}}}),
	)
	payload, isErr := toolPayload(t, responses[0])
	if !isErr || payload["code"] != "workflow_invalid" {
		t.Fatalf("payload = %#v, want a workflow_invalid tool error", payload)
	}
	if _, ok := payload["details"].(map[string]any); !ok {
		t.Fatalf("validation report missing from details: %#v", payload)
	}
	for _, call := range api.calls() {
		if call.path == "/v1/workflows" || strings.HasPrefix(call.path, "/v1/workflows/") && call.method == http.MethodPut {
			t.Fatalf("an invalid definition reached a save route: %+v", call)
		}
	}
}

func TestGetNodeSchemaBatchLimit(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_get_node_schema", map[string]any{
			"types": []string{"a", "b", "c", "d", "e", "f"},
		}),
	)
	payload, isErr := toolPayload(t, responses[0])
	if !isErr || payload["code"] != "invalid_arguments" {
		t.Fatalf("payload = %#v, want invalid_arguments", payload)
	}
	if len(api.calls()) != 0 {
		t.Fatalf("an oversized batch reached the API: %+v", api.calls())
	}
}

func TestResourcesOverStdio(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, call mockAPICall) bool {
		switch r.URL.Path {
		case "/v1/schemas/workflow.json":
			writeOK(w, http.StatusOK, map[string]any{"type": "object", "title": "WorkflowDef"})
			return true
		case "/v1/expressions/reference":
			writeOK(w, http.StatusOK, map[string]any{"title": "expr", "functions": []any{"len"}})
			return true
		}
		return false
	}
	responses, stderr := runStdio(t, []string{"--api", api.srv.URL},
		rpc(1, "resources/list", nil),
		rpc(2, "resources/read", map[string]any{"uri": workflowSchemaURI}),
		rpc(3, "resources/read", map[string]any{"uri": expressionReferenceURI}),
		rpc(4, "resources/read", map[string]any{"uri": exampleURIPrefix + "order-with-pindata"}),
		rpc(5, "resources/read", map[string]any{"uri": "xflow://examples/../secret"}),
	)
	if t.Failed() {
		t.Logf("stderr: %s", stderr)
	}
	if len(responses) != 5 {
		t.Fatalf("responses = %d, want 5", len(responses))
	}
	list := responses[0]["result"].(map[string]any)
	resources, _ := list["resources"].([]any)
	if len(resources) < 3 {
		t.Fatalf("resources = %#v, want the schema, reference and examples", list)
	}
	for i := 1; i <= 3; i++ {
		result, ok := responses[i]["result"].(map[string]any)
		if !ok {
			t.Fatalf("resource %d has no result: %#v", i, responses[i])
		}
		contents, _ := result["contents"].([]any)
		if len(contents) != 1 {
			t.Fatalf("resource %d contents = %#v", i, result)
		}
		body := contents[0].(map[string]any)
		if text, _ := body["text"].(string); strings.TrimSpace(text) == "" {
			t.Fatalf("resource %d has an empty body", i)
		}
	}
	if _, ok := responses[4]["error"].(map[string]any); !ok {
		t.Fatalf("traversal resource did not error: %#v", responses[4])
	}
}
