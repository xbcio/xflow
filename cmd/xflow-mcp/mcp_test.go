package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestInitializeAndToolsListOverStdio(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)

	responses, stderr := runStdio(t, []string{"--api", api.srv.URL},
		rpc(1, "initialize", map[string]any{
			"protocolVersion": "2025-06-18",
			"clientInfo":      map[string]any{"name": "test-client", "version": "1.0"},
			"capabilities":    map[string]any{},
		}),
		notification("notifications/initialized", nil),
		rpc(2, "ping", nil),
		rpc(3, "tools/list", nil),
	)
	if strings.TrimSpace(stderr) == "" {
		t.Fatal("startup diagnostics must go to stderr")
	}
	if len(responses) != 3 {
		t.Fatalf("got %d responses, want 3 (notifications must not be answered): %s", len(responses), mustJSON(t, responses))
	}

	init := responses[0]["result"].(map[string]any)
	if init["protocolVersion"] != "2025-06-18" {
		t.Fatalf("protocolVersion = %v", init["protocolVersion"])
	}
	info := init["serverInfo"].(map[string]any)
	if info["name"] != "xflow-mcp" {
		t.Fatalf("serverInfo.name = %v", info["name"])
	}
	if info["version"] == "" {
		t.Fatal("serverInfo.version is empty")
	}
	caps, ok := init["capabilities"].(map[string]any)
	if !ok {
		t.Fatalf("capabilities = %#v", init["capabilities"])
	}
	if _, ok := caps["tools"].(map[string]any); !ok {
		t.Fatalf("capabilities.tools = %#v", caps["tools"])
	}

	ping := responses[1]["result"].(map[string]any)
	if len(ping) != 0 {
		t.Fatalf("ping result = %#v, want empty object", ping)
	}

	list := responses[2]["result"].(map[string]any)
	tools, ok := list["tools"].([]any)
	if !ok {
		t.Fatalf("tools/list result has no tools array: %#v", list)
	}
	wantOrder := []string{
		"xflow_list_workflows", "xflow_get_workflow", "xflow_run_workflow", "xflow_wait_execution",
		"xflow_list_executions", "xflow_inspect_execution", "xflow_signal_execution", "xflow_cancel_execution",
		"xflow_list_node_types", "xflow_get_node_schema", "xflow_validate_workflow",
		"xflow_save_workflow", "xflow_rollback_workflow",
		"xflow_create_workflow_draft", "xflow_list_workflow_drafts",
	}
	if got := toolNames(responses[2]); !reflect.DeepEqual(got, wantOrder) {
		t.Fatalf("tools = %v, want %v", got, wantOrder)
	}

	readOnly := map[string]bool{
		"xflow_list_workflows":       true,
		"xflow_get_workflow":         true,
		"xflow_wait_execution":       true,
		"xflow_list_executions":      true,
		"xflow_inspect_execution":    true,
		"xflow_list_node_types":      true,
		"xflow_get_node_schema":      true,
		"xflow_validate_workflow":    true,
		"xflow_list_workflow_drafts": true,
	}
	for _, raw := range tools {
		tool := raw.(map[string]any)
		name := tool["name"].(string)
		if tool["description"] == "" {
			t.Errorf("%s has no description", name)
		}
		schema, ok := tool["inputSchema"].(map[string]any)
		if !ok || schema["type"] != "object" {
			t.Errorf("%s inputSchema = %#v", name, tool["inputSchema"])
		}
		if schema["additionalProperties"] != false {
			t.Errorf("%s inputSchema.additionalProperties = %v, want false", name, schema["additionalProperties"])
		}
		annotations, ok := tool["annotations"].(map[string]any)
		if !ok {
			t.Fatalf("%s has no annotations", name)
		}
		for _, key := range []string{"readOnlyHint", "destructiveHint", "idempotentHint", "openWorldHint"} {
			if _, ok := annotations[key].(bool); !ok {
				t.Errorf("%s annotations.%s = %#v, want bool", name, key, annotations[key])
			}
		}
		if got := annotations["readOnlyHint"]; got != readOnly[name] {
			t.Errorf("%s readOnlyHint = %v, want %v", name, got, readOnly[name])
		}
	}
	cancelTool := tools[7].(map[string]any)
	if cancelTool["annotations"].(map[string]any)["destructiveHint"] != true {
		t.Fatal("xflow_cancel_execution must set destructiveHint=true")
	}

	// Required fields are part of the contract an agent reads.
	required := map[string][]any{
		"xflow_get_workflow":      {"workflow_id"},
		"xflow_run_workflow":      {"workflow_id"},
		"xflow_wait_execution":    {"execution_id"},
		"xflow_inspect_execution": {"execution_id"},
		"xflow_signal_execution":  {"execution_id", "signal_name"},
		"xflow_cancel_execution":  {"execution_id"},
	}
	for _, raw := range tools {
		tool := raw.(map[string]any)
		name := tool["name"].(string)
		want, ok := required[name]
		if !ok {
			continue
		}
		got, _ := tool["inputSchema"].(map[string]any)["required"].([]any)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s required = %v, want %v", name, got, want)
		}
	}
}

func TestInitializeEchoesOlderProtocolVersion(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		rpc(1, "initialize", map[string]any{"protocolVersion": "2025-03-26"}),
	)
	result := responses[0]["result"].(map[string]any)
	if result["protocolVersion"] != "2025-03-26" {
		t.Fatalf("protocolVersion = %v, want the client's supported revision", result["protocolVersion"])
	}
}

func TestUnknownMethodAndUnknownTool(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		rpc(1, "no/such/method", nil),
		rpc(2, "tools/call", map[string]any{"name": "xflow_nope", "arguments": map[string]any{}}),
		notification("no/such/notification", nil),
	)
	if len(responses) != 2 {
		t.Fatalf("got %d responses, want 2", len(responses))
	}
	methodErr := responses[0]["error"].(map[string]any)
	if fmtAny(methodErr["code"]) != "-32601" {
		t.Fatalf("unknown method code = %v, want -32601", methodErr["code"])
	}
	toolErr := responses[1]["error"].(map[string]any)
	if fmtAny(toolErr["code"]) != "-32602" {
		t.Fatalf("unknown tool code = %v, want -32602", toolErr["code"])
	}
	if len(api.calls()) != 0 {
		t.Fatalf("unknown tool reached the API: %+v", api.calls())
	}
}

func TestReadOnlyModeFiltersAndRefusesMutatingTools(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL, "--read-only"},
		rpc(1, "tools/list", nil),
		toolCall(2, "xflow_run_workflow", map[string]any{"workflow_id": "wf-1", "params": map[string]any{}}),
		toolCall(3, "xflow_signal_execution", map[string]any{"execution_id": "exec-1", "signal_name": "approve"}),
		toolCall(4, "xflow_cancel_execution", map[string]any{"execution_id": "exec-1"}),
		toolCall(5, "xflow_save_workflow", map[string]any{"workflow": map[string]any{"name": "x", "nodes": []any{}}}),
		toolCall(6, "xflow_rollback_workflow", map[string]any{"workflow_id": "wf-1", "version": "v1"}),
		toolCall(7, "xflow_create_workflow_draft", map[string]any{"workflow_id": "wf-1", "workflow": map[string]any{"name": "x", "nodes": []any{}}}),
	)
	names := toolNames(responses[0])
	want := []string{
		"xflow_list_workflows", "xflow_get_workflow", "xflow_wait_execution",
		"xflow_list_executions", "xflow_inspect_execution",
		"xflow_list_node_types", "xflow_get_node_schema", "xflow_validate_workflow",
		"xflow_list_workflow_drafts",
	}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("read-only tools = %v, want %v", names, want)
	}
	for i, resp := range responses[1:] {
		payload, isErr := toolPayload(t, resp)
		if !isErr {
			t.Fatalf("call %d was not an error: %#v", i, payload)
		}
		if payload["code"] != "read_only_mode" {
			t.Fatalf("call %d code = %v, want read_only_mode", i, payload["code"])
		}
	}
	if len(api.calls()) != 0 {
		t.Fatalf("read-only refusals reached the API: %+v", api.calls())
	}
}

func TestJSONRPCParseError(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	input := strings.NewReader("{not json}\n")
	var stdout, stderr strings.Builder
	code := run([]string{"--api", api.srv.URL}, input, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run exited %d: %s", code, stderr.String())
	}
	var resp map[string]any
	if err := json.Unmarshal([]byte(stdout.String()), &resp); err != nil {
		t.Fatalf("decode response: %v\n%s", err, stdout.String())
	}
	errObj := resp["error"].(map[string]any)
	if fmtAny(errObj["code"]) != "-32700" {
		t.Fatalf("parse error code = %v, want -32700", errObj["code"])
	}
}
