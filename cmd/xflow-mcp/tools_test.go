package main

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/types"
)

func TestAllEightToolsOverStdio(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)

	responses, stderr := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_list_workflows", map[string]any{"query": "demo", "limit": 10, "page": 1}),
		toolCall(2, "xflow_get_workflow", map[string]any{"workflow_id": "wf-1"}),
		toolCall(3, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "params": map[string]any{"order": "o-1"},
			"version": "v2", "test": true, "wait_seconds": 5, "idempotency_key": "key-1",
		}),
		toolCall(4, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "entry": "start", "input": map[string]any{"a": 1}, "wait_seconds": 5,
		}),
		toolCall(5, "xflow_wait_execution", map[string]any{
			"execution_id": "exec-9", "timeout_seconds": 5, "until": "suspended",
		}),
		toolCall(6, "xflow_list_executions", map[string]any{
			"workflow_id": "wf-1", "status": "failed", "limit": 5, "page": 2,
		}),
		toolCall(7, "xflow_inspect_execution", map[string]any{"execution_id": "exec-9", "nodes": []string{"a", "b"}}),
		toolCall(8, "xflow_signal_execution", map[string]any{
			"execution_id": "exec-9", "signal_name": "approve", "data": map[string]any{"ok": true},
		}),
		toolCall(9, "xflow_cancel_execution", map[string]any{"execution_id": "exec-9"}),
	)
	if t.Failed() {
		t.Logf("stderr:\n%s", stderr)
	}
	if len(responses) != 9 {
		t.Fatalf("got %d responses, want 9", len(responses))
	}

	// 1. list workflows.
	payload, isErr := toolPayload(t, responses[0])
	if isErr {
		t.Fatalf("list_workflows failed: %#v", payload)
	}
	workflows := payload["workflows"].([]any)
	if len(workflows) != 1 || payload["total"].(json.Number).String() != "1" {
		t.Fatalf("list_workflows payload = %#v", payload)
	}
	listCall := api.firstCall("/v1/workflows")
	if listCall.query["q"] != "demo" || listCall.query["page"] != "1" || listCall.query["page_size"] != "10" {
		t.Fatalf("list_workflows query = %#v", listCall.query)
	}

	// 2. get workflow, default summary view.
	payload, isErr = toolPayload(t, responses[1])
	if isErr {
		t.Fatalf("get_workflow failed: %#v", payload)
	}
	workflow := payload["workflow"].(map[string]any)
	if workflow["id"] != "wf-1" || payload["view"] != "summary" {
		t.Fatalf("get_workflow payload = %#v", payload)
	}
	if _, ok := workflow["params_schema"].(map[string]any); !ok {
		t.Fatalf("summary view must carry params_schema: %#v", workflow)
	}
	if api.firstCall("/v1/workflows/wf-1").query["view"] != "summary" {
		t.Fatalf("get_workflow did not request view=summary: %#v", api.firstCall("/v1/workflows/wf-1").query)
	}

	// 3. Submit form: params, no entry, explicit key/version/test.
	payload, isErr = toolPayload(t, responses[2])
	if isErr {
		t.Fatalf("run_workflow submit failed: %#v", payload)
	}
	if payload["execution_id"] != "exec-1" || payload["status"] != "success" || payload["timed_out"] != false {
		t.Fatalf("run_workflow submit payload = %#v", payload)
	}
	if payload["output"] == nil {
		t.Fatalf("run_workflow must return final output: %#v", payload)
	}
	executes := api.callsFor("/v1/workflows/wf-1/execute")
	if len(executes) != 2 {
		t.Fatalf("execute calls = %d, want 2", len(executes))
	}
	submitBody := decodeBody(t, executes[0])
	if _, ok := submitBody["params"].(map[string]any); !ok {
		t.Fatalf("Submit body has no params: %#v", submitBody)
	}
	if _, ok := submitBody["entry"]; ok {
		t.Fatalf("Submit body carried an entry: %#v", submitBody)
	}
	if submitBody["version"] != "v2" || submitBody["test"] != true {
		t.Fatalf("Submit body = %#v, want version=v2 test=true", submitBody)
	}
	if got := executes[0].header.Get("Idempotency-Key"); got != "key-1" {
		t.Fatalf("Idempotency-Key = %q, want key-1", got)
	}

	// 4. Invoke form: entry plus input, no params.
	payload, isErr = toolPayload(t, responses[3])
	if isErr {
		t.Fatalf("run_workflow invoke failed: %#v", payload)
	}
	invokeBody := decodeBody(t, executes[1])
	if invokeBody["entry"] != "start" {
		t.Fatalf("Invoke body entry = %v", invokeBody["entry"])
	}
	if _, ok := invokeBody["params"]; ok {
		t.Fatalf("Invoke body carried params: %#v", invokeBody)
	}
	input, _ := invokeBody["input"].(map[string]any)
	if input["a"].(json.Number).String() != "1" {
		t.Fatalf("Invoke body input = %#v", invokeBody["input"])
	}
	if got := executes[1].header.Get("Idempotency-Key"); got == "" {
		t.Fatal("Invoke must carry an auto-generated Idempotency-Key")
	}

	// Both run calls used the execute ?wait= hold with the requested budget.
	for _, call := range executes {
		if call.query["wait"] != "5s" {
			t.Fatalf("execute query = %#v, want wait=5s", call.query)
		}
	}

	// 5. wait_execution passes until through and returns untrusted framing.
	payload, isErr = toolPayload(t, responses[4])
	if isErr {
		t.Fatalf("wait_execution failed: %#v", payload)
	}
	if payload["execution_id"] != "exec-9" || payload["status"] != "success" {
		t.Fatalf("wait_execution payload = %#v", payload)
	}
	if payload["untrusted_external_data"] != true || payload["warning"] == "" {
		t.Fatalf("wait_execution is not framed as untrusted: %#v", payload)
	}
	waitCall := api.firstCall("/v1/executions/exec-9/wait")
	if waitCall.query["until"] != "suspended" || waitCall.query["timeout"] != "5s" {
		t.Fatalf("wait_execution query = %#v", waitCall.query)
	}

	// 6. list_executions forwards both filters and paging.
	payload, isErr = toolPayload(t, responses[5])
	if isErr {
		t.Fatalf("list_executions failed: %#v", payload)
	}
	executions := payload["executions"].([]any)
	if len(executions) != 1 {
		t.Fatalf("list_executions payload = %#v", payload)
	}
	row := executions[0].(map[string]any)
	if row["workflow_id"] != "wf-1" || row["status"] != "failed" {
		t.Fatalf("list_executions row = %#v", row)
	}
	listExecCall := api.firstCall("/v1/executions")
	if listExecCall.query["workflow_id"] != "wf-1" || listExecCall.query["status"] != "failed" ||
		listExecCall.query["page"] != "2" || listExecCall.query["page_size"] != "5" {
		t.Fatalf("list_executions query = %#v", listExecCall.query)
	}

	// 7. inspect_execution filters server-side via ?nodes=.
	payload, isErr = toolPayload(t, responses[6])
	if isErr {
		t.Fatalf("inspect_execution failed: %#v", payload)
	}
	if payload["execution_id"] != "exec-9" || payload["untrusted_external_data"] != true {
		t.Fatalf("inspect_execution payload = %#v", payload)
	}
	inspectCall := api.firstCall("/v1/executions/exec-9")
	if inspectCall.query["nodes"] != "a,b" {
		t.Fatalf("inspect query = %#v, want nodes=a,b", inspectCall.query)
	}

	// 8. signal_execution generates a UUID idempotency key when omitted.
	payload, isErr = toolPayload(t, responses[7])
	if isErr {
		t.Fatalf("signal_execution failed: %#v", payload)
	}
	if payload["accepted"] != true || payload["signal_name"] != "approve" {
		t.Fatalf("signal_execution payload = %#v", payload)
	}
	key, _ := payload["idempotency_key"].(string)
	uuidV4 := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if !uuidV4.MatchString(key) {
		t.Fatalf("signal idempotency_key = %q, want a UUIDv4", key)
	}
	signalCall := api.firstCall("/v1/executions/exec-9/signals")
	if got := signalCall.header.Get("Idempotency-Key"); got != key {
		t.Fatalf("signal header key = %q, payload key = %q", got, key)
	}
	signalBody := decodeBody(t, signalCall)
	if signalBody["name"] != "approve" {
		t.Fatalf("signal body = %#v", signalBody)
	}

	// 9. cancel.
	payload, isErr = toolPayload(t, responses[8])
	if isErr {
		t.Fatalf("cancel_execution failed: %#v", payload)
	}
	if payload["canceled"] != true || payload["execution_id"] != "exec-9" {
		t.Fatalf("cancel payload = %#v", payload)
	}
	if got := api.firstCall("/v1/executions/exec-9/cancel").method; got != http.MethodPost {
		t.Fatalf("cancel method = %s, want POST", got)
	}
}

func TestRunWorkflowMutualExclusionAndValidation(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)

	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "params": map[string]any{"a": 1}, "entry": "start",
		}),
		toolCall(2, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "params": map[string]any{}, "input": map[string]any{"a": 1},
		}),
		toolCall(3, "xflow_run_workflow", map[string]any{"workflow_id": "wf-1"}),
		toolCall(4, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "input": map[string]any{"a": 1},
		}),
		toolCall(5, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "params": map[string]any{}, "wait_seconds": 61,
		}),
		toolCall(6, "xflow_get_workflow", map[string]any{"workflow_id": "wf-1", "view": "everything"}),
		toolCall(7, "xflow_wait_execution", map[string]any{"execution_id": "exec-1", "until": "whenever"}),
	)
	for i, resp := range responses {
		payload, isErr := toolPayload(t, resp)
		if !isErr {
			t.Fatalf("call %d was not an error: %#v", i+1, payload)
		}
		if payload["code"] != "invalid_arguments" {
			t.Fatalf("call %d code = %v, want invalid_arguments (%#v)", i+1, payload["code"], payload)
		}
	}
	if len(api.calls()) != 0 {
		t.Fatalf("invalid arguments reached the API: %+v", api.calls())
	}
}

func TestRunWorkflowWaitExpiryReturnsStatus(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, _ mockAPICall) bool {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/execute") && r.URL.Query().Get("wait") != "" {
			writeOK(w, http.StatusAccepted, map[string]any{
				"execution_id": "exec-1",
				"status":       "running",
				"timed_out":    true,
			})
			return true
		}
		if strings.HasSuffix(r.URL.Path, "/wait") {
			writeOK(w, http.StatusAccepted, map[string]any{
				"execution_id": executionIDFromPath(r.URL.Path),
				"status":       "running",
				"timed_out":    true,
			})
			return true
		}
		return false
	}

	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "params": map[string]any{}, "wait_seconds": 1,
		}),
		toolCall(2, "xflow_wait_execution", map[string]any{
			"execution_id": "exec-9", "timeout_seconds": 1,
		}),
	)
	for i, resp := range responses {
		payload, isErr := toolPayload(t, resp)
		if isErr {
			t.Fatalf("call %d failed: %#v", i+1, payload)
		}
		if payload["timed_out"] != true {
			t.Fatalf("call %d timed_out = %v, want true (%#v)", i+1, payload["timed_out"], payload)
		}
		if payload["status"] != "running" {
			t.Fatalf("call %d status = %v, want running", i+1, payload["status"])
		}
		if payload["untrusted_external_data"] != true {
			t.Fatalf("call %d is not framed as untrusted", i+1)
		}
		if _, ok := payload["output"]; ok {
			t.Fatalf("call %d reported output on timeout: %#v", i+1, payload)
		}
	}
}

func TestToolResultIsStructurallyTruncatedAndSanitized(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	bigOutput := strings.Repeat("A", 40000) + "\x07hidden"
	api.custom = func(w http.ResponseWriter, r *http.Request, _ mockAPICall) bool {
		if strings.HasSuffix(r.URL.Path, "/wait") {
			nodes := make([]any, 0, 300)
			for i := 0; i < 300; i++ {
				nodes = append(nodes, map[string]any{
					"name":   "node-" + strings.Repeat("x", 20),
					"status": "success",
					"output": map[string]any{"value": strings.Repeat("v", 100)},
				})
			}
			writeOK(w, http.StatusOK, map[string]any{
				"execution_id":  "exec-big",
				"workflow_id":   "wf-1",
				"status":        "success",
				"output":        bigOutput,
				"terminal_node": "end",
				"nodes":         nodes,
			})
			return true
		}
		return false
	}

	responses, _ := runStdio(t, []string{"--api", api.srv.URL, "--max-tool-bytes", "4096"},
		toolCall(1, "xflow_wait_execution", map[string]any{"execution_id": "exec-big", "timeout_seconds": 5}),
	)
	text := toolResponseText(t, responses[0])
	if len(text) > 4096 {
		t.Fatalf("tool content is %d bytes, want <= 4096", len(text))
	}
	if strings.ContainsRune(text, '\x07') {
		t.Fatal("control characters were not stripped from untrusted output")
	}
	payload, isErr := toolPayload(t, responses[0])
	if isErr {
		t.Fatalf("wait_execution failed: %#v", payload)
	}
	if payload["untrusted_external_data"] != true || payload["warning"] != untrustedWarning {
		t.Fatalf("missing untrusted framing: %#v", payload)
	}
	if payload["execution_id"] != "exec-big" || payload["status"] != "success" {
		t.Fatalf("core fields were not preserved: %#v", payload)
	}
	if payload["_truncated"] != true {
		t.Fatalf("payload is not marked truncated: %#v", payload)
	}
	original, _ := payload["_original_bytes"].(json.Number)
	if original == "" || original.String() == "0" {
		t.Fatalf("_original_bytes = %v", payload["_original_bytes"])
	}
	output, ok := payload["output"].(map[string]any)
	if !ok {
		t.Fatalf("oversized output leaf was not replaced by a marker: %#v", payload["output"])
	}
	if output["_truncated"] != true {
		t.Fatalf("output marker = %#v", output)
	}
	if _, ok := output["_preview"].(string); !ok {
		t.Fatalf("output marker has no preview: %#v", output)
	}
	// structuredContent is the same bounded document.
	structured := responses[0]["result"].(map[string]any)["structuredContent"]
	if _, ok := structured.(map[string]any); !ok {
		t.Fatalf("structuredContent = %#v", structured)
	}
}

func TestDefaultToolResultBudget(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, _ mockAPICall) bool {
		if strings.HasSuffix(r.URL.Path, "/wait") {
			writeOK(w, http.StatusOK, successDetail(executionIDFromPath(r.URL.Path)))
			return true
		}
		return false
	}
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_wait_execution", map[string]any{"execution_id": "exec-1"}),
	)
	if got := len(toolResponseText(t, responses[0])); got > defaultMaxToolBytes {
		t.Fatalf("tool content is %d bytes, want <= %d", got, defaultMaxToolBytes)
	}
}

func TestDefault16KiBTruncation(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, _ mockAPICall) bool {
		if strings.HasSuffix(r.URL.Path, "/wait") {
			writeOK(w, http.StatusOK, map[string]any{
				"execution_id": "exec-big",
				"workflow_id":  "wf-1",
				"status":       "success",
				"output":       strings.Repeat("Z", 50000),
			})
			return true
		}
		return false
	}
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_wait_execution", map[string]any{"execution_id": "exec-big"}),
	)
	text := toolResponseText(t, responses[0])
	if len(text) > defaultMaxToolBytes {
		t.Fatalf("tool content is %d bytes, want the default 16 KiB bound", len(text))
	}
	payload, isErr := toolPayload(t, responses[0])
	if isErr {
		t.Fatalf("wait_execution failed: %#v", payload)
	}
	if payload["_truncated"] != true || payload["execution_id"] != "exec-big" {
		t.Fatalf("payload = %#v", payload)
	}
	output, ok := payload["output"].(map[string]any)
	if !ok || output["_truncated"] != true {
		t.Fatalf("output = %#v, want a truncation marker", payload["output"])
	}
}

func TestRemoteErrorIsPreservedAsStructuredToolError(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	api.custom = func(w http.ResponseWriter, r *http.Request, _ mockAPICall) bool {
		if strings.HasSuffix(r.URL.Path, "/execute") {
			writeFail(w, http.StatusConflict, "workflow_concurrency_unavailable",
				"this workflow ran out of slots", map[string]any{
					"retryable": false,
					"trace_id":  "trace-abc",
					"details":   map[string]any{"limit": 3},
				})
			return true
		}
		return false
	}

	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_run_workflow", map[string]any{
			"workflow_id": "wf-1", "params": map[string]any{}, "wait_seconds": 1,
		}),
	)
	payload, isErr := toolPayload(t, responses[0])
	if !isErr {
		t.Fatalf("remote failure was not isError: %#v", payload)
	}
	if payload["code"] != "workflow_concurrency_unavailable" {
		t.Fatalf("code = %v", payload["code"])
	}
	if payload["message"] != "this workflow ran out of slots" {
		t.Fatalf("message = %v", payload["message"])
	}
	if payload["retryable"] != false {
		t.Fatalf("retryable = %v, want false", payload["retryable"])
	}
	if payload["trace_id"] != "trace-abc" {
		t.Fatalf("trace_id = %v, want trace-abc", payload["trace_id"])
	}
	details := payload["details"].(map[string]any)
	if details["limit"].(json.Number).String() != "3" {
		t.Fatalf("details = %#v", details)
	}
}

func TestGetWorkflowVersionPathAndView(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_get_workflow", map[string]any{
			"workflow_id": "wf-1", "view": "def", "version": "v1",
		}),
	)
	payload, isErr := toolPayload(t, responses[0])
	if isErr {
		t.Fatalf("get_workflow failed: %#v", payload)
	}
	if payload["view"] != "def" || payload["version"] != "v1" {
		t.Fatalf("payload = %#v", payload)
	}
	call := api.firstCall("/v1/workflows/wf-1/versions/v1")
	if call.query["view"] != "def" {
		t.Fatalf("versioned get query = %#v", call.query)
	}
}

func TestSignalWithExplicitIdempotencyKey(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_signal_execution", map[string]any{
			"execution_id": "exec-1", "signal_name": "approve", "idempotency_key": "chosen-key",
		}),
	)
	payload, isErr := toolPayload(t, responses[0])
	if isErr {
		t.Fatalf("signal failed: %#v", payload)
	}
	if payload["idempotency_key"] != "chosen-key" {
		t.Fatalf("idempotency_key = %v", payload["idempotency_key"])
	}
	if got := api.firstCall("/v1/executions/exec-1/signals").header.Get("Idempotency-Key"); got != "chosen-key" {
		t.Fatalf("header key = %q", got)
	}
}

func TestListWorkflowsPagingDefaultsAndErrors(t *testing.T) {
	clearMCPEnv(t)
	api := newMockAPI(t)
	responses, _ := runStdio(t, []string{"--api", api.srv.URL},
		toolCall(1, "xflow_list_workflows", map[string]any{"limit": -1}),
		toolCall(2, "xflow_list_executions", map[string]any{"page": -1}),
	)
	for i, resp := range responses {
		payload, isErr := toolPayload(t, resp)
		if !isErr || payload["code"] != "invalid_arguments" {
			t.Fatalf("call %d = %#v, want invalid_arguments", i+1, payload)
		}
	}
	if len(api.calls()) != 0 {
		t.Fatalf("invalid paging reached the API: %+v", api.calls())
	}
}

func TestExecutionPayloadIncludesSuspendedNodes(t *testing.T) {
	detail := engine.ExecutionDetail{
		ExecutionID: "exec-1",
		WorkflowID:  "wf-1",
		Status:      types.ExecutionStatusRunning,
		Nodes: []engine.NodeDetail{
			{Name: "approve", Status: types.NodeStatusSuspended},
			{Name: "start", Status: types.NodeStatusSuccess},
		},
	}
	payload := executionPayload(detail, false)
	if payload["untrusted_external_data"] != true {
		t.Fatalf("framing missing: %#v", payload)
	}
	suspended, ok := payload["suspended_nodes"].([]map[string]any)
	if !ok || len(suspended) != 1 || suspended[0]["name"] != "approve" {
		t.Fatalf("suspended_nodes = %#v", payload["suspended_nodes"])
	}
	if fmtAny(payload["workflow_id"]) != "wf-1" || payload["timed_out"] != false {
		t.Fatalf("payload = %#v", payload)
	}
}
