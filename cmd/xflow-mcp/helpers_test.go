package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// mockAPICall is one recorded /v1 request.
type mockAPICall struct {
	method string
	path   string
	query  map[string]string
	header http.Header
	body   []byte
}

// mockAPI is an httptest /v1 server. The default handler answers every route
// the eight tools use; a test can override individual routes with custom.
type mockAPI struct {
	t      *testing.T
	srv    *httptest.Server
	custom func(w http.ResponseWriter, r *http.Request, call mockAPICall) bool

	mu   sync.Mutex
	seen []mockAPICall
}

func newMockAPI(t *testing.T) *mockAPI {
	t.Helper()
	m := &mockAPI{t: t}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *mockAPI) serveHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		m.t.Errorf("mock api: read body: %v", err)
		return
	}
	call := mockAPICall{
		method: r.Method,
		path:   r.URL.Path,
		query:  map[string]string{},
		header: r.Header.Clone(),
		body:   body,
	}
	for k, v := range r.URL.Query() {
		call.query[k] = strings.Join(v, ",")
	}
	m.mu.Lock()
	m.seen = append(m.seen, call)
	m.mu.Unlock()

	if m.custom != nil && m.custom(w, r, call) {
		return
	}
	m.defaultHandler(w, r)
}

func (m *mockAPI) defaultHandler(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/v1/workflows":
		writeOK(w, http.StatusOK, map[string]any{
			"list": []any{
				map[string]any{"id": "wf-1", "name": "demo", "version": "v1", "description": "demo workflow"},
			},
			"total": 1,
		})
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/v1/workflows/"):
		id := strings.TrimPrefix(path, "/v1/workflows/")
		writeOK(w, http.StatusOK, map[string]any{
			"id":          id,
			"name":        "demo",
			"version":     "v1",
			"description": "demo workflow",
			"entry_nodes": []any{"start"},
			"params_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"order": map[string]any{"type": "string"},
				},
				"required": []any{"order"},
			},
		})
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/execute"):
		if r.URL.Query().Get("wait") != "" {
			writeOK(w, http.StatusOK, successDetail("exec-1"))
			return
		}
		writeOK(w, http.StatusCreated, map[string]any{"execution_id": "exec-1", "status": "running"})
	case r.Method == http.MethodGet && strings.HasSuffix(path, "/wait"):
		writeOK(w, http.StatusOK, successDetail(executionIDFromPath(path)))
	case r.Method == http.MethodGet && path == "/v1/executions":
		writeOK(w, http.StatusOK, map[string]any{
			"list": []any{
				map[string]any{
					"execution_id": "exec-9",
					"workflow_id":  "wf-1",
					"status":       "failed",
					"error":        "boom",
				},
			},
			"total": 1,
		})
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/v1/executions/"):
		writeOK(w, http.StatusOK, successDetail(executionIDFromPath(path)))
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/signals"):
		writeOK(w, http.StatusOK, map[string]any{
			"accepted": true, "outcome": "delivered", "resumed": true,
		})
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/cancel"):
		writeOK(w, http.StatusOK, map[string]any{"canceled": true})
	default:
		writeFail(w, http.StatusNotFound, "route_not_found", "no route", nil)
	}
}

func executionIDFromPath(path string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	// v1/executions/{id}[/wait]
	if len(parts) >= 3 && parts[0] == "v1" && parts[1] == "executions" {
		return parts[2]
	}
	return ""
}

func successDetail(id string) map[string]any {
	if id == "" {
		id = "exec-1"
	}
	return map[string]any{
		"execution_id":  id,
		"workflow_id":   "wf-1",
		"status":        "success",
		"output":        map[string]any{"message": "done"},
		"terminal_node": "end",
		"nodes": []any{
			map[string]any{"name": "start", "status": "success", "output": map[string]any{"message": "done"}},
			map[string]any{"name": "end", "status": "success", "output": map[string]any{"message": "done"}},
		},
	}
}

func writeOK(w http.ResponseWriter, status int, data any) {
	writeEnvelope(w, status, map[string]any{
		"success": true,
		"code":    "200",
		"message": "ok",
		"data":    data,
	})
}

func writeFail(w http.ResponseWriter, status int, code, message string, extra map[string]any) {
	env := map[string]any{
		"success":   false,
		"code":      code,
		"message":   message,
		"retryable": status == http.StatusTooManyRequests || status >= 500,
		"trace_id":  "trace-test",
	}
	for k, v := range extra {
		env[k] = v
	}
	writeEnvelope(w, status, env)
}

func writeEnvelope(w http.ResponseWriter, status int, env map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(env)
}

func (m *mockAPI) calls() []mockAPICall {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]mockAPICall(nil), m.seen...)
}

func (m *mockAPI) callsFor(path string) []mockAPICall {
	var out []mockAPICall
	for _, call := range m.calls() {
		if call.path == path {
			out = append(out, call)
		}
	}
	return out
}

func (m *mockAPI) firstCall(path string) mockAPICall {
	m.t.Helper()
	calls := m.callsFor(path)
	if len(calls) == 0 {
		m.t.Fatalf("mock api saw no request for %s; saw %+v", path, m.calls())
	}
	return calls[0]
}

// clearMCPEnv removes ambient configuration so a developer's shell does not
// change what the test exercises.
func clearMCPEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"XFLOW_API", "XFLOW_API_ADDR", "XFLOW_TOKEN", "XFLOW_API_TOKEN",
		"XFLOW_MCP_HTTP_TOKEN",
	} {
		t.Setenv(key, "")
	}
}

// rpc builds one JSON-RPC request message.
func rpc(id int, method string, params any) map[string]any {
	msg := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		msg["params"] = params
	}
	return msg
}

// notification builds one JSON-RPC notification message.
func notification(method string, params any) map[string]any {
	msg := map[string]any{"jsonrpc": "2.0", "method": method}
	if params != nil {
		msg["params"] = params
	}
	return msg
}

func toolCall(id int, name string, args map[string]any) map[string]any {
	return rpc(id, "tools/call", map[string]any{"name": name, "arguments": args})
}

// runStdio feeds messages to run() over stdio and returns the decoded
// responses plus stderr.
func runStdio(t *testing.T, args []string, messages ...map[string]any) ([]map[string]any, string) {
	t.Helper()
	var input bytes.Buffer
	for _, msg := range messages {
		raw, err := json.Marshal(msg)
		if err != nil {
			t.Fatalf("encode message: %v", err)
		}
		input.Write(raw)
		input.WriteByte('\n')
	}
	var stdout, stderr bytes.Buffer
	code := run(args, &input, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run exited %d\nstderr:\n%s", code, stderr.String())
	}
	dec := json.NewDecoder(&stdout)
	dec.UseNumber()
	var responses []map[string]any
	for {
		var resp map[string]any
		err := dec.Decode(&resp)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("decode response: %v\nraw:\n%s", err, stdout.String())
		}
		responses = append(responses, resp)
	}
	return responses, stderr.String()
}

// toolPayload splits a tools/call response into its structured payload and the
// isError flag. The content text is what every MCP client sees, so it is parsed
// too — a test failure here means the model would see invalid JSON.
func toolPayload(t *testing.T, resp map[string]any) (map[string]any, bool) {
	t.Helper()
	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("response has no result object: %#v", resp)
	}
	content, ok := result["content"].([]any)
	if !ok || len(content) == 0 {
		t.Fatalf("response has no content: %#v", result)
	}
	first, ok := content[0].(map[string]any)
	if !ok || first["type"] != "text" {
		t.Fatalf("content[0] is not a text block: %#v", content[0])
	}
	text, ok := first["text"].(string)
	if !ok {
		t.Fatalf("content[0].text is not a string: %#v", first["text"])
	}
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	var payload map[string]any
	if err := dec.Decode(&payload); err != nil {
		t.Fatalf("content text is not valid JSON: %v\n%s", err, text)
	}
	isErr, _ := result["isError"].(bool)
	return payload, isErr
}

func toolResponseText(t *testing.T, resp map[string]any) string {
	t.Helper()
	result := resp["result"].(map[string]any)
	content := result["content"].([]any)
	return content[0].(map[string]any)["text"].(string)
}

func decodeBody(t *testing.T, call mockAPICall) map[string]any {
	t.Helper()
	if len(call.body) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(call.body))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		t.Fatalf("decode request body: %v\n%s", err, call.body)
	}
	return out
}

func toolNames(resp map[string]any) []string {
	result, _ := resp["result"].(map[string]any)
	tools, _ := result["tools"].([]any)
	names := make([]string, 0, len(tools))
	for _, raw := range tools {
		tool, _ := raw.(map[string]any)
		name, _ := tool["name"].(string)
		names = append(names, name)
	}
	return names
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(raw)
}

func fmtAny(v any) string { return fmt.Sprint(v) }
