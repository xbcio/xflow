package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xbcio/xflow/types"
)

func TestMCPToolCallJSON(t *testing.T) {
	var gotRequest map[string]any
	var gotAccept string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAccept = r.Header.Get("Accept")
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		if contentType := r.Header.Get("Content-Type"); contentType != "application/json" {
			t.Errorf("Content-Type = %q", contentType)
		}
		if err := json.NewDecoder(r.Body).Decode(&gotRequest); err != nil {
			t.Errorf("decode request: %v", err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, mcpResultBody(map[string]any{
			"content": []any{
				map[string]any{"type": "text", "text": "hello"},
				map[string]any{"type": "text", "text": " world"},
			},
			"structuredContent": map[string]any{"answer": 42},
			"isError":           false,
		}))
	}))
	defer server.Close()

	node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
	output, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"server_url": server.URL + "/mcp",
		"tool":       "search",
		"arguments":  map[string]any{"query": "xflow"},
	}})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if gotRequest["jsonrpc"] != "2.0" || gotRequest["method"] != "tools/call" {
		t.Fatalf("request = %#v", gotRequest)
	}
	params := gotRequest["params"].(map[string]any)
	if params["name"] != "search" {
		t.Fatalf("params.name = %v", params["name"])
	}
	if arguments := params["arguments"].(map[string]any); arguments["query"] != "xflow" {
		t.Fatalf("params.arguments = %#v", arguments)
	}
	if !strings.Contains(gotAccept, "application/json") || !strings.Contains(gotAccept, "text/event-stream") {
		t.Fatalf("Accept = %q", gotAccept)
	}

	if got := output.Data["text"]; got != "hello world" {
		t.Fatalf("text = %v", got)
	}
	if output.Data["is_error"] != false {
		t.Fatalf("is_error = %v", output.Data["is_error"])
	}
	content := output.Data["content"].([]any)
	if len(content) != 2 {
		t.Fatalf("content length = %d", len(content))
	}
	structured := output.Data["structured_content"].(map[string]any)
	if structured["answer"] != float64(42) {
		t.Fatalf("structured_content = %#v", structured)
	}
}

func TestMCPToolSSEResponse(t *testing.T) {
	payload, err := json.Marshal(mcpResultBody(map[string]any{
		"content": []any{map[string]any{"type": "text", "text": "from sse"}},
		"isError": false,
	}))
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: message\ndata: " + string(payload) + "\n\n"))
	}))
	defer server.Close()

	node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
	output, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"server_url": server.URL,
		"tool":       "search",
	}})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if output.Data["text"] != "from sse" {
		t.Fatalf("text = %v", output.Data["text"])
	}
}

func TestMCPToolErrorMapping(t *testing.T) {
	t.Run("result isError", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, mcpResultBody(map[string]any{
				"content": []any{map[string]any{"type": "text", "text": "tool exploded"}},
				"isError": true,
			}))
		}))
		defer server.Close()

		node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
		_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
			"server_url": server.URL,
			"tool":       "search",
		}})
		classified := assertCode(t, err, "mcp_tool_error")
		if !classified.Permanent || !strings.Contains(classified.Message, "tool exploded") {
			t.Fatalf("tool error = %#v", classified)
		}
	})

	t.Run("json rpc error", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"error":   map[string]any{"code": -32602, "message": "invalid arguments"},
			})
		}))
		defer server.Close()

		node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
		_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
			"server_url": server.URL,
			"tool":       "search",
		}})
		classified := assertCode(t, err, "mcp_rpc_error")
		if !classified.Permanent || !strings.Contains(classified.Message, "invalid arguments") {
			t.Fatalf("rpc error = %#v", classified)
		}
		if code := classified.Details["code"]; code != -32602 {
			t.Fatalf("details code = %v", code)
		}
	})
}

func TestMCPToolRedactsBearerToken(t *testing.T) {
	const secret = "mcp-secret-token"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+secret {
			t.Errorf("Authorization = %q", got)
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"error":   map[string]any{"code": -32000, "message": "rejected " + secret},
		})
	}))
	defer server.Close()

	node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
	input := credentialInput("mcp", map[string]any{"token": secret})
	input.Params = map[string]any{
		"server_url": server.URL,
		"tool":       "search",
		"credential": "mcp",
	}
	_, err := node.Execute(context.Background(), input)
	classified := assertCode(t, err, "mcp_rpc_error")
	if strings.Contains(classified.Message, secret) {
		t.Fatalf("error leaked the credential: %s", classified.Message)
	}
}

func TestMCPToolResponseCap(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, mcpResultBody(map[string]any{
			"content": []any{map[string]any{"type": "text", "text": strings.Repeat("x", 512)}},
			"isError": false,
		}))
	}))
	defer server.Close()

	node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
	_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"server_url":         server.URL,
		"tool":               "search",
		"max_response_bytes": 64,
	}})
	classified := assertCode(t, err, "mcp_response_too_large")
	if !classified.Permanent {
		t.Fatalf("mcp_response_too_large should be permanent: %#v", classified)
	}
}

func TestMCPMaxResponseBytes(t *testing.T) {
	if got, err := mcpMaxResponseBytes(nil); err != nil || got != DefaultMCPMaxResponseBytes {
		t.Fatalf("default cap = %d, %v", got, err)
	}
	if got, err := mcpMaxResponseBytes(float64(MaxMCPResponseBytes * 2)); err != nil || got != MaxMCPResponseBytes {
		t.Fatalf("ceiling cap = %d, %v", got, err)
	}
	if _, err := mcpMaxResponseBytes(float64(0)); err == nil {
		t.Fatal("zero cap should be rejected")
	}
}

func TestMCPToolEgressBlocksLoopbackAndMetadata(t *testing.T) {
	t.Run("loopback literal", func(t *testing.T) {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			writeJSON(w, http.StatusOK, mcpResultBody(map[string]any{"content": []any{}}))
		}))
		defer server.Close()

		node := (&MCPToolNode{}).SetEgressPolicy(rawHTTPPolicy())
		_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
			"server_url": server.URL,
			"tool":       "search",
		}})
		assertCode(t, err, "mcp_egress_blocked")
		if calls.Load() != 0 {
			t.Fatalf("loopback server was called %d times, want 0", calls.Load())
		}
	})

	t.Run("cloud metadata", func(t *testing.T) {
		node := (&MCPToolNode{}).SetEgressPolicy(rawHTTPPolicy())
		_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
			"server_url": "http://169.254.169.254/latest/meta-data",
			"tool":       "search",
		}})
		assertCode(t, err, "mcp_egress_blocked")
	})
}

func TestMCPToolCredentialMissing(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writeJSON(w, http.StatusOK, mcpResultBody(map[string]any{"content": []any{}}))
	}))
	defer server.Close()

	node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
	_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"server_url": server.URL,
		"tool":       "search",
		"credential": "mcp",
	}})
	assertCode(t, err, "mcp_credential_missing")
	if calls.Load() != 0 {
		t.Fatalf("server was called %d times, want 0", calls.Load())
	}
}

func TestMCPToolStatusClassification(t *testing.T) {
	tests := []struct {
		status    int
		code      string
		retryable bool
	}{
		{status: http.StatusTooManyRequests, code: "mcp_rate_limited", retryable: true},
		{status: http.StatusInternalServerError, code: "mcp_server_unavailable", retryable: true},
		{status: http.StatusUnauthorized, code: "mcp_unauthorized", retryable: false},
	}
	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "server says no", tt.status)
			}))
			defer server.Close()

			node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
			_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
				"server_url": server.URL,
				"tool":       "search",
			}})
			classified := assertCode(t, err, tt.code)
			if classified.Retryable != tt.retryable {
				t.Fatalf("Retryable = %t, want %t", classified.Retryable, tt.retryable)
			}
		})
	}
}

func TestMCPToolRejectsRedirects(t *testing.T) {
	var redirected atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/other" {
			redirected.Add(1)
			writeJSON(w, http.StatusOK, mcpResultBody(map[string]any{"content": []any{}}))
			return
		}
		http.Redirect(w, r, "/other", http.StatusFound)
	}))
	defer server.Close()

	node := (&MCPToolNode{}).SetEgressPolicy(loopbackPolicy())
	_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"server_url": server.URL,
		"tool":       "search",
	}})
	assertCode(t, err, "mcp_redirect_not_allowed")
	if redirected.Load() != 0 {
		t.Fatalf("redirect target was requested %d times", redirected.Load())
	}
}
