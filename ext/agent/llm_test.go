package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xbcio/xflow/types"
)

func TestLLMStructuredOutput(t *testing.T) {
	var gotRequest map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("path = %q, want /v1/chat/completions", r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&gotRequest); err != nil {
			t.Errorf("decode request: %v", err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, llmSuccessBody(`{"city":"Paris","temp":21}`, 12, 7, "stop"))
	}))
	defer server.Close()

	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"city": map[string]any{"type": "string"},
			"temp": map[string]any{"type": "number"},
		},
		"required":             []any{"city", "temp"},
		"additionalProperties": false,
	}
	node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
	input := &types.Input{Params: map[string]any{
		"endpoint":        server.URL + "/v1",
		"model":           "mock-model",
		"system_prompt":   "You answer as JSON.",
		"prompt":          "Weather in Paris?",
		"temperature":     0.2,
		"max_tokens":      128,
		"response_schema": schema,
	}}

	output, err := node.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	// Request shape.
	if gotRequest["model"] != "mock-model" {
		t.Fatalf("request model = %v", gotRequest["model"])
	}
	if gotRequest["temperature"] != 0.2 {
		t.Fatalf("request temperature = %v", gotRequest["temperature"])
	}
	if gotRequest["max_tokens"] != float64(128) {
		t.Fatalf("request max_tokens = %v", gotRequest["max_tokens"])
	}
	messages, ok := gotRequest["messages"].([]any)
	if !ok || len(messages) != 2 {
		t.Fatalf("request messages = %#v, want 2 entries", gotRequest["messages"])
	}
	if role := messages[0].(map[string]any)["role"]; role != "system" {
		t.Fatalf("first message role = %v", role)
	}
	if role := messages[1].(map[string]any)["role"]; role != "user" {
		t.Fatalf("second message role = %v", role)
	}
	format, ok := gotRequest["response_format"].(map[string]any)
	if !ok || format["type"] != "json_schema" {
		t.Fatalf("response_format = %#v", gotRequest["response_format"])
	}

	// Output shape and schema projection.
	if got := output.Data["content"]; got != `{"city":"Paris","temp":21}` {
		t.Fatalf("content = %v", got)
	}
	jsonValue, ok := output.Data["json"].(map[string]any)
	if !ok || jsonValue["city"] != "Paris" || jsonValue["temp"] != float64(21) {
		t.Fatalf("json = %#v", output.Data["json"])
	}
	if output.Data["model"] != "mock-model" || output.Data["finish_reason"] != "stop" {
		t.Fatalf("model/finish_reason = %v/%v", output.Data["model"], output.Data["finish_reason"])
	}
	usage := output.Data["usage"].(map[string]any)
	if usage["prompt_tokens"] != 12 || usage["completion_tokens"] != 7 || usage["total_tokens"] != 19 {
		t.Fatalf("usage = %#v", usage)
	}
	if usage["estimated_cost_usd"] != float64(0) {
		t.Fatalf("estimated_cost_usd = %v", usage["estimated_cost_usd"])
	}
}

func TestLLMSchemaViolation(t *testing.T) {
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"city": map[string]any{"type": "string"},
			"temp": map[string]any{"type": "number"},
		},
		"required":             []any{"city", "temp"},
		"additionalProperties": false,
	}
	tests := []struct {
		name    string
		content string
	}{
		{name: "invalid json", content: "not-json"},
		{name: "wrong type", content: `{"city":1,"temp":21}`},
		{name: "missing required", content: `{"city":"Paris"}`},
		{name: "extra property", content: `{"city":"Paris","temp":21,"extra":true}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(w, http.StatusOK, llmSuccessBody(tt.content, 1, 1, "stop"))
			}))
			defer server.Close()

			node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
			_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
				"endpoint":        server.URL,
				"model":           "mock-model",
				"prompt":          "x",
				"response_schema": schema,
			}})
			classified := assertCode(t, err, "llm_schema_violation")
			if !classified.Permanent {
				t.Fatalf("schema violation should be permanent: %#v", classified)
			}
		})
	}
}

func TestValidateJSONSchemaSubset(t *testing.T) {
	tests := []struct {
		name    string
		schema  map[string]any
		value   any
		wantErr bool
	}{
		{
			name:   "enum and items pass",
			schema: map[string]any{"type": "array", "items": map[string]any{"type": "string", "enum": []any{"a", "b"}}},
			value:  []any{"a", "b"},
		},
		{
			name:    "enum rejects",
			schema:  map[string]any{"type": "array", "items": map[string]any{"type": "string", "enum": []any{"a", "b"}}},
			value:   []any{"a", "c"},
			wantErr: true,
		},
		{
			name:   "integer accepts whole number",
			schema: map[string]any{"type": "integer"},
			value:  float64(3),
		},
		{
			name:    "integer rejects fraction",
			schema:  map[string]any{"type": "integer"},
			value:   3.5,
			wantErr: true,
		},
		{
			name:   "additional properties schema",
			schema: map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
			value:  map[string]any{"a": "x"},
		},
		{
			name:    "additional properties schema rejects",
			schema:  map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
			value:   map[string]any{"a": 1},
			wantErr: true,
		},
		{
			name:    "unsupported type",
			schema:  map[string]any{"type": "funky"},
			value:   "x",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateJSONSchema(tt.schema, tt.value, "$")
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateJSONSchema() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestLLMBudgetPreCallDoesNotDispatch(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writeJSON(w, http.StatusOK, llmSuccessBody("ok", 1, 1, "stop"))
	}))
	defer server.Close()

	node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
	_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"endpoint":   server.URL,
		"model":      "mock-model",
		"prompt":     "x",
		"max_tokens": 100,
		"budget":     map[string]any{"max_tokens": 50},
	}})
	assertCode(t, err, "llm_budget_exceeded")
	if calls.Load() != 0 {
		t.Fatalf("provider was called %d times, want 0", calls.Load())
	}
}

func TestLLMBudgetPostCall(t *testing.T) {
	tests := []struct {
		name            string
		budget          map[string]any
		promptTokens    int
		completionToken int
	}{
		{
			name:            "token cap",
			budget:          map[string]any{"max_tokens": 100},
			promptTokens:    100,
			completionToken: 100,
		},
		{
			name: "cost cap",
			budget: map[string]any{
				"max_cost_usd":       1.0,
				"input_cost_per_1k":  1.0,
				"output_cost_per_1k": 1.0,
			},
			promptTokens:    1000,
			completionToken: 1000,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeJSON(w, http.StatusOK, llmSuccessBody("ok", tt.promptTokens, tt.completionToken, "stop"))
			}))
			defer server.Close()

			node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
			_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
				"endpoint": server.URL,
				"model":    "mock-model",
				"prompt":   "x",
				"budget":   tt.budget,
			}})
			assertCode(t, err, "llm_budget_exceeded")
		})
	}
}

func TestLLMCredentialMissing(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writeJSON(w, http.StatusOK, llmSuccessBody("ok", 1, 1, "stop"))
	}))
	defer server.Close()

	node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
	_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"endpoint":   server.URL,
		"model":      "mock-model",
		"prompt":     "x",
		"credential": "openai",
	}})
	classified := assertCode(t, err, "llm_credential_missing")
	if strings.Contains(classified.Message, "sk-") {
		t.Fatalf("credential error leaked a secret-like value: %s", classified.Message)
	}
	if calls.Load() != 0 {
		t.Fatalf("provider was called %d times, want 0", calls.Load())
	}
}

func TestLLMCredentialBearerAndRedaction(t *testing.T) {
	const secret = "sk-test-secret"
	t.Run("valid credential becomes bearer", func(t *testing.T) {
		var gotAuth string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			writeJSON(w, http.StatusOK, llmSuccessBody("ok", 1, 1, "stop"))
		}))
		defer server.Close()

		node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
		input := credentialInput("openai", map[string]any{"api_key": secret})
		input.Params = map[string]any{
			"endpoint":   server.URL,
			"model":      "mock-model",
			"prompt":     "x",
			"credential": "openai",
		}
		output, err := node.Execute(context.Background(), input)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if gotAuth != "Bearer "+secret {
			t.Fatalf("Authorization = %q", gotAuth)
		}
		if strings.Contains(output.Data["content"].(string), secret) {
			t.Fatalf("output leaked the credential")
		}
	})

	t.Run("provider error body is redacted", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "invalid key "+secret, http.StatusUnauthorized)
		}))
		defer server.Close()

		node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
		input := credentialInput("openai", map[string]any{"token": secret})
		input.Params = map[string]any{
			"endpoint":   server.URL,
			"model":      "mock-model",
			"prompt":     "x",
			"credential": "openai",
		}
		_, err := node.Execute(context.Background(), input)
		classified := assertCode(t, err, "llm_unauthorized")
		if strings.Contains(classified.Message, secret) {
			t.Fatalf("error message leaked the credential: %s", classified.Message)
		}
	})
}

func TestLLMStatusClassification(t *testing.T) {
	tests := []struct {
		status    int
		code      string
		retryable bool
	}{
		{status: http.StatusTooManyRequests, code: "llm_rate_limited", retryable: true},
		{status: http.StatusBadRequest, code: "llm_request_rejected", retryable: false},
		{status: http.StatusInternalServerError, code: "llm_provider_unavailable", retryable: true},
	}
	for _, tt := range tests {
		t.Run(http.StatusText(tt.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "provider says no", tt.status)
			}))
			defer server.Close()

			node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
			_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
				"endpoint": server.URL,
				"model":    "mock-model",
				"prompt":   "x",
			}})
			classified := assertCode(t, err, tt.code)
			if classified.Retryable != tt.retryable {
				t.Fatalf("Retryable = %t, want %t", classified.Retryable, tt.retryable)
			}
			if classified.Permanent == tt.retryable {
				t.Fatalf("Permanent = %t, want %t", classified.Permanent, !tt.retryable)
			}
		})
	}
}

func TestLLMRequiresPromptOrMessages(t *testing.T) {
	node := &LLMNode{}
	tests := []struct {
		name   string
		params map[string]any
	}{
		{name: "nothing", params: map[string]any{"endpoint": "https://example.com/v1", "model": "m"}},
		{name: "system only", params: map[string]any{"endpoint": "https://example.com/v1", "model": "m", "system_prompt": "s"}},
		{name: "empty messages", params: map[string]any{"endpoint": "https://example.com/v1", "model": "m", "messages": []any{}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := node.Execute(context.Background(), &types.Input{Params: tt.params})
			assertCode(t, err, "llm_prompt_required")
		})
	}
}

func TestLLMEgressBlocksLoopbackMetadataAndDNS(t *testing.T) {
	t.Run("loopback literal", func(t *testing.T) {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			writeJSON(w, http.StatusOK, llmSuccessBody("ok", 1, 1, "stop"))
		}))
		defer server.Close()

		node := (&LLMNode{}).SetEgressPolicy(rawHTTPPolicy())
		_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
			"endpoint": server.URL,
			"model":    "mock-model",
			"prompt":   "x",
		}})
		assertCode(t, err, "llm_egress_blocked")
		if calls.Load() != 0 {
			t.Fatalf("loopback server was called %d times, want 0", calls.Load())
		}
	})

	t.Run("cloud metadata", func(t *testing.T) {
		node := (&LLMNode{}).SetEgressPolicy(rawHTTPPolicy())
		_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
			"endpoint": "http://169.254.169.254/latest/meta-data",
			"model":    "mock-model",
			"prompt":   "x",
		}})
		assertCode(t, err, "llm_egress_blocked")
	})

	t.Run("hostname resolving to loopback", func(t *testing.T) {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			writeJSON(w, http.StatusOK, llmSuccessBody("ok", 1, 1, "stop"))
		}))
		defer server.Close()

		endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1) + "/v1"
		node := (&LLMNode{}).SetEgressPolicy(rawHTTPPolicy())
		_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
			"endpoint": endpoint,
			"model":    "mock-model",
			"prompt":   "x",
		}})
		assertCode(t, err, "llm_egress_blocked")
		if calls.Load() != 0 {
			t.Fatalf("DNS name server was called %d times, want 0", calls.Load())
		}
	})
}

func TestLLMRejectsRedirects(t *testing.T) {
	var redirected atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/other" {
			redirected.Add(1)
			writeJSON(w, http.StatusOK, llmSuccessBody("ok", 1, 1, "stop"))
			return
		}
		http.Redirect(w, r, "/other", http.StatusFound)
	}))
	defer server.Close()

	node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
	_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"endpoint": server.URL,
		"model":    "mock-model",
		"prompt":   "x",
	}})
	assertCode(t, err, "llm_redirect_not_allowed")
	if redirected.Load() != 0 {
		t.Fatalf("redirect target was requested %d times", redirected.Load())
	}
}

func TestLLMRuntimeEgressAllowlist(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, llmSuccessBody("ok", 1, 1, "stop"))
	}))
	defer server.Close()

	node := &LLMNode{}
	input := &types.Input{
		Runtime: &types.Runtime{Vars: map[string]any{
			"egress": map[string]any{
				"allowed_hosts":     []any{"127.0.0.1"},
				"allow_private_ips": true,
				"allow_raw_http":    true,
			},
		}},
		Params: map[string]any{
			"endpoint": server.URL,
			"model":    "mock-model",
			"prompt":   "x",
		},
	}
	if _, err := node.Execute(context.Background(), input); err != nil {
		t.Fatalf("runtime egress allowlist was not honored: %v", err)
	}
}

func TestLLMRejectsOversizedResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bytes.Repeat([]byte("x"), int(MaxHTTPResponseBytes)+1))
	}))
	defer server.Close()

	node := (&LLMNode{}).SetEgressPolicy(loopbackPolicy())
	_, err := node.Execute(context.Background(), &types.Input{Params: map[string]any{
		"endpoint": server.URL,
		"model":    "mock-model",
		"prompt":   "x",
	}})
	assertCode(t, err, "llm_response_too_large")
}
