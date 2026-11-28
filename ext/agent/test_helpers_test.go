package agent

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/types"
)

// loopbackPolicy is the explicit allowlist a mock server test uses. It permits
// http://127.0.0.1 and http://localhost only; production defaults remain the
// secure zero policy.
func loopbackPolicy() *netguard.DialPolicy {
	return &netguard.DialPolicy{
		AllowHosts:      []string{"127.0.0.1", "localhost"},
		AllowPrivateIPs: true,
		AllowRawHTTP:    true,
	}
}

func rawHTTPPolicy() *netguard.DialPolicy {
	return &netguard.DialPolicy{AllowRawHTTP: true}
}

func classifiedError(t *testing.T, err error) *types.ClassifiedError {
	t.Helper()
	var classified *types.ClassifiedError
	if !errors.As(err, &classified) {
		t.Fatalf("error = %v (%T), want *types.ClassifiedError", err, err)
	}
	return classified
}

func assertCode(t *testing.T, err error, want string) *types.ClassifiedError {
	t.Helper()
	classified := classifiedError(t, err)
	if classified.Code != want {
		t.Fatalf("error code = %q, want %q (message: %s)", classified.Code, want, classified.Message)
	}
	return classified
}

func credentialInput(name string, credential map[string]any) *types.Input {
	input := &types.Input{}
	input.SetCredentialResolver(func(_ namespace.Namespace, requested string) map[string]any {
		if requested == name {
			return credential
		}
		return nil
	})
	return input
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func llmSuccessBody(content string, promptTokens, completionTokens int, finishReason string) map[string]any {
	return map[string]any{
		"model": "mock-model",
		"choices": []any{
			map[string]any{
				"message":       map[string]any{"role": "assistant", "content": content},
				"finish_reason": finishReason,
			},
		},
		"usage": map[string]any{
			"prompt_tokens":     promptTokens,
			"completion_tokens": completionTokens,
			"total_tokens":      promptTokens + completionTokens,
		},
	}
}

func mcpResultBody(result map[string]any) map[string]any {
	return map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"result":  result,
	}
}
