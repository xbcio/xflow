package action_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/node"
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

func credentialPolicyInput(t *testing.T, rawURL string, policy *types.CredentialPolicy) *types.Input {
	t.Helper()
	b := node.HTTP("GET", rawURL).Auth("api")
	input := &types.Input{Params: b.RawParams().(map[string]any)}
	input.SetNamespace(namespace.Default)
	input.SetCredentialResolver(func(namespace.Namespace, string) map[string]any {
		return map[string]any{"type": "api_key", "header": "X-API-Key", "value": "ak-secret"}
	})
	input.SetCredentialPolicyResolver(func(namespace.Namespace, string) *types.CredentialPolicy {
		return policy
	})
	return input
}

func TestHTTPCredentialPolicyBlocksHostBeforeSending(t *testing.T) {
	calls := 0
	withHTTPClient(t, func(*http.Request) (*http.Response, error) {
		calls++
		return jsonResponse(200, `{"ok":true}`, nil), nil
	})
	h, ok := registry.Lookup("xflow.http")
	if !ok {
		t.Fatal("xflow.http not registered")
	}
	input := credentialPolicyInput(t, "https://api.example.com/x",
		&types.CredentialPolicy{AllowedHosts: []string{"other.example.com"}})

	_, err := h.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected a credential-policy refusal")
	}
	if !types.IsPermanent(err) {
		t.Fatalf("policy refusal must be permanent; got %v", err)
	}
	if calls != 0 {
		t.Fatalf("request was sent despite the policy: %d call(s)", calls)
	}
}

func TestHTTPCredentialPolicyRejectsRedirectToAnotherHost(t *testing.T) {
	calls := 0
	withHTTPClient(t, func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Hostname() == "api.example.com" {
			return jsonResponse(302, "", http.Header{"Location": {"https://evil.example.com/x"}}), nil
		}
		return jsonResponse(200, `{"ok":true}`, nil), nil
	})
	h, ok := registry.Lookup("xflow.http")
	if !ok {
		t.Fatal("xflow.http not registered")
	}
	input := credentialPolicyInput(t, "https://api.example.com/x",
		&types.CredentialPolicy{AllowedHosts: []string{"api.example.com"}})

	_, err := h.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected the cross-host redirect to be refused")
	}
	if !types.IsPermanent(err) {
		t.Fatalf("redirect refusal must be permanent; got %v", err)
	}
	if calls != 1 {
		t.Fatalf("credentialed request followed a cross-host redirect (%d calls)", calls)
	}
}
