package runner

import (
	"context"
	"strings"
	"testing"

	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/node/supply"
	"github.com/xbcio/xflow/types"
)

func apiKeyCredential() map[string]any {
	return map[string]any{"type": "api_key", "header": "X-API-Key", "value": "ak-secret"}
}

func TestPullCredentialPolicyBlocksUnlistedHostBeforeSending(t *testing.T) {
	src := newPullTestSource(t, `{"ok":true}`, "")
	pf := newPullFetcher(t, src, []string{src.host()}, func(namespace.Namespace, string) map[string]any {
		return apiKeyCredential()
	})
	pf.CredentialPolicies = map[string]types.CredentialPolicy{
		"api": {AllowedHosts: []string{"config.example.com"}},
	}

	_, _, _, err := pf.Fetch(context.Background(), supply.KeyOf(namespace.Default, "rules"),
		types.SupplyPullSource{URL: src.url(), Authentication: "api"})
	if err == nil || !strings.Contains(err.Error(), "does not allow host") {
		t.Fatalf("fetch error = %v, want a host-policy refusal", err)
	}
	if got := src.requests(); got != 0 {
		t.Fatalf("blocked credential was sent anyway: %d request(s)", got)
	}
}

func TestPullCredentialPolicyAllowsBoundHost(t *testing.T) {
	src := newPullTestSource(t, `{"ok":true}`, "")
	pf := newPullFetcher(t, src, []string{src.host()}, func(namespace.Namespace, string) map[string]any {
		return apiKeyCredential()
	})
	pf.CredentialPolicies = map[string]types.CredentialPolicy{
		"api": {
			AllowedNodeTypes: []string{types.SupplyPullNodeType},
			AllowedHosts:     []string{src.host()},
		},
	}

	if _, _, _, err := pf.Fetch(context.Background(), supply.KeyOf(namespace.Default, "rules"),
		types.SupplyPullSource{URL: src.url(), Authentication: "api"}); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if got := src.lastHeaders().Get("X-API-Key"); got != "ak-secret" {
		t.Fatalf("X-API-Key = %q, want the credential value", got)
	}
}

func TestPullNamespacedCredentialsFailClosed(t *testing.T) {
	src := newPullTestSource(t, `{"ok":true}`, "")
	pf := newPullFetcher(t, src, []string{src.host()}, nil)
	pf.NamespacedCredentials = map[namespace.Namespace]map[string]map[string]any{
		"tenant-a": {"api": apiKeyCredential()},
	}
	pf.NamespaceStrict = true

	_, _, _, err := pf.Fetch(context.Background(), supply.KeyOf("tenant-b", "rules"),
		types.SupplyPullSource{URL: src.url(), Authentication: "api"})
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("fetch error = %v, want a missing-credential refusal", err)
	}
	if got := src.requests(); got != 0 {
		t.Fatalf("cross-namespace fetch was sent: %d request(s)", got)
	}
}
