package types

import (
	"net/url"
	"testing"

	"github.com/xbcio/xflow/namespace"
)

func TestResolveNamespacedCredentialNeverFallsBack(t *testing.T) {
	legacy := map[string]map[string]any{"db": {"dsn": "legacy"}}
	namespaced := map[namespace.Namespace]map[string]map[string]any{
		"tenant-a": {"db": {"dsn": "a"}},
	}
	if got := ResolveNamespacedCredential(legacy, namespaced, true, "tenant-a", "db"); got["dsn"] != "a" {
		t.Fatalf("tenant-a = %#v", got)
	}
	if got := ResolveNamespacedCredential(legacy, namespaced, true, "tenant-b", "db"); got != nil {
		t.Fatalf("tenant-b fell back to legacy: %#v", got)
	}
	if got := ResolveNamespacedCredential(legacy, nil, true, "tenant-b", "db"); got != nil {
		t.Fatalf("strict legacy leaked into tenant-b: %#v", got)
	}
	if got := ResolveNamespacedCredential(legacy, nil, false, "tenant-b", "db"); got["dsn"] != "legacy" {
		t.Fatalf("non-strict legacy = %#v", got)
	}
}

func TestCredentialPolicyHostAndPrefix(t *testing.T) {
	p := &CredentialPolicy{AllowedHosts: []string{"api.example.com", "*.trusted.test"}}
	for _, raw := range []string{"https://api.example.com/x", "https://a.trusted.test/x"} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.CheckURL(u); err != nil {
			t.Errorf("CheckURL(%s) = %v", raw, err)
		}
	}
	u, _ := url.Parse("https://evil.example.com/x")
	if err := p.CheckURL(u); err == nil {
		t.Fatal("unlisted host was allowed")
	}

	prefix := &CredentialPolicy{AllowedURLPrefixes: []string{"https://api.example.com/v1/"}}
	allowed, _ := url.Parse("https://api.example.com/v1/users")
	if err := prefix.CheckURL(allowed); err != nil {
		t.Fatalf("prefix allowed URL rejected: %v", err)
	}
	denied, _ := url.Parse("https://api.example.com/v2/users")
	if err := prefix.CheckURL(denied); err == nil {
		t.Fatal("URL outside the prefix was allowed")
	}
}

func TestCredentialPolicyNodeAndDatabaseRules(t *testing.T) {
	p := &CredentialPolicy{
		AllowedNodeTypes:  []string{"xflow.database", "xflow.supply.*"},
		AllowedOperations: []string{"select"},
		AllowedTables:     []string{"orders", "audit_*"},
		MaxInsertRows:     2,
	}
	if !p.AllowsNodeType("xflow.database") || p.AllowsNodeType("xflow.script") {
		t.Fatal("node-type policy is wrong")
	}
	if !p.AllowsNodeType("xflow.supply.http") {
		t.Fatal("wildcard node-type policy is wrong")
	}
	if !p.AllowsOperation("SELECT") || p.AllowsOperation("delete") {
		t.Fatal("operation policy is wrong")
	}
	if !p.AllowsTable("orders") || !p.AllowsTable("audit_log") || p.AllowsTable("users") {
		t.Fatal("table policy is wrong")
	}
	if p.InsertRowLimit() != 2 {
		t.Fatalf("InsertRowLimit = %d", p.InsertRowLimit())
	}
}
