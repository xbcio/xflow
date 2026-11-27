package action_test

import (
	"context"
	"strings"
	"testing"

	"github.com/xbcio/xflow/internal/netguard"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/node"
	actionimpl "github.com/xbcio/xflow/node/internal/action"
	"github.com/xbcio/xflow/node/registry"
	"github.com/xbcio/xflow/types"
)

func databaseInput(t *testing.T, b *node.DatabaseNode, policy *types.CredentialPolicy) *types.Input {
	t.Helper()
	input := &types.Input{Params: b.RawParams().(map[string]any)}
	input.SetNamespace(namespace.Default)
	input.SetCredentialResolver(func(namespace.Namespace, string) map[string]any {
		return map[string]any{"dsn": "user:pass@tcp(db:3306)/xflow", "driver": "mysql"}
	})
	input.SetCredentialPolicyResolver(func(namespace.Namespace, string) *types.CredentialPolicy {
		return policy
	})
	return input
}

func TestDatabaseAgentSafeDefaultsToReadOnly(t *testing.T) {
	netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{Enabled: true})
	t.Cleanup(func() { netguard.SetAgentSafeConfig(netguard.AgentSafeConfig{}) })

	h, ok := registry.Lookup("xflow.database")
	if !ok {
		t.Fatal("xflow.database not registered")
	}
	input := databaseInput(t, node.Database("delete", "users", "db").SetWhere(map[string]any{"id": 1}), nil)
	_, err := h.Execute(context.Background(), input)
	if err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("AgentSafe delete error = %v, want an operation refusal", err)
	}
	if !types.IsPermanent(err) {
		t.Fatalf("operation refusal must be permanent; got %v", err)
	}
}

func TestDatabaseCredentialPolicyTableAndOperation(t *testing.T) {
	h, ok := registry.Lookup("xflow.database")
	if !ok {
		t.Fatal("xflow.database not registered")
	}

	input := databaseInput(t, node.Database("select", "users", "db"),
		&types.CredentialPolicy{AllowedOperations: []string{"select"}, AllowedTables: []string{"orders"}})
	_, err := h.Execute(context.Background(), input)
	if err == nil || !strings.Contains(err.Error(), "table") {
		t.Fatalf("table policy error = %v, want a table refusal", err)
	}

	input = databaseInput(t, node.Database("update", "orders", "db").
		SetData(map[string]any{"name": "x"}).SetWhere(map[string]any{"id": 1}),
		&types.CredentialPolicy{AllowedOperations: []string{"select"}, AllowedTables: []string{"orders"}})
	_, err = h.Execute(context.Background(), input)
	if err == nil || !strings.Contains(err.Error(), "operation") {
		t.Fatalf("operation policy error = %v, want an operation refusal", err)
	}
}

func TestDatabaseCredentialPolicyInsertRowLimit(t *testing.T) {
	h, ok := registry.Lookup("xflow.database")
	if !ok {
		t.Fatal("xflow.database not registered")
	}
	rows := make([]any, 3)
	for i := range rows {
		rows[i] = map[string]any{"name": "x"}
	}
	input := databaseInput(t, node.Database("insert_many", "orders", "db"),
		&types.CredentialPolicy{AllowedOperations: []string{"insert_many"}, MaxInsertRows: 2})
	input.Params["data"] = rows
	_, err := h.Execute(context.Background(), input)
	if err == nil || !strings.Contains(err.Error(), "exceeding") {
		t.Fatalf("row-limit error = %v, want a limit refusal", err)
	}
	if !types.IsPermanent(err) {
		t.Fatalf("row-limit refusal must be permanent; got %v", err)
	}
}

func TestDatabaseSelectBoundsAreExportable(t *testing.T) {
	if actionimpl.DefaultMaxSelectRows != 1000 || actionimpl.MaxSelectRows != 10000 {
		t.Fatalf("select row bounds changed: default=%d max=%d",
			actionimpl.DefaultMaxSelectRows, actionimpl.MaxSelectRows)
	}
	if actionimpl.MaxSelectResultBytes != 4<<20 {
		t.Fatalf("MaxSelectResultBytes = %d, want 4 MiB", actionimpl.MaxSelectResultBytes)
	}
}
